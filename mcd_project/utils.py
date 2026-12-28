#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""公共工具函数模块"""
import json
import math
import random
import re
import threading
import time
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Union
from urllib.parse import urlsplit, parse_qs

import requests

import config


def log_info(content):
    """
    统一的日志输出函数
    使用 flush=True 确保输出立即写入文件（不受缓冲影响）

    Args:
        content: 日志内容
    """
    print(f'{time.strftime("%Y-%m-%d %H:%M:%S")}, {content}', flush=True)


# ==================== 神龙短效代理 ====================
# 配置(KEYS/URL/支持城市/经纬度/池)全部在 config.py。
# 短效代理提一次用~3分钟(实测上海176s/大连181s),区别于手动 add_proxy 的长效代理。

_key_rr = 0      # key 轮换游标(进程内)
_redis = None    # Redis 单例(懒加载)


def _pick_key(index=None):
    """选一个 key/sign。index 指定用该下标(不动游标);否则按游标轮换。"""
    global _key_rr
    keys = config.SHENLONG_KEYS
    if index is not None:
        return keys[index % len(keys)]
    kc = keys[_key_rr % len(keys)]
    _key_rr += 1
    return kc


def _get_redis():
    """懒加载复用 config.make_redis()(单例)。"""
    global _redis
    if _redis is None:
        _redis = config.make_redis()
    return _redis


# ==================== 出口公网 IP 探测 ====================
# 把本机/服务器的公网出口 IP 查出来,用于加进代理白名单(站大爷/神龙都按 IP 放行)。
# 我们网络有多个出口 → 多站点各查一次汇总;proxies={'http':None,'https':None} 强制直连(不走任何代理)。
_IP_QUERY_SITES = [
    'http://icanhazip.com', 'http://ifconfig.me/ip',
    'http://ipinfo.io/ip', 'http://ipecho.net/plain', 'http://ip114.top/',
]
_IPV4_RE = re.compile(r'\b(?:\d{1,3}\.){3}\d{1,3}\b')


# ==================== 代理【真实出口】缓存（2026-12-10） ====================
# 星宇（xingyuip.com）的提取接口回两层 IP：
#   proxy_ip = 接入网关（固定南京 218.93.x，与地域无关）→ 用它当代理地址
#   real_ip  = 真实出口（目标站点看到的就是它，与请求省份一致）
# 之前日志/订单只记 proxy_ip，排查时会把"网关在南京"误读成"出口在南京"。
# 这里缓存 ip:port -> real_ip（300 秒，够一个短效会话用），供 X-Proxy-Exit 回传。
_PROXY_EXIT_CACHE: Dict[str, tuple] = {}
_PROXY_EXIT_TTL = 300
_PROXY_EXIT_KEY = 'mkt:proxy:exit'     # Redis 兜底：gunicorn 多 worker，只有提代理那个进程知道 real_ip


def remember_proxy_exit(ip_port: str, exit_ip: str) -> None:
    """记一条 ip:port -> 真实出口 IP（星宇 json 提取时顺带拿到的 real_ip）。"""
    ip_port = (ip_port or '').strip()
    exit_ip = (exit_ip or '').strip()
    if not ip_port or not exit_ip or exit_ip == ip_port.split(':')[0]:
        return
    if len(_PROXY_EXIT_CACHE) > 2000:      # 简单防膨胀
        _PROXY_EXIT_CACHE.clear()
    _PROXY_EXIT_CACHE[ip_port] = (exit_ip, time.time() + _PROXY_EXIT_TTL)
    if exit_ip not in _EXIT_CITY_CACHE:     # 出口城市：该进程首次见到这个出口才解析一次
        _resolve_exit_city(exit_ip)
    try:                                    # 其它 worker 也要能看到
        r = _get_redis()
        pipe = r.pipeline()
        pipe.hset(_PROXY_EXIT_KEY, ip_port, exit_ip)
        pipe.expire(_PROXY_EXIT_KEY, 900)
        pipe.execute()
    except Exception:
        pass


def get_proxy_exit(ip_port: str) -> str:
    """查 ip:port 的真实出口；缓存/Redis 都没有就返回 ''（不在这里做在线探测，避免每单多一次请求）。"""
    ip_port = (ip_port or '').strip()
    if not ip_port:
        return ''
    hit = _PROXY_EXIT_CACHE.get(ip_port)
    if hit and hit[1] >= time.time():
        return hit[0]
    try:
        v = _get_redis().hget(_PROXY_EXIT_KEY, ip_port)
        if v:
            if isinstance(v, bytes):
                v = v.decode('utf-8', 'ignore')
            return v.strip()
    except Exception:
        pass
    return ''


# 出口 IP 的归属城市（2026-12-13 加）：网关和出口不在一个城市，只有出口 IP 的归属地才是
# 目标站眼里的"这单从哪来"。
#
# 2026-12-13 二次调整（用户定）：改成**提取代理时同步解析**。gunicorn 是 10 个独立进程，
# 后台线程解出来的城市只有"提代理那个 worker"知道，同一单的下一跳落到别的 worker 就没有。
# 同步代价只落在"补池那一次提取"（每个池 160 秒才提一次，多 0.2~0.5 秒），换来这一单
# 每个响应都带城市；解析失败就空着，绝不影响下单。
_EXIT_CITY_CACHE: Dict[str, tuple] = {}
_EXIT_PROVINCE_CACHE: Dict[str, tuple] = {}
_EXIT_CITY_TTL = 1800
_MUNICIPALITIES = {'北京', '上海', '天津', '重庆'}
try:
    _PINYIN_TO_CN = {str(v).lower(): k for k, v in config.REGION_PINYIN.items()}
except Exception:
    _PINYIN_TO_CN = {}
# ipinfo 返回英文城市名；REGION_PINYIN 只覆盖业务城市，这里补常用城市便于校对省份冲突场景
for _en, _cn in {
    'nanchang': '南昌', 'jiujiang': '九江', 'ganzhou': '赣州', 'wuhan': '武汉',
    'changsha': '长沙', 'hefei': '合肥', 'zhengzhou': '郑州', 'xian': '西安',
    'kunming': '昆明', 'guiyang': '贵阳', 'nanning': '南宁', 'taiyuan': '太原',
    'shenyang': '沈阳', 'changchun': '长春', 'harbin': '哈尔滨', 'qingdao': '青岛',
    'hangzhou': '杭州', 'lanzhou': '兰州', 'haikou': '海口', 'yinchuan': '银川',
    'xining': '西宁', 'urumqi': '乌鲁木齐', 'lhasa': '拉萨', 'hohhot': '呼和浩特',
}.items():
    _PINYIN_TO_CN.setdefault(_en, _cn)


def _to_cn_region(raw: str) -> str:
    """把中文或拼音地名统一成不带省/市后缀的中文简称（如 Jiangxi -> 江西）。"""
    raw = (raw or '').strip()
    if not raw:
        return ''
    if re.search(r'[\u4e00-\u9fff]', raw):
        return _norm_city_name(raw)
    key = re.sub(r'[^a-z]', '', raw.lower())
    return _PINYIN_TO_CN.get(key, '')


def _split_cn_place(place: str):
    """把 '广东省广州市' / '青海省' / '北京市' / '广西壮族自治区南宁市' 拆成 (省, 市) 简称。"""
    s = re.sub(r'\s+', '', place or '')
    if not s:
        return '', ''
    prov = city = ''
    m = re.match(r'^(.+?(?:壮族自治区|回族自治区|维吾尔自治区|自治区|特别行政区|省))?(.*)$', s)
    if m and m.group(1):
        prov = m.group(1)
        for suf in ('壮族自治区', '回族自治区', '维吾尔自治区', '自治区', '特别行政区', '省'):
            if prov.endswith(suf):
                prov = prov[:-len(suf)]
                break
        rest = (m.group(2) or '').strip()
    else:
        rest = s
    if rest.endswith(('市', '自治州', '地区', '盟')):
        city = _norm_city_name(rest) if rest.endswith('市') else rest
    if city in _MUNICIPALITIES:
        prov = city
    if prov in _MUNICIPALITIES:
        city = prov
    return prov, city


def _lookup_baidu_exit(exit_ip: str):
    """百度 IP 归属（第三判据）：opendata 接口 location 形如 '广东省广州市 移动'。返回 (省, 市)。"""
    try:
        resp = requests.get('https://opendata.baidu.com/api.php',
                            params={'query': exit_ip, 'co': '', 'resource_id': '6006', 'oe': 'utf8'},
                            timeout=2.0)
        data = resp.json() if resp.status_code == 200 else {}
        rows = data.get('data') or []
        loc = str((rows[0] or {}).get('location') or '').strip() if rows else ''
        if not loc:
            return '', ''
        token = loc.split()[0]
        prov, city = _split_cn_place(token)
        return _to_cn_region(prov) or prov, _to_cn_region(city) or city
    except Exception:
        return '', ''


def _lookup_ip138_exit(exit_ip: str):
    """ip138 归属（第四判据）：页面内嵌 var ip_result = {...} JSON（GB18030）。返回 (省, 市)。"""
    try:
        resp = requests.get('https://www.ip138.com/iplookup.asp',
                            params={'ip': exit_ip, 'action': '2'},
                            headers={'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) '
                                                   'AppleWebKit/537.36 (KHTML, like Gecko) '
                                                   'Chrome/120 Safari/537.36'},
                            timeout=2.0)
        if resp.status_code != 200:
            return '', ''
        html = resp.content.decode('gb18030', 'ignore')
        m = re.search(r'var\s+ip_result\s*=\s*(\{.*?\})\s*;', html, re.S)
        if not m:
            return '', ''
        d = json.loads(m.group(1))
        rows = d.get('ip_c_list') or []
        if rows and isinstance(rows[0], dict):
            prov, city = rows[0].get('prov') or '', rows[0].get('city') or ''
            if prov or city:
                return _to_cn_region(prov) or prov, _to_cn_region(city) or city
        loc = str(d.get('ASN归属地') or '').strip()
        if not loc:
            return '', ''
        prov, city = _split_cn_place(loc.split()[0])
        return _to_cn_region(prov) or prov, _to_cn_region(city) or city
    except Exception:
        return '', ''


def _vote_exit_region(exit_ip, api_prov, api_city, info_prov, info_city):
    """ip-api 与 ipinfo 省份冲突时的裁决：加百度 + ip138 两家国内源做第三判据，四票取多数。

    ipinfo 会把移动大网段整段标成上海（112.63.19.221 实测），ip-api 对移动 IP 也会漂；
    百度/ip138 是国内 IP 库，同票时优先国内源（ip138 > 百度 > ip-api > ipinfo）。
    """
    bd_prov, bd_city = _lookup_baidu_exit(exit_ip)
    i138_prov, i138_city = _lookup_ip138_exit(exit_ip)
    candidates = [
        (i138_prov, i138_city),
        (bd_prov, bd_city),
        (api_prov, api_city),
        (info_prov, info_city),
    ]
    votes = {}
    for prov, _ in candidates:
        if prov:
            votes[prov] = votes.get(prov, 0) + 1
    if not votes:
        return api_prov or info_prov, api_city or info_city
    best = max(votes.values())
    for prov, city in candidates:
        if prov and votes.get(prov) == best:
            if prov in _MUNICIPALITIES:
                city = prov
            if not city:
                for p2, c2 in candidates:
                    if p2 == prov and c2:
                        city = c2
                        break
            return prov, city
    return api_prov, info_city


def _lookup_ipapi_exit(exit_ip: str):
    """ip-api 归属（海外源，兜底）：返回 (省, 市)。"""
    try:
        resp = requests.get('http://ip-api.com/json/%s?lang=zh-CN&fields=status,city,regionName'
                            % exit_ip, timeout=2.0)
        data = resp.json() if resp.status_code == 200 else {}
        if data.get('status') == 'success':
            prov = _to_cn_region(data.get('regionName') or '')
            _city = (data.get('city') or '').strip()
            # 直辖市的 city 常是「西城区」这种区县名，取 regionName（北京市→北京）
            if _city.endswith(('区', '县')) and prov:
                _city = prov
            return prov, _to_cn_region(_city)
    except Exception:
        pass
    return '', ''


def _lookup_ipinfo_exit(exit_ip: str):
    """ipinfo 归属（海外源，兜底）：返回 (省, 市)。"""
    try:
        # 94 上的 requests 没有装 brotli，不声明 identity/gzip 会拿到 br 乱码导致 json 解析失败
        resp = requests.get('https://ipinfo.io/%s/json' % exit_ip, timeout=1.5,
                            headers={'Accept-Encoding': 'identity'})
        data = resp.json() if resp.status_code == 200 else {}
        prov = _to_cn_region(data.get('region') or '')
        city = _to_cn_region(data.get('city') or '')
        if prov in _MUNICIPALITIES:
            city = prov
        return prov, city
    except Exception:
        pass
    return '', ''


def _resolve_exit_city(exit_ip: str) -> None:
    """解析出口 IP 的归属省+城市（提取代理时同步调一次，总上限 ~4 秒）。

    2026-12-28 用户定：以国内源为准（与后台代理配置「测真实 IP」的 IPIP 国内库同口径）。
    实测 183.15.239.3：ip-api 报「广东/广州」，百度/ip138 均报「广东/深圳」，海外库对
    国内移动/宽带段的城市级常漂。优先 ip138 > 百度，两家省份一致直接采用；省份冲突才
    拉 ip-api/ipinfo 四票裁决（同票国内源优先）；国内源全失败才回退海外源。
    解析失败就空着，绝不阻断注册。"""
    i138_prov, i138_city = _lookup_ip138_exit(exit_ip)
    bd_prov, bd_city = _lookup_baidu_exit(exit_ip)
    if i138_prov and bd_prov and i138_prov != bd_prov:
        # 两家国内源省份冲突：拉海外源四票裁决（同票国内源优先）
        api_prov, api_city = _lookup_ipapi_exit(exit_ip)
        info_prov, info_city = _lookup_ipinfo_exit(exit_ip)
        province, city = _vote_exit_region(exit_ip, api_prov, api_city, info_prov, info_city)
    else:
        province = city = ''
        for p, c in ((i138_prov, i138_city), (bd_prov, bd_city)):
            if not province and p:
                province, city = p, c
            elif p == province and not city and c:
                city = c
        if not province:
            # 国内源全失败：回退海外源，省份冲突仍走四票（避免 ipinfo 把移动段标成上海）
            api_prov, api_city = _lookup_ipapi_exit(exit_ip)
            info_prov, info_city = _lookup_ipinfo_exit(exit_ip)
            province = info_prov or api_prov
            city = api_city or info_city
            if info_prov and api_prov and info_prov != api_prov:
                province, city = _vote_exit_region(exit_ip, api_prov, api_city, info_prov, info_city)
    if province in _MUNICIPALITIES:
        city = province
    now = time.time()
    if province or city:
        _EXIT_CITY_CACHE[exit_ip] = (city, now + _EXIT_CITY_TTL)
        _EXIT_PROVINCE_CACHE[exit_ip] = (province, now + _EXIT_CITY_TTL)
        log_info('🌐 出口 IP 归属解析 %s -> %s/%s' % (exit_ip, province or '?', city or '?'))
    else:
        # 查不到也缓存 5 分钟（2026-12-13）：避免每个请求都白等两次请求
        _EXIT_CITY_CACHE[exit_ip] = ('', now + 300)
        _EXIT_PROVINCE_CACHE[exit_ip] = ('', now + 300)


def get_proxy_exit_city(exit_ip: str, resolve: bool = False) -> str:
    """查出口 IP 的城市。

    resolve=False：只读进程缓存（未解析好返回 ''）；
    resolve=True ：缓存没有就当场解析一次——出口是从 Redis 里读到别的 worker 提取的结果时，
    本进程还没解析过，这里兜一下，保证这次响应就带城市（代价只在首次遇到该出口）。
    """
    exit_ip = (exit_ip or '').strip()
    if not exit_ip:
        return ''
    hit = _EXIT_CITY_CACHE.get(exit_ip)
    if hit and hit[1] >= time.time():
        return hit[0]
    if resolve:
        _resolve_exit_city(exit_ip)
        hit = _EXIT_CITY_CACHE.get(exit_ip)
        if hit and hit[1] >= time.time():
            return hit[0]
    return ''


def get_proxy_exit_province(exit_ip: str, resolve: bool = False) -> str:
    """查出口 IP 的归属省份（简称，如 江西）。"""
    exit_ip = (exit_ip or '').strip()
    if not exit_ip:
        return ''
    hit = _EXIT_PROVINCE_CACHE.get(exit_ip)
    if hit and hit[1] >= time.time():
        return hit[0]
    if resolve:
        _resolve_exit_city(exit_ip)
        hit = _EXIT_PROVINCE_CACHE.get(exit_ip)
        if hit and hit[1] >= time.time():
            return hit[0]
    return ''


def probe_exit_ip(proxy_url: str, timeout: int = 8) -> str:
    """经代理访问 echo 站，拿【目标站点会看到的出口 IP】。失败返回 ''。

    用于静态代理入库/巡检时判定城市：网关 IP 的归属地不等于出口归属地。
    """
    if not proxy_url:
        return ''
    proxies = {'http': proxy_url, 'https': proxy_url}
    for url in ('http://icanhazip.com', 'http://ifconfig.me/ip', 'http://ipinfo.io/ip'):
        try:
            r = requests.get(url, proxies=proxies, timeout=timeout)
            m = _IPV4_RE.search(r.text or '')
            if m:
                return m.group(0)
        except Exception:
            continue
    return ''


# 出口探测失败负缓存（ip:port -> 到期时间戳）：失败后短时间不再反复等超时
_PROXY_EXIT_FAIL: Dict[str, float] = {}
_PROXY_EXIT_FAIL_TTL = 90


def ensure_proxy_exit(proxy: str, timeout: int = 4) -> str:
    """确保 proxy 的真实出口已缓存：没有就经该代理探测一次并回写。

    提取接口不带出口字段的渠道（神龙只回 ip:port）靠这里补齐；
    已有出口（星宇 real_ip / 站大爷 out_ip / Redis 缓存）直接返回，不探测。
    失败记短 TTL 负缓存、返回 ''，绝不抛异常/不阻断下单。
    proxy: 'ip:port' / 'user:pass@ip:port' / 'http://...' / {'http','https'}。
    返回真实出口 IP（查不到返回 ''）。
    """
    ip_port = _as_ip_port(proxy or '')
    if not ip_port:
        return ''
    hit = get_proxy_exit(ip_port)
    if hit:
        return hit
    now = time.time()
    if _PROXY_EXIT_FAIL.get(ip_port, 0) > now:
        return ''
    s = proxy.get('https') or proxy.get('http') if isinstance(proxy, dict) else str(proxy or '')
    s = (s or '').strip()
    if '://' in s:
        proxy_url = s
    elif '@' in s:
        cred, host = s.rsplit('@', 1)
        proxy_url = f'http://{cred}@{host}'
    else:
        proxy_url = f'http://{ip_port}'
    exit_ip = probe_exit_ip(proxy_url, timeout=timeout)
    if exit_ip and exit_ip != ip_port.split(':')[0]:
        remember_proxy_exit(ip_port, exit_ip)
        _PROXY_EXIT_FAIL.pop(ip_port, None)
        log_info(f'🌐 出口探测补齐 {ip_port} -> {exit_ip}')
        return exit_ip
    if len(_PROXY_EXIT_FAIL) > 2000:
        _PROXY_EXIT_FAIL.clear()
    _PROXY_EXIT_FAIL[ip_port] = now + _PROXY_EXIT_FAIL_TTL
    log_info(f'⚠️ 出口探测失败 proxy={ip_port}（{_PROXY_EXIT_FAIL_TTL}s 内不重试）')
    return ''


# ---------- 注册发码出口互斥 + 同城锁（2026-12-21 老板定）----------
# 一号一出口 IP：注册发码用的出口 IP 不能同时被别的号复用；出口城市必须等于注册任务城市。
# 互斥走 Redis 集合，gunicorn 多 worker / 多机共享；TTL 兜底，避免异常退出把出口卡死。
REG_USED_EXIT_KEY = 'mkt:reg:used_exit'
REG_USED_EXIT_TTL = 7200   # 出口占用保留 2 小时（短效代理生命周期远短于此）
REG_USED_EXIT_NORM = 'normal'


def _norm_city_name(c: str) -> str:
    c = (c or '').strip()
    for suf in ('市', '省', '自治区', '壮族自治区', '回族自治区', '维吾尔自治区'):
        if c.endswith(suf):
            c = c[: -len(suf)]
            break
    return c


def exit_city_ok(exit_ip: str, city: str, province: str) -> bool:
    """出口归属地校验：任务指定城市就校验城市；只指定省就校验省。

    出口归属解析不到时放行（不误伤）。"""
    exit_ip = (exit_ip or '').strip()
    city = (city or '').strip()
    province = (province or '').strip()
    if not exit_ip:
        return True
    if city:
        ec = get_proxy_exit_city(exit_ip, resolve=True)
        if not ec:
            return True
        return _norm_city_name(ec) == _norm_city_name(city)
    if province:
        ep = get_proxy_exit_province(exit_ip, resolve=True)
        if not ep:
            return True
        return _norm_city_name(ep) == _norm_city_name(province)
    return True


def reg_exit_try_use(exit_ip: str) -> bool:
    """尝试占用一个注册出口 IP。已被占用返回 False（要求换代理）。"""
    exit_ip = (exit_ip or '').strip()
    if not exit_ip:
        return True
    try:
        r = _get_redis()
        ok = r.sadd(REG_USED_EXIT_KEY, exit_ip)
        r.expire(REG_USED_EXIT_KEY, REG_USED_EXIT_TTL)
        return bool(ok)
    except Exception:
        return True   # Redis 不可用时不阻断注册


def reg_exit_release(exit_ip: str) -> None:
    """发码最终失败后释放出口，让给别的号。"""
    exit_ip = (exit_ip or '').strip()
    if not exit_ip:
        return
    try:
        _get_redis().srem(REG_USED_EXIT_KEY, exit_ip)
    except Exception:
        pass


def get_egress_ip(timeout: int = 6, want_all: bool = False):
    """
    查当前网络【出口公网 IP】(直连,不走代理)。

    Args:
        timeout: 单站点超时(秒)。
        want_all: True=返回探测到的所有不同出口 IP(去重 list,多出口场景);
                  False(默认)=返回出现次数最多的那个(str)或 None。
    """
    from collections import Counter
    seen: List[str] = []
    for url in _IP_QUERY_SITES:
        try:
            r = requests.get(url, proxies={'http': None, 'https': None}, timeout=timeout)
            m = _IPV4_RE.search(r.text or '')
            if m:
                seen.append(m.group(0))
                log_info(f'  出口IP {url} -> {m.group(0)}')
        except Exception as e:
            log_info(f'  出口IP探测失败 {url}: {str(e)[:50]}')
    if not seen:
        return [] if want_all else None
    if want_all:
        return list(dict.fromkeys(seen))          # 按出现顺序去重
    return Counter(seen).most_common(1)[0][0]      # 最多数票那个


# ==================== 凭证 key 迁移(mcd:credentials -> mkt:prod:<商户>:credentials) ====================
def city_to_province(city: Optional[str]) -> str:
    """城市 -> 省份简称(config.CITY_PROVINCE);未命中或空返回 ''。"""
    if not city:
        return ''
    return config.CITY_PROVINCE.get(city.strip(), '')


def migrate_credentials(merchant_id: Optional[str] = None, old_key: str = 'mcd:credentials',
                        overwrite: bool = False) -> int:
    """
    把旧凭证 Hash(old_key)里【有 sid(已登录)】的数据同步到按商户隔离的新 key,并补齐 province/city:
      - 无 city → province 和 city 都置空字符串;
      - 有 city → 缺 province 时按 city 补全(city_to_province),再写入。
    additive:默认只补新 key 没有的手机号,不动旧 key;overwrite=True 覆盖同号。返回同步条数。
    """
    new_key = config.CREDENTIALS_KEY_TMPL.format(merchant_id=merchant_id or config.MERCHANT_ID_DEFAULT)
    if new_key == old_key:
        return 0
    r = _get_redis()
    if not r.exists(old_key):
        log_info(f'旧凭证 {old_key} 不存在,无需迁移')
        return 0
    old = r.hgetall(old_key)
    n = 0
    for phone, val in old.items():
        try:
            cred = json.loads(val)
        except Exception:
            continue
        if not cred.get('sid'):          # 只同步已登录(有 sid)的
            continue
        city = (cred.get('city') or '').strip()
        if city:
            cred['province'] = (cred.get('province') or '').strip() or city_to_province(city)
            cred['city'] = city
        else:
            cred['province'] = ''
            cred['city'] = ''
        if overwrite or not r.hexists(new_key, phone):
            r.hset(new_key, phone, json.dumps(cred, ensure_ascii=False))
            n += 1
    log_info(f'✓ 凭证迁移 {old_key} -> {new_key}: 同步 {n} 个有sid账号(overwrite={overwrite},旧key保留)')
    return n


# ==================== 代理源配置(Redis Hash: mkt:prod:<商户>:proxy) ====================
def _proxy_cfg_key(merchant_id: Optional[str] = None) -> str:
    mid = merchant_id or config.MERCHANT_ID_DEFAULT
    return config.PROXY_CONFIG_KEY_TMPL.format(merchant_id=mid)


def seed_proxy_sources(merchant_id: Optional[str] = None, overwrite: bool = False) -> List[str]:
    """
    把 config.PROXY_SOURCES_DEFAULT 写进 Redis Hash(mkt:prod:<商户>:proxy)。
    overwrite=False 只补缺失的 field(不覆盖线上已改配置);True 全量覆盖。返回写入的源名。
    """
    key = _proxy_cfg_key(merchant_id)
    try:
        r = _get_redis()
    except Exception as e:
        log_info(f'⚠️  seed 代理源失败(Redis不可用): {e}')
        return []
    written = []
    for name, cfg in config.PROXY_SOURCES_DEFAULT.items():
        try:
            if overwrite or not r.hexists(key, name):
                r.hset(key, name, json.dumps(cfg, ensure_ascii=False))
                written.append(name)
        except Exception as e:
            log_info(f'⚠️  seed 源 {name} 失败: {e}')
    if written:
        log_info(f'✓ 代理源配置写入 {key}: {written}')
    return written


def load_proxy_source(source: Optional[str] = None, merchant_id: Optional[str] = None) -> Optional[Dict]:
    """读某代理源配置 dict。先 Redis Hash,缺失回退 config.PROXY_SOURCES_DEFAULT。未知源返回 None。"""
    source = source or config.PROXY_SOURCE_DEFAULT
    key = _proxy_cfg_key(merchant_id)
    cfg = None
    try:
        raw = _get_redis().hget(key, source)
        if raw:
            cfg = json.loads(raw)
    except Exception as e:
        log_info(f'⚠️  读代理源配置失败 {key}/{source}: {e}(回退默认)')
    if not cfg:
        cfg = config.PROXY_SOURCES_DEFAULT.get(source)
        if cfg is None:
            log_info(f'❌ 未知代理源 source={source}')
            return None
        cfg = dict(cfg)
    return cfg


# ==================== v2 代理路由表（2026-11-21 平台改造） ====================
# 平台后台把「全国默认 + 省市覆盖」算成一张路由表写进 Hash 的 field="route"：
#   {v:2, default:{fallback, map:{省市key:url}, provider, format, ...},
#    overrides:{省市key:{url, provider, format, ...}}}
# 这里的 url 是【配置时拼好地域参数的最终 URL】，下单端拿到直接 GET，
# 不做任何中文→拼音/区划码转换（字典只在平台侧、只在保存配置时跑一次）。
#
# 兼容：老版平台没写 "route" field → load_proxy_route 返回 None，get_short_proxy
# 原样走老逻辑（load_proxy_source + 按城市现拼参数）。因此平台与 94 可独立发版。

PROXY_ROUTE_FIELD = 'route'

# 路由表进程内缓存（2026-12-13 加）：开了市级代理后路由表到 83KB，一笔订单要取 7~8 次代理。
# 实测 94 到公网 Redis 的单次命令 RTT ~60ms：所以**不能**每次调用都去问 Redis
# （连 hstrlen 这种只回长度的检查也要一次往返，等于白缓存），这里纯进程内 TTL。
# 60 秒意味着：后台改了配置，最多 1 分钟后对所有新订单生效（后台有同样口径的提示）；
# 正常下单在一单之内只读 1 次。路由表只在保存配置时才变，1 分钟的新鲜度足够。
_ROUTE_CACHE: Dict[str, tuple] = {}
_ROUTE_CACHE_TTL = 60.0


def load_proxy_route(merchant_id: Optional[str] = None) -> Optional[Dict]:
    """读 v2 路由表（进程内缓存 5 秒）。老版平台/Redis 缺失时返回 None（调用方回退老逻辑）。"""
    key = _proxy_cfg_key(merchant_id)
    now = time.time()
    hit = _ROUTE_CACHE.get(key)
    if hit is not None and hit[1] > now:
        return hit[0]
    try:
        raw = _get_redis().hget(key, PROXY_ROUTE_FIELD)
        if not raw:
            _ROUTE_CACHE.pop(key, None)
            return None
        if isinstance(raw, bytes):
            raw = raw.decode('utf-8', 'ignore')
        route = json.loads(raw)
        if not (isinstance(route, dict) and route.get('v') == 2):
            _ROUTE_CACHE.pop(key, None)
            return None
        _ROUTE_CACHE[key] = (route, now + _ROUTE_CACHE_TTL)
        return route
    except Exception as e:
        log_info(f'⚠️  读 v2 代理路由表失败 {key}: {e}(回退老逻辑)')
        return None


def select_proxy_route(route: Dict, province: Optional[str], city: Optional[str]):
    """按号的城市查路由表 → (entry, level, log_msg)。

    优先级：覆盖精确市 → 覆盖省 → 默认表精确市 → 默认表省 → 全国兜底。
    未命中地域【不报错】：用全国兜底 URL 并产生一条日志（用户要求）。
    完全没配置才返回 (None, 'none', 日志)。
    """
    province = (province or '').strip()
    city = (city or '').strip()
    # 城市名归一（2026-12-21）：任务城市填「中山市」也要命中字典里的「中山」。
    # 先按原名匹配，未命中再去掉「市」后缀试一次；两种写法都兼容，不影响已有配置。
    full_key = f'{province}|{city}' if city else province
    keys = [full_key]
    if city.endswith('市') and len(city) > 2:
        keys.append(f'{province}|{city[:-1]}')
    overrides = route.get('overrides') or {}
    default = route.get('default') or {}

    for k in keys:
        if k and overrides.get(k):
            return overrides[k], 'override:city', ''
    if province and overrides.get(province):
        return overrides[province], 'override:province', ''

    region_map = default.get('map') or {}
    # 无地域表（四叶天/自定义这类「全国混拨」平台，2026-12-08）：全国默认直接生效，
    # 否则这类配置会被兜底顶掉、等于没配。
    if not region_map and default.get('url'):
        return default, 'default', ''
    for k in keys:
        if k and region_map.get(k):
            # 没传城市时 full_key 就是省，不能标成 city（池 key / 日志都会错，也影响无货回退判断）
            hit_level = 'default:city' if city else 'default:province'
            return _route_entry_from_map(default, region_map[k]), hit_level, ''
    if province and region_map.get(province):
        return _route_entry_from_map(default, region_map[province]), 'default:province', ''

    fallback = default.get('fallback')
    if fallback:
        entry = {k: v for k, v in default.items() if k not in ('map', 'fallback')}
        entry['url'] = fallback
        msg = (f'⚠️  代理路由未命中地域 province={province!r} city={city!r}，'
               f'回退全国兜底 URL（merchant 需核对是否漏配省市）')
        return entry, 'default:fallback', msg
    return None, 'none', f'❌ 代理路由无可用配置 province={province!r} city={city!r}'


def _route_entry_from_map(default: Dict, url: str) -> Dict:
    """默认表里的 value 只是 URL，其余元信息（provider/format/加白）从 default 继承。"""
    entry = {k: v for k, v in default.items() if k not in ('map', 'fallback')}
    entry['url'] = url
    return entry


def _normalize_proxy_line(line: str) -> str:
    """把各家返回的线路统一规范成 'ip:port' 或 'user:pass@ip:port'。

    - 'ip:port'              原样
    - 'ip:port:user:pass'    → 'user:pass@ip:port'（星宇 auth_mode=password 常见）
    - 'user:pass@ip:port'    原样
    统一后 _fmt_proxy 才能拼出合法 URL，黑名单 key 也保持一致。
    """
    line = (line or '').strip()
    if not line:
        return ''
    # 有些平台一行带附加信息（空格/制表符），只取第一个 token
    line = line.split()[0]
    if '@' in line:
        cred, host = line.rsplit('@', 1)
        parts = host.split(':')
        if len(parts) == 2 and _is_ipv4(parts[0]) and _is_port(parts[1]) and cred:
            return f'{cred}@{host}'
        return ''
    parts = line.split(':')
    if len(parts) == 2 and _is_ipv4(parts[0]) and _is_port(parts[1]):
        return line
    if len(parts) == 4 and _is_ipv4(parts[0]) and _is_port(parts[1]) and parts[2] and parts[3]:
        return f'{parts[2]}:{parts[3]}@{parts[0]}:{parts[1]}'
    return ''


def _is_ipv4(s: str) -> bool:
    s = (s or '').strip()
    parts = s.split('.')
    if len(parts) != 4:
        return False
    for p in parts:
        if not p.isdigit() or not 0 <= int(p) <= 255:
            return False
    return True


def _is_port(s: str) -> bool:
    try:
        return 1 <= int(s) <= 65535
    except (ValueError, TypeError):
        return False


def _parse_route_proxy_response(text: str, fmt: str = 'txt') -> List[str]:
    """解析「最终 URL」的响应，返回规范化后的线路列表。

    兼容纯文本（每行一条）与各家 JSON（站大爷 proxy_list / 神龙 data 数组 /
    星宇 list 等）：递归找出所有含 ip+port 的节点，带账密的拼上 username/password。
    fmt='json' 时优先按 JSON 解，解不开再退回文本；fmt='txt' 反之。
    """
    text = (text or '').strip()
    if not text:
        return []

    def from_lines() -> List[str]:
        out = []
        for ln in re.split(r'[\r\n\t]+', text):
            p = _normalize_proxy_line(ln)
            if p and p not in out:
                out.append(p)
        return out

    def collect(node) -> List[str]:
        """递归找 ip/port 节点。返回规范化线路列表。"""
        out = []
        if isinstance(node, dict):
            ip = node.get('ip') or node.get('proxy_ip')
            port = node.get('port') or node.get('proxy_port')
            if ip and port:
                host = f'{str(ip).strip()}:{str(port).strip()}'
                user = node.get('username') or node.get('user') or ''
                password = node.get('password') or node.get('pass') or ''
                p = _normalize_proxy_line(f'{host}:{user}:{password}' if user and password else host)
                if p:
                    out.append(p)
                    # 星宇 json 带真实出口：网关(218.93.x/南京) ≠ 出口，缓存供回传排查
                    if node.get('real_ip'):
                        remember_proxy_exit(_as_ip_port(p), str(node.get('real_ip')).strip())
                    # 站大爷 json 带 out_ip（真实出口）与 adr（出口城市），网关 ip 只是接入地址
                    if node.get('out_ip'):
                        remember_proxy_exit(_as_ip_port(p), str(node.get('out_ip')).strip())
                    # 烈马 json 带驼峰 outIp（真实出口），ip 只是接入网关
                    if node.get('outIp'):
                        remember_proxy_exit(_as_ip_port(p), str(node.get('outIp')).strip())
            for v in node.values():
                if isinstance(v, (dict, list)):
                    out.extend(collect(v))
        elif isinstance(node, list):
            for v in node:
                out.extend(collect(v))
        # 去重保序
        seen, uniq = set(), []
        for p in out:
            if p not in seen:
                seen.add(p)
                uniq.append(p)
        return uniq

    def from_json() -> List[str]:
        try:
            data = json.loads(text)
        except Exception:
            return []
        if isinstance(data, dict):
            code = data.get('code')
            # 站大爷/神龙的错误码：明确失败就别硬解析
            if code is not None and str(code) not in ('0', '200', '10001', '1'):
                msg = data.get('msg') or data.get('message') or ''
                log_info(f'❌ 代理提取接口返回失败 code={code} msg={msg}')
                return []
            # 讯客(2026-12-09)：成功 status=100，失败 {"status":202,"info":"秘钥验证失败！"}
            st = data.get('status')
            if code is None and st not in (None, '', '0', '1', '100', '200'):
                msg = data.get('info') or data.get('msg') or ''
                log_info(f'❌ 代理提取接口返回失败 status={st} info={msg}')
                return []
        return collect(data)

    if fmt == 'json':
        return from_json() or from_lines()
    if fmt == 'txt':
        return from_lines() or from_json()
    # auto：JSON 开头按 JSON，否则按文本
    return from_json() if text.startswith(('{', '[')) else (from_lines() or from_json())


def _apply_region_params(url, province, city):
    """按渠道把地域参数注入提取 URL（2026-11-26 用户确认渠道格式后新增）。

    星宇（xingyuip.com）：province=<省拼音>&city=<市拼音>
    神龙（shenlongip.com）：area=<市国标code>（无市则 <省code>）
    渠道需开通「地区定向」才生效；未开通时参数被忽略（返回全国池，无副作用）。
    """
    from urllib.parse import urlparse, parse_qs, urlencode, urlunparse
    try:
        host = (urlparse(url).hostname or '').lower()
        prov, city = (province or '').strip(), (city or '').strip()
        params_map = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        if 'xingyuip' in host:
            pv = config.REGION_PINYIN.get(prov) or config.REGION_PINYIN.get(city)
            cv = config.REGION_PINYIN.get(city) or ''
            if not pv:
                return url
            params_map['province'] = pv
            params_map['city'] = cv
        elif 'shenlongip' in host:
            code = config.REGION_CODE.get(city) or config.REGION_CODE.get(prov)
            if not code:
                return url
            params_map['area'] = code
        elif 'liemaip' in host:
            # 烈马 province/city 均为 6 位国标码（省 440000 / 市 440300）
            pc = config.REGION_CODE.get(prov)
            cc = config.REGION_CODE.get(city)
            if not pc:
                return url
            params_map['province'] = pc
            if cc:
                params_map['city'] = cc
            else:
                params_map.pop('city', None)
        elif 'ipzan' in host:
            # 品赞 area：6 位国标码；省级用省码，市级优先市码，直辖市用市辖区码
            # （110100/120100/310100/500100）。94 字典缺该市码时：URL 已带 area（平台预生成的
            # 地域链接）就保留原值，不降级成省；否则退回省码。
            muni = {'北京': '110100', '天津': '120100', '上海': '310100', '重庆': '500100'}
            pc = config.REGION_CODE.get(prov) or ''
            cc = muni.get(city) or config.REGION_CODE.get(city) or ''
            if city:
                code = cc or params_map.get('area') or pc
            else:
                code = pc or params_map.get('area') or ''
            if not code:
                return url
            params_map['area'] = code
        else:
            return url
        parts = urlparse(url)
        return urlunparse(parts._replace(query=urlencode(params_map)))
    except Exception as e:
        log_info('⚠️  地域参数注入失败(原样返回): %s' % str(e)[:80])
        return url


def _apply_min_sess(url: str, minutes: int) -> str:
    """「D与账号一致」（2026-12-21 老板定）：注册链路取代理时把时长参数自动提升到 minutes。

    只改本次提取用的 URL，不动用户保存的配置——代理配置和下单共用，不要求用户来回改。
    星宇 sessmin / 站大爷·神龙 timespan / expire_minutes：已有参数且偏小就提升；
    星宇缺参补 sessmin，站大爷/神龙缺参补 timespan；其它平台不认识的参数不动。
    """
    from urllib.parse import urlparse, parse_qs, urlencode, urlunparse
    try:
        if not minutes or minutes <= 0:
            return url
        parts = urlparse(url)
        params = {k: v[0] for k, v in parse_qs(parts.query).items()}
        host = (parts.hostname or '').lower()
        if 'ipzan' in host:
            # 品赞 minute 只支持 1/3/5/10/15/30：取不小于 minutes 的最小档，超过 30 取 30。
            # 链接没带 minute（包量套餐不需要）就不补参数，避免套餐不认。
            if 'minute' not in params:
                return url
            allowed = (1, 3, 5, 10, 15, 30)
            target = next((x for x in allowed if x >= minutes), 30)
            try:
                cur_n = int(params.get('minute') or 0)
            except Exception:
                cur_n = 0
            if cur_n >= target:
                return url
            params['minute'] = str(target)
            return urlunparse(parts._replace(query=urlencode(params)))
        keys = [k for k in ('sessmin', 'timespan', 'expire_minutes') if k in params]
        if keys:
            for k in keys:
                try:
                    cur = int(params[k])
                except Exception:
                    cur = 0
                if cur < minutes:
                    params[k] = str(minutes)
        elif 'xingyuip' in host:
            params['sessmin'] = str(minutes)
        elif 'shenlongip' in host or 'zdtps' in host or 'zdaye' in host:
            params['timespan'] = str(minutes)
        else:
            return url
        return urlunparse(parts._replace(query=urlencode(params)))
    except Exception:
        return url


def _force_format(url: str, fmt: str) -> str:
    """把 URL 查询串里的 format 改成指定格式（星宇 json 才有 real_ip）。"""
    from urllib.parse import urlparse, urlencode, urlunparse
    try:
        parts = urlparse(url)
        params = {k: v[0] for k, v in parse_qs(parts.query).items()}
        params['format'] = fmt
        return urlunparse(parts._replace(query=urlencode(params)))
    except Exception:
        return url


def _force_type(url: str, value: str) -> str:
    """把 URL 查询串里的 type 改成指定值（站大爷 type=2 才回 out_ip）。"""
    from urllib.parse import urlparse, urlencode, urlunparse
    try:
        parts = urlparse(url)
        params = {k: v[0] for k, v in parse_qs(parts.query).items()}
        params["type"] = value
        return urlunparse(parts._replace(query=urlencode(params)))
    except Exception:
        return url


def _extract_by_final_url(entry, count=1, timeout=12,
                          province=None, city=None):
    # v2 直通：GET 路由表里那条【最终 URL】，解析线路。
    # 2026-11-26：按渠道注入地域参数（星宇=拼音省市、神龙=国标code），
    # 渠道未开通定向时参数被忽略，行为与之前一致。
    url = (entry.get('url') or '').strip()
    if not url:
        log_info('❌ v2 路由条目缺 url')
        return []
    url = _apply_region_params(url, province or '', city or '')
    fmt = (entry.get('format') or 'auto').strip().lower()
    # 星宇：txt 只回 "ip:port"（接入网关），拿不到 real_ip；改请求 json 才能顺带记录真实出口。
    # 同一次提取只是换输出格式，不额外扣费；解析失败会自动回落文本解析。
    if 'xingyuip' in url.lower():
        fmt = 'json'
        url = _force_format(url, 'json')
    # 站大爷：type=1 只回 "ip:port" 文本，拿不到 out_ip（真实出口）；type=2 才带 out_ip/adr。
    # 同一次提取只换输出格式，不额外扣费；解析失败会自动回落文本解析。
    if 'zdtps' in url.lower():
        fmt = 'json'
        url = _force_type(url, '2')
    # 烈马：type=0 返回 JSON 带 outIp（真实出口），type=1 仅回 "ip:port" 网关文本。
    if 'liemaip' in url.lower():
        fmt = 'json'
        url = _force_type(url, '0')
    try:
        r = requests.get(url, proxies={'http': None, 'https': None}, timeout=timeout)
        text = r.text or ''
    except Exception as e:
        log_info('❌ 最终 URL 提取异常 provider=%s url=%s: %s'
                 % (entry.get('provider'), url[:120], str(e)[:80]))
        return []
    if r.status_code != 200:
        log_info('❌ 最终 URL 返回 HTTP %s: %s' % (r.status_code, (text or '')[:120]))
        return []
    ips = _parse_route_proxy_response(text, fmt)
    if ips:
        log_info('✓ v2 路由提取成功 provider=%s fmt=%s -> %d 个'
                 % (entry.get('provider'), fmt, len(ips)))
    else:
        log_info('⚠️  v2 路由提取无结果 provider=%s fmt=%s body=%s'
                 % (entry.get('provider'), fmt, (text or '')[:120]))
    return ips[:max(1, count)] if count and count > 1 else ips


# ==================== 站大爷(zdtps)短效代理 ====================
def _zdtps_conn(cfg: Dict) -> Dict:
    """
    把 Redis 里 zdtps 配置规整成统一连接信息,兼容两种 schema:
      ① 用户存的: {url(含完整示例query), params:{host,path,inst_id,akey}, whitelist, format}
      ② 简写: {extract_url, inst_id, akey, whitelist_url, params:{dedup,timespan,type}}
    返回 {extract_url(无query), inst_id, akey, defaults(提取默认query), whitelist_base}。
    """
    p = cfg.get('params') or {}
    url = cfg.get('url') or ''
    sp = urlsplit(url) if url else None
    q = {k: v[0] for k, v in parse_qs(sp.query).items()} if (sp and sp.query) else {}

    inst_id = p.get('inst_id') or cfg.get('inst_id') or q.get('inst_id')
    akey = p.get('akey') or cfg.get('akey') or q.get('akey')

    if cfg.get('extract_url'):
        extract_url = cfg['extract_url']
    elif p.get('host') and p.get('path'):
        extract_url = f"http://{p['host']}{p['path']}"
    elif sp:
        extract_url = f"{sp.scheme}://{sp.netloc}{sp.path}"
    else:
        extract_url = ''

    # 提取默认 query(dedup/timespan/type/count):先取 url 里的,再被简写 params 里的同名键覆盖
    defaults: Dict = {}
    for k in ('dedup', 'timespan', 'type', 'count'):
        if k in q:
            defaults[k] = q[k]
    for k in ('dedup', 'timespan', 'type', 'count'):
        if k in p and k not in ('host', 'path', 'inst_id', 'akey'):
            defaults[k] = p[k]

    wl = cfg.get('whitelist_url') or cfg.get('whitelist') or 'http://www.zdopen.com/ShortEdgeProxy'
    wl_base = (wl[:wl.index('/ShortEdgeProxy')] + '/ShortEdgeProxy') if '/ShortEdgeProxy' in wl else wl.rstrip('/')
    return {'extract_url': extract_url, 'inst_id': inst_id, 'akey': akey,
            'defaults': defaults, 'whitelist_base': wl_base}


def _zdtps_parse(text: str) -> List[str]:
    """解析 GetIP 响应 -> ['ip:port',...]。type=2 为 JSON(ip 在 data.proxy_list);非 JSON 按文本每行兜底。"""
    try:
        data = json.loads(text)
    except Exception:
        return [ln.strip() for ln in (text or '').splitlines() if ':' in ln and ln.strip()]
    if str(data.get('code')) != '10001':
        log_info(f'❌ 站大爷提取失败 code={data.get("code")} msg={data.get("msg")}')
        return []
    rows = (data.get('data') or {}).get('proxy_list') or []
    out = []
    for it in rows:
        if isinstance(it, dict) and it.get('ip') and it.get('port'):
            out.append(f'{it["ip"]}:{it["port"]}')
    return out


def _zdtps_extract(cfg: Dict, province: Optional[str] = None, city: Optional[str] = None,
                   count: int = 1, timeout: int = 12) -> List[str]:
    """站大爷提 count 个。adr 市级只传市名;无结果退省名(同省任意);仍无则不限地区。

    注意 adr 多词是并列 OR 而非「省,市」层级，拼「广东,深圳」会被省级词放宽到全省。
    """
    conn = _zdtps_conn(cfg)
    if not (conn['inst_id'] and conn['akey'] and conn['extract_url']):
        log_info(f'❌ 站大爷配置缺失(inst_id/akey/url): {conn}')
        return []
    base = {'inst_id': conn['inst_id'], 'akey': conn['akey']}
    base.update(conn['defaults'])
    base['count'] = count
    base.setdefault('dedup', 0)
    base.setdefault('timespan', 3)   # 存活等级 1-5,默认3(与神龙短效~3min一致)
    base.setdefault('type', 2)     # 2=JSON(ip 在 data.proxy_list);=1 时按文本每行兜底解析
    extract_url = conn['extract_url']
    adrs: List[Optional[str]] = []
    if city:
        adrs.append(city)          # 市级只传市名（多词逗号是 OR，不能拼“省,市”）
    if province:
        adrs.append(province)      # 市级无货再放宽到省（v2 路由是否回退由 city_fallback 决定）
    if not adrs:
        adrs.append(None)
    for adr in adrs:
        params = dict(base)
        if adr:
            params['adr'] = adr
        try:
            r = requests.get(extract_url, params=params,
                             proxies={'http': None, 'https': None}, timeout=timeout)
            ips = _zdtps_parse(r.text or '')
        except Exception as e:
            log_info(f'❌ 站大爷提取异常 adr={adr}: {str(e)[:60]}')
            ips = []
        if ips:
            log_info(f'✓ 站大爷提取成功 adr={adr or "不限"} count={count} -> {len(ips)} 个')
            return ips
        log_info(f'⚠️  站大爷 adr={adr or "不限"} 无结果,放宽地区重试')
    return []


# ---- 讯客代理（星空代理 xkdaili.com，2026-12-09 接入）----
# 提取：GET /tools/XApi.ashx?apikey=&qty=&format=txt&split=2&sign=&area=440000
#   - sign 是订单级密钥，不绑参数（改 qty / 加 area 都不用重算）
#   - format=txt（默认，行分隔由 split 决定）| json（{"status":100,"data":[{ip,port,prov,city}]}）
#   - area 用国标 6 位省级码（440000=广东）；失败体 {"status":202,"info":"秘钥验证失败！"}
#   - 加白：调用方出口 IP 自动加白，94 这边不需要额外加白
def _xkdaili_params(cfg: Dict) -> Dict:
    """把 Redis/config 里的讯客配置规整成 {extract_url, apikey, sign, defaults}。

    兼容两种 schema：
      ① 平台写入的 {extract_url, apikey, sign, area, qty, format, split}（新）
      ② 直接存整条 url 的老写法（从 url 的 query 里抠参数）
    """
    url = (cfg.get('url') or cfg.get('extract_url') or '').strip()
    q = {}
    if url:
        try:
            from urllib.parse import urlparse, parse_qs
            sp = urlparse(url)
            q = {k: v[0] for k, v in parse_qs(sp.query).items()}
            base = f'{sp.scheme}://{sp.netloc}{sp.path}'
        except Exception:
            base = url
    else:
        base = ''
    if not base:
        host = cfg.get('host') or 'api2.xkdaili.com'
        path = cfg.get('path') or '/tools/XApi.ashx'
        base = f'http://{host}{path}'
    apikey = str(cfg.get('apikey') or q.get('apikey') or '').strip()
    sign = str(cfg.get('sign') or q.get('sign') or '').strip()
    defaults = {
        'format': str(cfg.get('format') or q.get('format') or 'txt').strip().lower(),
        'split': str(cfg.get('split') or q.get('split') or '2').strip(),
    }
    area = str(cfg.get('area') or q.get('area') or '').strip()
    if area:
        defaults['area'] = area
    return {'extract_url': base, 'apikey': apikey, 'sign': sign, 'defaults': defaults}


def _xkdaili_extract(cfg: Dict, province: Optional[str] = None, city: Optional[str] = None,
                     count: int = 1, timeout: int = 12) -> List[str]:
    """讯客提 count 个。area 用【省级】国标码；省级失败则放宽不限地区再试一次。"""
    conn = _xkdaili_params(cfg)
    if not (conn['apikey'] and conn['sign'] and conn['extract_url']):
        log_info(f'❌ 讯客配置缺失(apikey/sign/url): {conn}')
        return []
    params = {'apikey': conn['apikey'], 'sign': conn['sign'], 'qty': max(1, count)}
    params.update(conn['defaults'])
    # 地域：省级国标码（讯客官方只公示省级码；市级统一落省，避免 500）
    area = config.REGION_CODE.get((province or '').strip()) or conn['defaults'].get('area')
    areas: List[Optional[str]] = [area, None] if area else [None]
    for a in areas:
        p = dict(params)
        if a:
            p['area'] = a
        else:
            p.pop('area', None)
        try:
            r = requests.get(conn['extract_url'], params=p,
                             proxies={'http': None, 'https': None}, timeout=timeout)
            text = r.text or ''
        except Exception as e:
            log_info(f'❌ 讯客提取异常 area={a or "不限"}: {str(e)[:60]}')
            continue
        try:
            data = json.loads(text)
            if isinstance(data, dict) and str(data.get('status')) not in ('100',) and data.get('info'):
                log_info(f'❌ 讯客提取失败 area={a or "不限"} status={data.get("status")} info={data.get("info")}')
                # 秘钥/超频这类明确业务失败不再放宽重试
                if str(data.get('status')) in ('202', '203', '204', '205', '406', '207', '436', '432'):
                    return []
                continue
        except Exception:
            pass
        ips = _parse_route_proxy_response(text, params.get('format') or 'txt')
        if ips:
            log_info(f'✓ 讯客提取成功 area={a or "不限"} qty={count} -> {len(ips)} 个')
            return ips
        log_info(f'⚠️  讯客 area={a or "不限"} 无结果,放宽重试')
    return []


# ---- 站大爷白名单管理(www.zdopen.com/ShortEdgeProxy) ----
# 统一用 Get/Add/DelWhiteIp(逐个增删,不碰已有); 不用 SetIpWhiteList(整表覆盖会清掉服务器等已有IP)。
# ipList=逗号分隔; AddWhiteIp 不带 ipList = 绑定调用方当前出口IP。实测 code=="10001" 为成功。
def _zdtps_wl(action: str, merchant_id: Optional[str], extra: Optional[Dict] = None):
    """调用白名单接口,返回 (data_dict 或 None, conn)。"""
    cfg = load_proxy_source('zdtps', merchant_id)
    if not cfg:
        return None, None
    conn = _zdtps_conn(cfg)
    if not (conn['inst_id'] and conn['akey']):
        log_info(f'❌ 站大爷白名单配置缺失 inst_id/akey')
        return None, conn
    params = {'inst_id': conn['inst_id'], 'akey': conn['akey']}
    params.update(extra or {})
    try:
        r = requests.get(conn['whitelist_base'] + '/' + action + '/', params=params,
                         proxies={'http': None, 'https': None}, timeout=10)
        return r.json(), conn
    except Exception as e:
        log_info(f'❌ 白名单 {action} 异常: {str(e)[:60]}')
        return None, conn


def zdtps_whitelist_list(merchant_id: Optional[str] = None) -> Optional[List[str]]:
    """查当前白名单 IP 列表,失败返回 None。"""
    data, _ = _zdtps_wl('GetIpWhiteList', merchant_id)
    if not data:
        return None
    if str(data.get('code')) != '10001':
        log_info(f'❌ 查白名单失败 code={data.get("code")} msg={data.get("msg")}')
        return None
    return data.get('list') or []


def zdtps_whitelist_add(ip=None, merchant_id: Optional[str] = None):
    """加白名单。ip=None → 绑定【调用方当前出口 IP】(本机测试最常用);传 ip(str/逗号分隔/list)则加指定 IP。返回 (ok, msg)。"""
    extra = {}
    if ip:
        extra['ipList'] = ip if isinstance(ip, str) else ','.join(ip)
    data, _ = _zdtps_wl('AddWhiteIp', merchant_id, extra)
    if not data:
        return False, '请求失败(见日志)'
    ok = str(data.get('code')) == '10001'
    log_info(f'{"✓" if ok else "❌"} 加白名单 ip={ip or "本机出口"}: {data.get("msg")}')
    return ok, data.get('msg')


def _zdtps_wl_direct(inst_id, akey, action, extra=None,
                     whitelist_base='http://www.zdopen.com/ShortEdgeProxy'):
    """用【指定实例】的凭据直调白名单接口(不读 Redis,专供历史实例解绑用)。"""
    params = {'inst_id': inst_id, 'akey': akey}
    params.update(extra or {})
    try:
        r = requests.get(whitelist_base + '/' + action + '/', params=params,
                         proxies={'http': None, 'https': None}, timeout=10)
        return r.json()
    except Exception as e:
        log_info(f'❌ 白名单 {action}(inst={inst_id}) 异常: {str(e)[:60]}')
        return None


def zdtps_whitelist_release_legacy(ip, merchant_id: Optional[str] = None) -> List[str]:
    """把被【我们自己的历史实例】占着的 IP 从那些实例解绑,返回成功解绑的 inst_id 列表。

    只动 config.ZDTPS_LEGACY_INSTANCES 里列出的实例,且【先查再删】(确认该实例真持有这个 IP 才删),
    对未知实例不做任何写操作。
    """
    ips = [ip] if isinstance(ip, str) else list(ip or [])
    ips = [x for x in ','.join(str(i) for i in ips).split(',') if x]
    if not ips:
        return []
    conn = _zdtps_conn(load_proxy_source('zdtps', merchant_id) or {})
    wl_base, cur_inst = conn['whitelist_base'], conn['inst_id']
    released = []
    for legacy in (getattr(config, 'ZDTPS_LEGACY_INSTANCES', None) or []):
        li, la = legacy.get('inst_id'), legacy.get('akey')
        if not (li and la) or li == cur_inst:
            continue
        got = _zdtps_wl_direct(li, la, 'GetIpWhiteList', whitelist_base=wl_base)
        if not got or str(got.get('code')) != '10001':
            continue
        held = [x for x in (got.get('list') or []) if x in ips]
        if not held:
            continue
        d = _zdtps_wl_direct(li, la, 'DelWhiteIp', {'ipList': ','.join(held)}, whitelist_base=wl_base)
        if d and str(d.get('code')) == '10001':
            released.append(li)
            log_info(f'↪ 历史实例 {li} 释放 IP {held}（该 IP 被旧实例占着，当前实例绑不上）')
    return released


def zdtps_whitelist_add_smart(ip=None, merchant_id: Optional[str] = None):
    """加白名单;被「在其他实例/其他用户有绑定」拒绝时,自动从历史实例解绑后重试。

    返回 (ok, msg, released_from)。2026-11-12 的「代理连接失败」就是卡在这条链上:
    宽带换来的新出口 IP 早被 10-20 的旧实例扣着,AddWhiteIp 直接失败,当时是人工 Del 才绑上。
    """
    ok, msg = zdtps_whitelist_add(ip=ip, merchant_id=merchant_id)
    if ok or not ip:
        return ok, msg, []
    if '其他实例' not in str(msg or '') and '其他用户' not in str(msg or ''):
        return ok, msg, []
    released = zdtps_whitelist_release_legacy(ip, merchant_id)
    if not released:
        log_info(f'⚠️  加白被拒且无历史实例可解绑（需人工确认 IP 被谁占用）: {msg}')
        return ok, msg, []
    ok2, msg2 = zdtps_whitelist_add(ip=ip, merchant_id=merchant_id)
    return ok2, msg2, released


def ensure_egress_whitelisted(merchant_id: Optional[str] = None) -> List[str]:
    """探测本机出口公网 IP(多出口) → 查 zdtps 白名单 → 缺的补上(被历史实例占着时自动解绑)。

    返回在白名单内的出口 IP。启动时 / 定时巡检 / ProxyError 后台刷新都走这一个入口。
    """
    ips = get_egress_ip(want_all=True) or []
    if not ips:
        log_info('⚠️  未探测到出口IP,跳过白名单自动添加')
        return []
    current = zdtps_whitelist_list(merchant_id)   # None=查询失败
    if current is None:
        missing = ips                              # 查不到(接口异常),判断不了就全加,保证可用
    else:
        missing = [ip for ip in ips if ip not in current]
    if not missing:
        log_info(f'✓ 出口IP已在白名单,无需添加: {ips}')
        return ips
    ok, msg, released = zdtps_whitelist_add_smart(ip=missing, merchant_id=merchant_id)
    log_info(f'{"✓" if ok else "❌"} 白名单新增 {missing}: {msg}'
             + (f'（已从历史实例 {released} 解绑）' if released else ''))
    if ok:
        return ips
    return [ip for ip in ips if current and ip in current]  # 新增失败,返回已在白名单的那部分


# ---- 出口 IP 自愈:节流 + 异步触发 ----
# 动态宽带换 IP 后白名单就过期,所有走代理的请求都会 407(表现为「代理连接失败」)。
# 除了定时巡检,请求侧也要能自愈:撞到 ProxyError 就后台补一次白名单(不阻塞本次请求),
# 用 Redis 锁节流,5 个 worker 不会把服务商接口打爆。
_WHITELIST_REFRESH_LOCK_TMPL = 'mkt:prod:{merchant_id}:proxy:whitelist:refresh_lock'


def _refresh_throttle_ok(merchant_id: Optional[str], min_interval: int) -> bool:
    mid = merchant_id or config.MERCHANT_ID_DEFAULT
    try:
        return bool(_get_redis().set(
            _WHITELIST_REFRESH_LOCK_TMPL.format(merchant_id=mid), '1',
            nx=True, ex=max(30, int(min_interval))))
    except Exception:
        return True   # Redis 不可用时无法节流:宁可多发几次,也别不修


def maybe_async_whitelist_refresh(merchant_id: Optional[str] = None, min_interval: int = 300) -> bool:
    """ProxyError 后的自愈入口:节流通过 → 起后台线程补白名单,立刻返回,不影响本次请求耗时。"""
    if not _refresh_throttle_ok(merchant_id, min_interval):
        return False

    def _run():
        try:
            ensure_egress_whitelisted(merchant_id)
        except Exception as e:
            log_info(f'⚠️  后台补白名单失败: {str(e)[:80]}')

    threading.Thread(target=_run, daemon=True).start()
    return True


def zdtps_whitelist_del(ip, merchant_id: Optional[str] = None):
    """删白名单 IP(必填,str/逗号分隔/list)。返回 (ok, msg)。"""
    ipstr = ip if isinstance(ip, str) else ','.join(ip)
    data, _ = _zdtps_wl('DelWhiteIp', merchant_id, {'ipList': ipstr})
    if not data:
        return False, '请求失败(见日志)'
    ok = str(data.get('code')) == '10001'
    log_info(f'{"✓" if ok else "❌"} 删白名单 ip={ipstr}: {data.get("msg")}')
    return ok, data.get('msg')


def _extract_for_source(src_cfg: Dict, province: Optional[str], city: Optional[str], count: int) -> List[str]:
    """按代理源类型提取 count 个 ['ip:port',...](统一调度入口)。

    v2 路由表(type='route')：直接 GET 配置时算好的最终 URL，零地域转换。
    其余走老逻辑（zdtps 拼 adr / shenlong city→area）。
    """
    t = (src_cfg or {}).get('type')
    if t == 'route':
        return _extract_by_final_url(src_cfg.get('route_entry') or {}, count=count,
                                     province=province, city=city)
    if t == 'zdtps':
        return _zdtps_extract(src_cfg, province=province, city=city, count=count)
    if t == 'shenlong':
        area_city = nearest_supported_city(city) if city else random.choice(list(config.SHENLONG_SUPPORTED))
        return _extract_batch(area_city, count)   # 神龙 key 轮换批量重试(key/sign 取自 config.SHENLONG_KEYS)
    if t == 'xkdaili':
        return _xkdaili_extract(src_cfg, province=province, city=city, count=count)
    log_info(f'❌ 不支持的代理源类型 type={t}')
    return []


def _fmt_proxy(proxy: Optional[str], as_dict: bool):
    """ip:port -> 字符串 或 requests 可用的 {'http':..,'https':..}。"""
    if not proxy:
        return None
    if as_dict:
        url = f'http://{proxy}'
        return {'http': url, 'https': url}
    return proxy


def _haversine(a, b):
    """两点(lng,lat)球面距离(km)。"""
    lng1, lat1 = a
    lng2, lat2 = b
    radius = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lng2 - lng1)
    h = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * radius * math.asin(math.sqrt(h))


def nearest_supported_city(city: str) -> str:
    """
    目标城市若不是神龙支持节点,返回地理上最近的支持城市;本身支持则原样返回。
    目标城市经纬度未知时,回退到随机支持城市。
    """
    if city in config.SHENLONG_SUPPORTED:
        return city
    geo = config.CITY_GEO.get(city)
    if not geo:
        fallback = random.choice(list(config.SHENLONG_SUPPORTED))
        log_info(f'⚠️  未知城市经纬度 {city}，回退随机支持城市 {fallback}')
        return fallback
    best, best_d = None, float('inf')
    for c in config.SHENLONG_SUPPORTED:
        g = config.CITY_GEO.get(c)
        if not g:
            continue
        d = _haversine(geo, g)
        if d < best_d:
            best, best_d = c, d
    log_info(f'📍 {city} 非神龙节点，取最近支持城市 {best} (~{best_d:.0f}km)')
    return best


def _city_to_area(city: str) -> str:
    """城市 -> area 编码。支持城市查表;否则当作已是编码直接用。"""
    return config.SHENLONG_SUPPORTED.get(city, city)


def extract_short_proxy_by_city(
    city: str,
    count: int = 1,
    timeout: int = 10,
    extra_params: Optional[Dict] = None,
    key_index: Optional[int] = None,
) -> List[str]:
    """
    从神龙短效代理【按城市】提取代理 IP，返回 ['ip:port', ...]，失败返回 []。

    ⚠️ IP 存活时间：实测单个短效 IP 存活约 3 分钟(上海 176s / 大连 181s)，用满 ~2.5 分钟
        建议重提。该时长由神龙套餐决定，链接无独立时长参数(mr=去重, pattern=格式)。

    Args:
        city: 支持城市名(如 '上海')或 6 位国标行政区划编码(如 '310000')。
        count: 本次提取数量。
        timeout: 请求超时(秒)。
        extra_params: 透传给接口的额外参数，覆盖默认值(如 {'life': 5})。
        key_index: 指定用第几个 key(None=按游标轮换)。key/sign 取自 config.SHENLONG_KEYS。

    Returns:
        ['ip:port', ...]；失败或无结果返回 []。
    """
    area = _city_to_area(city)
    params = dict(config.SHENLONG_EXTRACT_PARAMS)
    params.update(_pick_key(key_index))    # 轮换注入 key + sign
    params['area'] = area
    params['count'] = count
    if extra_params:
        params.update(extra_params)

    try:
        resp = requests.get(config.SHENLONG_EXTRACT_URL, params=params,
                            proxies={'http': None, 'https': None}, timeout=timeout)
        text = (resp.text or '').strip()
    except Exception as e:
        log_info(f'❌ 神龙提取请求异常 city={city} area={area}: {e}')
        return []

    # 神龙无论成功失败都可能返回 JSON(错误固定 JSON，pattern=json 成功也是 JSON)。
    data = None
    try:
        data = json.loads(text)
    except Exception:
        data = None

    if isinstance(data, dict):
        code = data.get('code')
        rows = data.get('data')
        if code in (0, 200, '0', '200') and isinstance(rows, list):
            result = []
            for item in rows:
                if isinstance(item, dict):
                    ip, port = item.get('ip'), item.get('port')
                    if ip and port:
                        result.append(f'{ip}:{port}')
                elif isinstance(item, str) and ':' in item:
                    result.append(item.strip())
            log_info(f'✓ 神龙提取成功 city={city} area={area} count={count} -> {len(result)} 个')
            return result
        log_info(f'❌ 神龙提取失败 city={city} area={area}: code={code} msg={data.get("msg")}')
        return []

    # txt 成功：每行一个 ip:port
    result = [ln.strip() for ln in text.splitlines() if ':' in ln and ln.strip()]
    if result:
        log_info(f'✓ 神龙提取成功 city={city} area={area} count={count} -> {len(result)} 个')
    else:
        log_info(f'⚠️  神龙提取无结果 city={city} area={area}: {text[:120]}')
    return result


def _extract_batch(city: str, batch: int) -> List[str]:
    """提 batch 个:一次 count=batch 提取;失败则轮换 key 顺延重试。"""
    global _key_rr
    n = len(config.SHENLONG_KEYS)
    start = _key_rr
    _key_rr += 1
    for off in range(n):
        idx = (start + off) % n
        ips = extract_short_proxy_by_city(city, count=batch, key_index=idx)
        if ips:
            return ips
        log_info(f'  key[{idx}] 提取失败，尝试下一个 key')
    return []


# ==================== 短效代理用量统计(源+省+市+日期) ====================
# 取代理时累计:req=使用(请求)次数(每次取用,含复用);proxy=实际消耗(从上游新提取)的代理数(复用不计)。
# 存:Hash mkt:prod:<商户>:proxy:stat:<源>:<省>:<市>,field=<日期>:req / <日期>:proxy。
STAT_TTL = 100 * 86400   # 统计 key 保留 ~100 天(每次写刷新)


def _stat_key(merchant_id: Optional[str], source: str, province: str, city: str) -> str:
    mid = merchant_id or config.MERCHANT_ID_DEFAULT
    return f'mkt:prod:{mid}:proxy:stat:{source}:{province or "_"}:{city or "_"}'


def stat_incr(source: str, province: str, city: str, merchant_id: Optional[str] = None,
              req: int = 0, proxy: int = 0, day: Optional[str] = None) -> None:
    """累计短效代理用量(失败不影响取代理)。req=请求数, proxy=消耗代理数。"""
    if not (req or proxy):
        return
    day = day or time.strftime('%Y-%m-%d')
    key = _stat_key(merchant_id, source, province, city)
    try:
        r = _get_redis()
        pipe = r.pipeline()
        if req:
            pipe.hincrby(key, f'{day}:req', req)
        if proxy:
            pipe.hincrby(key, f'{day}:proxy', proxy)
        pipe.expire(key, STAT_TTL)
        pipe.execute()
    except Exception as e:
        log_info(f'⚠️  写代理统计失败 {key}: {e}')


def query_proxy_stats(merchant_id: Optional[str] = None, days: int = 7, date: Optional[str] = None,
                      source: Optional[str] = None, province: Optional[str] = None,
                      city: Optional[str] = None) -> Dict:
    """
    查短效代理用量。默认近 days 天;传 date(YYYY-MM-DD)只查某天。可按 source/province/city 过滤。
    返回 {tree:{源:{省:{市:{日期:{req,proxy}}}}}, totals:{req,proxy}, dates:[...]}。
    """
    mid = merchant_id or config.MERCHANT_ID_DEFAULT
    if date:
        allow = {date}
    else:
        days = max(1, int(days or 7))
        today = datetime.now()
        allow = {(today - timedelta(days=i)).strftime('%Y-%m-%d') for i in range(days)}
    prefix = f'mkt:prod:{mid}:proxy:stat:'
    tree: Dict = {}
    totals = {'req': 0, 'proxy': 0}
    try:
        r = _get_redis()
    except Exception as e:
        log_info(f'⚠️  查代理统计 Redis 不可用: {e}')
        return {'tree': {}, 'totals': totals, 'dates': sorted(allow)}
    keys, cursor = [], 0
    while True:
        cursor, batch = r.scan(cursor=cursor, match=prefix + '*', count=500)
        keys.extend(batch)
        if cursor == 0:
            break
    for key in keys:
        parts = key[len(prefix):].split(':')
        if len(parts) != 3:
            continue
        s, p, c = parts
        p = '' if p == '_' else p
        c = '' if c == '_' else c
        if source and s != source:
            continue
        if province and p != province:
            continue
        if city and c != city:
            continue
        for field, val in (r.hgetall(key) or {}).items():
            try:
                d, kind = field.rsplit(':', 1)
            except ValueError:
                continue
            if d not in allow or kind not in ('req', 'proxy'):
                continue
            try:
                n = int(val)
            except (TypeError, ValueError):
                continue
            node = tree.setdefault(s, {}).setdefault(p, {}).setdefault(c, {}).setdefault(d, {'req': 0, 'proxy': 0})
            node[kind] += n
            totals[kind] += n
    return {'tree': tree, 'totals': totals, 'dates': sorted(allow)}


# ==================== 坏代理黑名单 ====================
# 短效代理会被上游整批失效（2026-11-07 站大爷账号降级：全省只发同一个 IP、端口大面积不可达）。
# 池里的 ip:port 一旦判死，不记下来的话，池 TTL（160s）内每次轮巡都会再拿到它，
# 一个请求就白等一个 15s 超时 —— 所以按「源」维度把坏 ip:port 记进 Redis set，轮巡时跳过。
PROXY_BAD_TTL = 180   # 与短效池 TTL 同量级；过期自动恢复候选资格（端口可能被上游重启）
# 这些返回值说明「是代理/网络这一层挂了」，而不是账号/参数问题
PROXY_ERROR_HINTS = ('代理连接失败', '请求超时', '网络连接失败', 'ProxyError',
                     'ConnectionError', '隧道连接失败')


def _bad_key(source: Optional[str], merchant_id: Optional[str] = None) -> str:
    mid = merchant_id or config.MERCHANT_ID_DEFAULT
    return f'mkt:prod:{mid}:proxy:bad:{source or config.PROXY_SOURCE_DEFAULT}'


def _as_ip_port(proxy) -> str:
    """'ip:port' / {'http': 'http://ip:port'} / bytes → 'ip:port'；认不出返回 ''。"""
    if not proxy:
        return ''
    if isinstance(proxy, dict):
        proxy = proxy.get('https') or proxy.get('http') or ''
    if isinstance(proxy, bytes):
        proxy = proxy.decode('utf-8', 'ignore')
    s = str(proxy).strip()
    if '://' in s:
        s = s.split('://', 1)[1]
    if '@' in s:          # 带账号密码的代理串
        s = s.rsplit('@', 1)[1]
    return s.rstrip('/')


def mark_proxy_bad(proxy, source: Optional[str] = None, merchant_id: Optional[str] = None,
                   ttl: int = PROXY_BAD_TTL, reason: str = '') -> bool:
    """把本次用挂的短效代理记进黑名单（下次轮巡跳过它）。失败不影响主流程。"""
    ip_port = _as_ip_port(proxy)
    if not ip_port:
        return False
    key = _bad_key(source, merchant_id)
    try:
        r = _get_redis()
        pipe = r.pipeline()
        pipe.sadd(key, ip_port)
        pipe.expire(key, ttl)
        pipe.execute()
        log_info(f'🚫 代理进黑名单 {ip_port} (T={ttl}s)' + (f' 原因={reason[:40]}' if reason else ''))
        return True
    except Exception as e:
        log_info(f'⚠️  写代理黑名单失败 {ip_port}: {e}')
        return False


def is_proxy_bad(proxy, source: Optional[str] = None, merchant_id: Optional[str] = None) -> bool:
    """该 ip:port 是否在（未过期的）黑名单里。Redis 不可用按「不坏」处理。"""
    ip_port = _as_ip_port(proxy)
    if not ip_port:
        return False
    try:
        return bool(_get_redis().sismember(_bad_key(source, merchant_id), ip_port))
    except Exception:
        return False


def clear_proxy_bad(source: Optional[str] = None, merchant_id: Optional[str] = None) -> int:
    """清空黑名单（人工排查/上游修好后调用），返回删掉的个数。"""
    try:
        r = _get_redis()
        key = _bad_key(source, merchant_id)
        n = int(r.scard(key) or 0)
        r.delete(key)
        log_info(f'🧹 清空代理黑名单 {key}（{n} 个）')
        return n
    except Exception as e:
        log_info(f'⚠️  清空代理黑名单失败: {e}')
        return 0


def is_proxy_error(message) -> bool:
    """返回消息是否属于代理/网络层故障（可安全判 system，不误伤账号）。"""
    s = str(message or '')
    return any(h in s for h in PROXY_ERROR_HINTS)


def get_short_proxy(
    city: Optional[str] = None,
    province: Optional[str] = None,
    source: Optional[str] = None,
    merchant_id: Optional[str] = None,
    count: int = 1,
    force_new: bool = False,
    as_dict: bool = False,
    ttl: Optional[int] = None,
    expire: Optional[int] = None,
    min_sess: int = 0,
) -> Optional[Union[str, Dict[str, str]]]:
    """
    取【一个】短效代理。核心：Redis 池 + 多进程原子轮巡。

    流程：
      1) city 不传 -> 从 config.SHENLONG_SUPPORTED 随机一个支持城市；
         city 不是神龙节点 -> 自动取最近支持城市(nearest_supported_city，如 深圳->珠海)；
      2) force_new=False 且池有缓存：用 RPOPLPUSH 从该城市 Redis 池【原子轮巡】取一个
         (多进程安全：每次调用轮流拿池里下一个，不重复提取、不冲突；不管 count 多少都走这条)；
      3) 池空(TTL 到期自动清)或 force_new：一次提 count 个入池(整池 TTL=ttl)，再轮巡取一个；
         提新时用 NX 锁防多进程惊群重复提取。
      Redis 不可用则降级：直接提 1 个返回。

    Args:
        city: 城市名/国标编码；None=随机支持城市(仅神龙用)。
        province: 省份(zdtps 用,作 adr "省,市";取不到退仅省)。
        source: 代理源名,默认 config.PROXY_SOURCE_DEFAULT='zdtps';'shenlong'=走神龙。
        merchant_id: 商户ID(默认 100001),决定代理配置 Hash key 与池 key 的隔离。
        count: 池空需提新时，一次提取入池的数量(默认 1)；池里有缓存且非 force_new 时此参数不生效(直接轮巡)。
        force_new: True=清空该城市池并重提。
        as_dict: True 返回 {'http':'http://ip:port','https':'http://ip:port'}(requests 直接用)；
                 False(默认)返回 'ip:port'。
        expire: 代理过期时间秒(默认 config.SHORT_PROXY_CONFIG['expire']=180)。
        ttl: 池存活秒数;默认 = expire-20。显式传则覆盖。

    Returns:
        'ip:port' / {'http','https'} / None。

    示例:
        get_short_proxy()                      # 随机城市，轮巡复用
        get_short_proxy('上海')                # 指定城市
        get_short_proxy('深圳')                # 自动落到最近支持城市(珠海)
        get_short_proxy('上海', as_dict=True)  # requests 可直接 proxies=
        get_short_proxy('上海', force_new=True)# 清池重提
    """
    source = source or config.PROXY_SOURCE_DEFAULT
    merchant_id = merchant_id or config.MERCHANT_ID_DEFAULT

    # ---- v2 路由表优先（2026-11-21）----
    # 平台后台已把中文省市换成平台地域参数、算好最终 URL，这里只按号的城市查表并直接 GET。
    # 老版平台没写 "route" field → 整段跳过，下面原样走老逻辑，保证可独立发版。
    src_cfg = None
    route = load_proxy_route(merchant_id)
    if route:
        entry, level, route_msg = select_proxy_route(route, province, city)
        if route_msg:
            log_info(route_msg)  # 回退全国兜底 / 无配置：都记日志，但不抛错
        if entry:
            # 「D与账号一致」：把本次提取 URL 的时长参数提升到 min_sess（不改用户保存的配置）
            if min_sess and min_sess > 0:
                entry = dict(entry)
                _old_url = entry.get('url') or ''
                entry['url'] = _apply_min_sess(_old_url, min_sess)
                if entry['url'] != _old_url:
                    log_info(f'⏱ D与账号一致：提取时长参数已提升至 {min_sess} 分钟')
            # source 按平台隔离，池/黑名单/统计都跟着走；loc 带上命中层级避免不同链接串池
            source = f'route:{entry.get("provider") or "default"}'
            _dflt = route.get('default') or {}
            src_cfg = {'type': 'route', 'route_entry': entry, 'route_level': level,
                       # 城市没货时是否自动改用省级（后台开关，默认开；老路由表没有该字段也按开）
                       'city_fallback': _dflt.get('province_fallback', True)}
    if src_cfg is None:
        src_cfg = load_proxy_source(source, merchant_id)
        if not src_cfg:
            return None

    # 命中层级（仅 v2 路由有；老逻辑为空，下面「城市无货回退省级」只对路由生效）
    level = (src_cfg or {}).get('route_level') or ''

    cfg = config.SHORT_PROXY_CONFIG
    # 过期时间(默认 config 180),实际池 TTL = 过期时间 - 20
    expire = cfg.get('expire', 180) if expire is None else expire
    ttl = (expire - 20) if ttl is None else ttl

    # 1) 定地域(作池 key 的一部分):神龙按城市落到最近支持节点;zdtps 按 省/市;v2 按命中层级。
    if src_cfg.get('type') == 'route':
        level = src_cfg.get('route_level') or 'default'
        loc = f'{level}:{(province or "")}{(f"_{city}" if city else "")}' or 'any'
    elif src_cfg.get('type') == 'shenlong':
        if not city:
            city = random.choice(list(config.SHENLONG_SUPPORTED))
            log_info(f'🎲 未指定城市，随机选 {city}')
        loc = nearest_supported_city(city)
    else:
        loc = (province or '') + (f'_{city}' if city else '') or 'any'
    area_city = loc  # 下方日志/池沿用此名
    # 池 key 按 商户+源+地域 隔离,不同源/地域互不串
    rk = f'mkt:prod:{merchant_id}:proxy:pool:{source}:{loc}'

    # 统计维度:神龙(省=按落点城市推导, 市=落点城市);其余按传入省/市
    if src_cfg.get('type') == 'shenlong':
        st_prov, st_city = city_to_province(loc), loc
    else:
        st_prov, st_city = (province or ''), (city or '')

    def _stat_use(req=0, proxy=0):
        stat_incr(source, st_prov, st_city, merchant_id=merchant_id, req=req, proxy=proxy)

    def _ret(px):
        # 出口 IP 补齐：神龙等提取接口不带出口字段的渠道，首次取用时经代理探测一次并写缓存，
        # 供 login_manager._set_proxy_meta / X-Proxy-Exit 回传（探测失败不影响返回代理）
        try:
            ensure_proxy_exit(px)
        except Exception:
            pass
        return _fmt_proxy(px, as_dict)

    def _pool_take(tag='轮巡复用'):
        """从池里轮巡取一个 ip:port；撞到黑名单就【丢弃】继续取，最多看一池长度次。

        RPOPLPUSH 保证多进程原子轮转；坏代理直接 LREM 出池，避免同一进程反复拿到同一个死端口。
        """
        if r is None:
            return None
        try:
            n = int(r.llen(rk) or 0)
        except Exception:
            n = 1
        for _ in range(max(1, min(n, 50))):
            try:
                p = r.rpoplpush(rk, rk)
            except Exception as e:
                log_info(f'⚠️  读 Redis 池失败 city={area_city}: {e}')
                return None
            if not p:
                return None
            if is_proxy_bad(p, source, merchant_id):
                try:
                    r.lrem(rk, 1, p)      # 坏代理出池，别再轮回来
                except Exception:
                    pass
                log_info(f'🚫 {tag} 跳过坏代理 city={area_city} -> {_as_ip_port(p)}')
                continue
            return p
        return None

    try:
        r = _get_redis()
    except Exception as e:
        log_info(f'⚠️  Redis 不可用，降级直接提取 city={area_city}: {e}')
        r = None

    # 2) 轮巡复用(RPOPLPUSH 原子轮转，多进程安全；自动跳过黑名单)
    # min_sess（D与账号一致）不走池复用：池里可能是别人提的短时长代理，必须现提保证时长
    if r is not None and not force_new and not min_sess:
        p = _pool_take()
        if p:
            log_info(f'♻️  轮巡复用 city={area_city} -> {p}')
            _stat_use(req=1)
            return _ret(p)

    # 3) 提新入池(NX 锁防多进程惊群)
    lock_key = rk + ':lock'
    got_lock = False
    if r is not None:
        try:
            got_lock = bool(r.set(lock_key, '1', nx=True, ex=20))
        except Exception:
            got_lock = False
        if not got_lock and not force_new and not min_sess:
            # 别的进程正在补池，稍等后再轮巡一次
            time.sleep(1.5)
            p = _pool_take('他进程补池后复用')
            if p:
                log_info(f'♻️  (他进程已补池)轮巡复用 city={area_city} -> {p}')
                _stat_use(req=1)
                return _ret(p)

    try:
        ips = _extract_for_source(src_cfg, province, city, count)
        if not ips and src_cfg.get('type') == 'zdtps':
            # 自愈:提取失败多半是换了网络出口、当前IP不在白名单(判断不了具体原因就直接)
            #       取当前网络IP+加该源白名单一次,再重试一次(office↔home 换网没重启也能恢复)。
            log_info(f'⚠️  {source} 提取失败,尝试自动加白名单后重试…')
            try:
                if ensure_egress_whitelisted(merchant_id):
                    ips = _extract_for_source(src_cfg, province, city, count)
            except Exception as e:
                log_info(f'自愈加白名单异常: {e}')
        if not ips:
            # 城市级命中但没有货（星宇对无 IP 的城市返回 data=[]，code 仍是 0）：
            # 不能让这一单就这么挂掉——退回省级链接再取一次（省级池是另一个 key，互不影响）。
            if city and level in ('override:city', 'default:city') and src_cfg.get('city_fallback', True):
                log_info(f'⚠️  {city} 无可用代理（提取返回空），回退省级重试一次 '
                         f'source={source} merchant={merchant_id}')
                back = get_short_proxy(
                    None, province=province, source=source, merchant_id=merchant_id,
                    count=count, force_new=force_new, as_dict=as_dict,
                    ttl=ttl, expire=expire, min_sess=min_sess)
                if back:
                    log_info(f'✅ 已回退省级拿到代理 city={city} -> {_as_ip_port(back if isinstance(back, str) else (back.get("http") or ""))}')
                    return back
            log_info(f'❌ 提取短效代理失败 source={source} loc={area_city}')
            return None
        # 上游可能把刚判死的端口又发回来 → 入池前再滤一遍（全坏就照原样用，别把可用性彻底掐死）
        fresh = [i for i in ips if not is_proxy_bad(i, source, merchant_id)]
        if len(fresh) < len(ips):
            log_info(f'🚫 新提 {len(ips)} 个里有 {len(ips) - len(fresh)} 个在黑名单，已剔除')
            if not fresh:
                log_info(f'⚠️  新提的代理全在黑名单（上游疑似降级/持续发同一批死端口）'
                         f' source={source} loc={area_city}，本次仍按原样返回')
            else:
                ips = fresh
        _stat_use(req=1, proxy=len(ips))   # 本次取用1 + 新消耗 len(ips) 个短效代理
        if r is not None:
            try:
                pipe = r.pipeline()
                if force_new:
                    pipe.delete(rk)
                pipe.rpush(rk, *ips)
                pipe.expire(rk, ttl)
                pipe.execute()
                p = _pool_take()
                log_info(f'🆕 提取 {len(ips)} 个入池 city={area_city} (TTL={ttl}s)，取用 {p or ips[0]}')
                return _ret(p or ips[0])
            except Exception as e:
                log_info(f'⚠️  写 Redis 池失败(不影响返回) city={area_city}: {e}')
        return _ret(ips[0])
    finally:
        if got_lock and r is not None:
            try:
                r.delete(lock_key)
            except Exception:
                pass


if __name__ == '__main__':
    # # 本地自测：先把 config.SHENLONG_KEYS 换成真实值再跑。
    # log_info('--- 随机城市 ---')
    # log_info(f'随机: {get_short_proxy()}')
    # log_info('--- 轮巡复用(上海连取4次，应在池内IP间轮转) ---')
    # for _ in range(4):
    #     log_info(f'上海: {get_short_proxy("上海")}')
    # log_info('--- as_dict ---')
    # log_info(f'{get_short_proxy("上海", as_dict=True)}')
    # log_info('--- 不支持城市->最近支持城市 ---')
    # log_info(f'深圳: {get_short_proxy("深圳")}')
    # log_info('--- force_new ---')
    # log_info(f'强制新: {get_short_proxy("上海", force_new=True)}')
    ips = get_egress_ip()
    print(ips)
    print(zdtps_whitelist_add(ips, config.MERCHANT_ID_DEFAULT))
