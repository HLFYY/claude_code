#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""dpool_filler.py — D 值池补池器（2026-12-15）

背景（老板定的口径）
--------------------
* D（数美设备指纹）出生后 30 秒内发码必挂 707053，90 秒后正常；隔天还能用；
* D 跟出生 IP 无关（南京造的 D 走天津出口照样过），只跟城市有关；
* 所以：批量造 → 存池 → 出生满 90 秒才许领 → 老的先用 → 5 天停用 / 7 天删。

本进程干三件事
--------------
1. 补水：按 config.DPOOL_TIERS（A/B 档城市垫底数）+ config.DPOOL_FALLBACK（全国 1000 条）
   算缺口，用该城市代理调农场 /gen 批量造（单请求 count=5，一轮最多 10 个请求）；
2. 清扫：每轮调一次平台 /client/dpool/cleanup（超 5 天停用、10 分钟未回报回收、7 天删）；
3. 记账：造出来的 D 一律 status=free 入库，city=造它时用的代理城市。

启动：/home/pi/venv/python3-forcrawl/bin/python dpool_filler.py
"""
import os
import sys
import time
import threading
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import requests
import redis

import config
from d_farm import fetch_d_many
from utils import get_short_proxy

DP = config.DPOOL
TIERS = config.DPOOL_TIERS
FALLBACK_TARGET = config.DPOOL_FALLBACK['target']
PLAT = config.DPOOL_PLATFORM

BASE = PLAT['base'].rstrip('/')
REDIS = redis.Redis(host=PLAT['redis_host'], port=int(PLAT['redis_port']),
                    password=PLAT['redis_pwd'], decode_responses=True,
                    socket_timeout=20, health_check_interval=20)
TOKEN_KEY = f"mkt:{PLAT['env']}:{PLAT['supply']}:client:token"
DAILY_KEY = "mcd:dpool:fill:{date}"

_lock = threading.Lock()
_log_lock = threading.Lock()


def log(msg):
    with _log_lock:
        print('[%s] [dpool-filler] %s' % (time.strftime('%Y-%m-%d %H:%M:%S'), msg), flush=True)


def _token():
    # 优先用配置里写死的 token（本机直连 account-api），Redis 里没有这个 key 时也能跑
    t = str(PLAT.get('token') or '').strip()
    if t:
        return t
    return (REDIS.get(TOKEN_KEY) or '').strip()


def _api(path, body=None, method='GET', params=None):
    url = BASE + '/api/v1/client' + path
    h = {'X-Client-Token': _token()}
    for i in range(2):
        try:
            if method == 'GET':
                r = requests.get(url, params=params, headers=h, timeout=25)
            else:
                r = requests.post(url, json=body or {}, headers=h, timeout=25)
            j = r.json() if (r.text or '').strip() else {}
            if r.status_code >= 400:
                raise RuntimeError(str(j.get('message') or r.text)[:160])
            return j.get('data') if isinstance(j, dict) and 'data' in j else j
        except Exception as e:
            if i == 1:
                log('平台接口失败 %s: %s' % (path, e))
                return None
            _reload_token()


_token_cache = {'t': ''}


def _reload_token():
    """client_token 在 Redis 里可能被平台轮换，读不到就报错提醒。"""
    t = _token()
    if not t:
        log('⚠ 取不到 client_token（%s），平台接口会 401' % TOKEN_KEY)
    _token_cache['t'] = t


def snapshot():
    return _api('/dpool/snapshot') or {}


def add_d(d, device_id, token, city, province, exit_ip, birth_proxy, source='farm'):
    return _api('/dpool/add', {
        'd': d, 'device_id': device_id, 'token': token, 'source': source,
        'city': city, 'province': province, 'exit_ip': exit_ip, 'birth_proxy': birth_proxy,
    }, method='POST')


def cleanup():
    return _api('/dpool/cleanup', {}, method='POST')


def _daily_used():
    key = DAILY_KEY.format(date=time.strftime('%Y%m%d'))
    try:
        return int(REDIS.get(key) or 0)
    except Exception:
        return 0


def _daily_inc(n):
    key = DAILY_KEY.format(date=time.strftime('%Y%m%d'))
    try:
        REDIS.incrby(key, n)
        REDIS.expire(key, 2 * 86400)
    except Exception:
        pass


def tier_of(city):
    for name, cfg in TIERS.items():
        if city in cfg['cities']:
            return name, cfg
    return 'C', {'floor': 0, 'max': 40}


CITY_PROVINCE = getattr(config, 'DPOOL_CITY_PROVINCE', {})


def proxy_for_city(city):
    """取一条代理，返回 (proxy_url, 实际城市)。

    先按「省+市」精确取（只传城市名匹配不到地域，2026-12-15 实测）；
    该城市没可用 IP 时退全国任意出口，此时城市标记为空（进全国兜底池）。
    """
    prov = CITY_PROVINCE.get(city, '')
    try:
        d = get_short_proxy(city or None, province=prov or None, as_dict=True, force_new=True)
    except Exception as e:
        log('取代理失败 city=%s: %s' % (city, e))
        d = None
    if d:
        return (d.get('https') or d.get('http') or '').strip(), city
    if city:
        try:
            d = get_short_proxy(None, as_dict=True, force_new=True)
        except Exception as e:
            log('退全国取代理失败: %s' % e)
            d = None
        if d:
            return (d.get('https') or d.get('http') or '').strip(), ''
    return '', city


def exit_ip_of(proxy_url):
    ip = ''
    try:
        from utils import get_proxy_exit
        from utils import proxy_url_to_ip_port
        ip = get_proxy_exit(proxy_url_to_ip_port(proxy_url)) or ''
    except Exception:
        pass
    return ip


def _ip_port(proxy_url):
    try:
        from login_manager import proxy_url_to_ip_port
        return proxy_url_to_ip_port(proxy_url)
    except Exception:
        return ''


def make_city_batches(city, province, items_need, max_req):
    """一个城市取**一条**代理，用这条代理发多个 count 请求（省代理额度）。

    老板要求：单请求 count=5、一轮最多 10 个请求，不拆更细。
    返回入库条数。
    """
    px, real_city = proxy_for_city(city)
    if not px:
        return 0
    exit_ip = ''
    try:
        from utils import get_proxy_exit
        exit_ip = get_proxy_exit(_ip_port(px)) or ''
    except Exception:
        pass
    made = 0
    req = 0
    while items_need > 0 and req < max_req:
        req += 1
        items = fetch_d_many(px, count=min(DP['count_per_req'], items_need))
        if not items:
            break
        for it in items:
            if add_d(it['d'], it.get('device_id') or '', '', real_city, province, exit_ip, px):
                made += 1
        items_need -= len(items)
    if made:
        log('补池 %s：入库 %d 条（%d 个请求，出口 %s）'
            % (real_city or '任意', made, req, exit_ip or '?'))
    return made


def plan_gaps(snap):
    """返回 [(city, province, need), ...]，按缺口大小排。"""
    ready_by_city = snap.get('by_city') or {}
    total_ready = int(snap.get('ready') or 0)
    gaps = []
    city_sum = 0
    for tier_name, cfg in TIERS.items():
        for city in cfg['cities']:
            have = int(ready_by_city.get(city) or 0)
            city_sum += have
            need = cfg['floor'] - have
            if need > 0:
                gaps.append((city, '', min(need, cfg['max'])))
    # 全国兜底：把非 A/B 城市的部分 + A/B 差额一起算（A/B 造出来也能兜底）
    fallback_have = max(0, total_ready)
    need_all = FALLBACK_TARGET - fallback_have
    gaps.sort(key=lambda x: -x[2])
    if need_all > 0:
        # 兜底缺口用热门城市轮流造（城市代理池里这些城市最稳）
        hot = TIERS['A']['cities'][:]
        i = 0
        while need_all > 0 and hot:
            city = hot[i % len(hot)]
            take = min(need_all, 10)
            gaps.append((city, '', take))
            need_all -= take
            i += 1
    return gaps


def fill_round():
    snap = snapshot()
    if not snap:
        return 0
    gaps = plan_gaps(snap)
    if not gaps:
        return 0

    left_today = DP['daily_cap'] - _daily_used()
    if left_today <= 0:
        log('今日造量已到上限 %d，停造' % DP['daily_cap'])
        return 0

    # 一轮总预算：请求数上限 × 单请求条数
    budget_items = min(DP['count_per_req'] * DP['max_req_per_round'], left_today)
    made = 0
    with ThreadPoolExecutor(max_workers=5) as pool:
        futs = []
        for city, province, need in gaps:
            if budget_items <= 0:
                break
            need = min(need, budget_items)
            reqs = max(1, min((need + DP['count_per_req'] - 1) // DP['count_per_req'],
                              DP['max_req_per_round']))
            futs.append(pool.submit(make_city_batches, city, province, need, reqs))
            budget_items -= min(need, reqs * DP['count_per_req'])
        for f in futs:
            try:
                made += f.result()
            except Exception as e:
                log('造 d 异常: %s' % e)
    if made:
        _daily_inc(made)
        log('本轮入库 %d 条（今日累计 %d / 上限 %d）' % (made, _daily_used(), DP['daily_cap']))
    return made


def main():
    log('启动：间隔 %ds，单请求 %d 条，单轮 ≤%d 请求，全国兜底 %d，日上限 %d'
        % (DP['fill_interval'], DP['count_per_req'], DP['max_req_per_round'],
           FALLBACK_TARGET, DP['daily_cap']))
    _reload_token()
    last_clean = 0
    while True:
        try:
            if time.time() - last_clean > 60:
                r = cleanup()
                if r and any(r.get(k) for k in ('expired', 'recycled', 'purged')):
                    log('清扫：过期 %s / 回收 %s / 删除 %s'
                        % (r.get('expired'), r.get('recycled'), r.get('purged')))
                last_clean = time.time()
            fill_round()
        except Exception as e:
            log('轮次异常: %s' % e)
        time.sleep(DP['fill_interval'])


if __name__ == '__main__':
    main()