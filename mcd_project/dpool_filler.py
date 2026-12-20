#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""dpool_filler.py — D 值池补池器 v2（2026-12-19 老板口径）

规矩（和旧版 5 天 / 1 万条 / 全国兜底完全不同）
------------------------------------------
* D 必须挂城市 + 省份，池里不留「无地域」的 D，也没有全国兜底；
* 只用 12 小时内的新 D（后端 claim/cleanup 卡），过了就作废；
* 出生满 90 秒才许领（后端卡，这里只管造）；
* 按真实业务需求补：最近 3 天用过 / 正在跑的城市，每城备 TARGET_CITY 条熟 D；
  任务只填省份的（广东、天津这类占大头），按省备 TARGET_PROV 条；
* 代理用四家真实商户自己的城市代理配置（100014 星宇 / 100015 站大爷 /
  100016、100017 神龙），谁取得到就用谁，绝不退「全国随机」；
* 日造量上限 300（旧版 1 万，纯浪费）。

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
import pymysql

import config
from d_farm import fetch_d
from utils import (get_short_proxy, get_proxy_exit, remember_proxy_exit,
                   probe_exit_ip)

# ---------- 参数 ----------
MERCHANTS = ['100014', '100015', '100016', '100017']   # 用这四家的城市代理造
TARGET_CITY = 8          # 每个具体城市备几条熟 D
TARGET_PROV = 12         # 只给省份的任务，该省备几条
DAILY_CAP = 1000          # 每天造多少条封顶
MAX_PROXY_TRY = 3        # 每条 D 最多换几次代理找新出口 IP
INTERVAL = 15            # 轮询间隔（秒）
CLEAN_EVERY = 60         # 清扫间隔（秒）

PLAT = config.DPOOL_PLATFORM
BASE = PLAT['base'].rstrip('/')
TOKEN = str(PLAT.get('token') or '').strip()

REDIS = redis.Redis(host=PLAT['redis_host'], port=int(PLAT['redis_port']),
                    password=PLAT['redis_pwd'], decode_responses=True,
                    socket_timeout=20, health_check_interval=20)
DAILY_KEY = 'mcd:dpool:fill2:{date}'

MYSQL = dict(host='127.0.0.1', user='account', password='iln1OliImzAD12LCrzXo',
             database='account', charset='utf8mb4')

_log_lock = threading.Lock()


def log(msg):
    with _log_lock:
        print('[%s] [dpool-filler] %s' % (time.strftime('%Y-%m-%d %H:%M:%S'), msg), flush=True)


# ---------- 平台接口 ----------
def _api(path, body=None, method='GET'):
    url = BASE + '/api/v1/client' + path
    h = {'X-Client-Token': TOKEN}
    for i in range(2):
        try:
            if method == 'GET':
                r = requests.get(url, headers=h, timeout=25)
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


def snapshot():
    return _api('/dpool/snapshot') or {}


def add_d(d, city, province, birth_proxy, exit_ip='', device_id='', source='farm'):
    return _api('/dpool/add', {
        'd': d, 'device_id': device_id, 'token': '', 'source': source,
        'city': city, 'province': province, 'exit_ip': exit_ip, 'birth_proxy': birth_proxy,
    }, method='POST')


def proxy_exit_ip(px):
    """代理的真实出口 IP（目标站眼里的那个）。先查缓存，没有就经代理探一次；失败返回 ''。"""
    if not px:
        return ''
    ip_port = px.split('@')[-1].split('/')[-1]
    cached = get_proxy_exit(ip_port)
    if cached:
        return cached
    ip = probe_exit_ip(px, timeout=6)
    if ip:
        remember_proxy_exit(ip_port, ip)
    return ip


# ---------- 已用出口 IP（一 D 一 IP，查重用）----------
_used_ips = set()
_used_lock = threading.Lock()


def load_used_ips():
    """刷新 free/assigned 已占用的出口 IP 到本地集合（每轮开始调一次）。"""
    ips = set()
    try:
        conn = pymysql.connect(**MYSQL)
        cur = conn.cursor()
        cur.execute("""SELECT DISTINCT exit_ip FROM device_d_pools
                       WHERE status IN ('free','assigned') AND COALESCE(exit_ip,'') <> ''""")
        for r in cur.fetchall():
            if r[0]:
                ips.add(str(r[0]).strip())
        conn.close()
    except Exception as e:
        log('读已用出口 IP 失败: %s' % e)
    with _used_lock:
        _used_ips.clear()
        _used_ips.update(ips)


def _is_used_ip(ip):
    if not ip:
        return False
    with _used_lock:
        return ip in _used_ips


def _mark_used_ip(ip):
    if not ip:
        return
    with _used_lock:
        _used_ips.add(ip)


def cleanup():
    return _api('/dpool/cleanup', {}, method='POST')


def _daily_used():
    try:
        return int(REDIS.get(DAILY_KEY.format(date=time.strftime('%Y%m%d'))) or 0)
    except Exception:
        return 0


def _daily_inc(n):
    key = DAILY_KEY.format(date=time.strftime('%Y%m%d'))
    try:
        REDIS.incrby(key, n)
        REDIS.expire(key, 2 * 86400)
    except Exception:
        pass


# ---------- 需求 ----------
CITY_PROV = getattr(config, 'DPOOL_CITY_PROVINCE', {})


def _prov_cities():
    """省 -> 候选城市（config 里配过的城市 + 档位城市）"""
    out = {}
    for city, prov in CITY_PROV.items():
        out.setdefault(prov, []).append(city)
    for cfg in getattr(config, 'DPOOL_TIERS', {}).values():
        for city in cfg.get('cities') or []:
            prov = CITY_PROV.get(city)
            if prov and city not in out.setdefault(prov, []):
                out[prov].append(city)
    return out


PROV_CITIES = _prov_cities()


def demand():
    """最近 3 天用过 / 正在跑的任务，按 省+市 聚合：[(province, city, n, running)]"""
    try:
        conn = pymysql.connect(**MYSQL)
        cur = conn.cursor()
        cur.execute("""
            select province, city, count(*) n,
                   sum(case when status='running' then 1 else 0 end) running
              from register_tasks
             where hidden = 0
               and coalesce(province,'') <> ''
               and (updated_at >= now() - interval 3 day or status in ('running','pending'))
             group by province, city
             order by running desc, n desc
        """)
        rows = [(str(r[0] or '').strip(), str(r[1] or '').strip(), int(r[2]), int(r[3] or 0))
                for r in cur.fetchall()]
        conn.close()
        # 同一 省+市 合并（任务需求 + 号池需求）
        agg = {}
        for prov, ct, n, running in rows:
            k = (prov, ct)
            a = agg.setdefault(k, [0, 0])
            a[0] += n
            a[1] = max(a[1], running)
        return [(p, c, v[0], v[1]) for (p, c), v in agg.items() if p]
    except Exception as e:
        log('读任务需求失败: %s' % e)
        return []


# ---------- 造池 ----------
_active_cache = {'at': 0.0, 'mids': []}


def active_merchants():
    """当前有 running 任务的四家商户（交集）。这些商户正在用代理、出口已验证，
    造 D 优先复用其代理；30 秒缓存避免每轮都查库。"""
    now = time.time()
    if now - _active_cache['at'] < 30 and _active_cache['mids']:
        return _active_cache['mids']
    mids = []
    try:
        conn = pymysql.connect(**MYSQL)
        cur = conn.cursor()
        cur.execute("SELECT DISTINCT merchant_id FROM register_tasks WHERE status='running' AND hidden=0")
        running = {str(r[0]) for r in cur.fetchall()}
        conn.close()
        mids = [m for m in MERCHANTS if m in running]
    except Exception as e:
        log('读在跑商户失败: %s' % e)
    _active_cache['at'] = now
    _active_cache['mids'] = mids
    return mids


def proxy_for(city, province):
    """按城市取代理：先试在跑商户（其代理正在使用），取不到再四家轮询兜底；都没有返回 ''。"""
    active = active_merchants()
    order = active + [m for m in MERCHANTS if m not in active]
    tried = []
    for m in order:
        tried.append(m)
        try:
            d = get_short_proxy(city, province=province, merchant_id=m,
                                as_dict=True, force_new=True)
        except Exception:
            d = None
        px = (d or {}).get('http') or (d or {}).get('https') or ''
        if px:
            if active:
                log('  在跑商户 %s 取到代理（优先复用）' % m)
            return px, m
    log('取不到代理 city=%s province=%s（试过 %s）' % (city, province, ','.join(tried)))
    return '', ''


def fill_city(city, province, need, budget):
    """给一个城市逐条造 need 条（一 D 一 IP，不超过 budget），返回入库条数。"""
    need = min(need, budget, DAILY_CAP - _daily_used())
    if need <= 0:
        return 0
    made = 0
    for _ in range(need):
        if _daily_used() >= DAILY_CAP:
            break
        # 逐条换代理，找一个还没被占用的出口 IP；出口已占用就换代理，实在没有本轮停止（缺 IP 不造）
        px, exit_ip = '', ''
        for _try in range(MAX_PROXY_TRY):
            px, m = proxy_for(city, province)
            if not px:
                break
            exit_ip = proxy_exit_ip(px)
            if exit_ip and not _is_used_ip(exit_ip):
                break
            log('  出口 %s 已被占用，换代理（%d/%d）'
                % (exit_ip or '未知', _try + 1, MAX_PROXY_TRY))
            px, exit_ip = '', ''
        if not px or not exit_ip:
            log('缺新出口 IP，本轮停止造 %s/%s' % (province, city))
            break
        try:
            item = fetch_d(px, retries=1)
        except Exception as e:
            log('造 D 失败 %s/%s: %s' % (province, city, str(e)[:70]))
            continue
        if not item or not item.get('d'):
            continue
        if add_d(item['d'], city, province, px, exit_ip, item.get('device_id') or ''):
            _mark_used_ip(exit_ip)
            made += 1
            log('  入库 1 条（%s/%s）出口 IP: %s' % (province, city, exit_ip))
    if made:
        _daily_inc(made)
        log('补池 %s/%s：入库 %d 条，今日累计 %d/%d'
            % (province, city, made, _daily_used(), DAILY_CAP))
    return made


def fill_round():
    snap = snapshot()
    if not snap:
        return 0
    load_used_ips()   # 刷新本轮已占用的出口 IP，保证一 D 一 IP 查重基准最新
    # 用「池内总量（含未满 90 秒）」算缺口，否则每轮都会把刚造还没熟的当成缺货重复造
    by_city = snap.get('free_city') or snap.get('by_city') or {}
    by_prov = snap.get('free_province') or snap.get('by_province') or {}
    rows = demand()
    if not rows:
        return 0

    tasks = []   # (city, province, need, 优先级)
    for prov, city, n, running in rows:
        if city:
            have = int(by_city.get(city) or 0)
            if have < TARGET_CITY:
                tasks.append((city, prov, TARGET_CITY - have, 2 if running else 1))
        else:
            have = int(by_prov.get(prov) or 0)
            if have < TARGET_PROV:
                tasks.append(('', prov, TARGET_PROV - have, 2 if running else 1))
    if not tasks:
        return 0
    tasks.sort(key=lambda x: (-x[3], -x[2]))

    left_today = DAILY_CAP - _daily_used()
    if left_today <= 0:
        return 0
    budget_items = left_today

    made_total = 0
    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = []
        for city, prov, need, _prio in tasks:
            if budget_items <= 0:
                break
            # 省级缺口：从该省候选城市里挑一个造（记的是真实城市，claim 时按省命中）
            tgt_city = city or (PROV_CITIES.get(prov) or [''])[0]
            if not tgt_city:
                continue
            take = min(need, budget_items)
            futs.append(pool.submit(fill_city, tgt_city, prov, take, take))
            budget_items -= take
        for f in futs:
            try:
                made_total += f.result() or 0
            except Exception as e:
                log('造 d 异常: %s' % e)
    return made_total


def main():
    log('启动 v2：每城 %d 条 / 每省 %d 条，12 小时有效、90 秒老化，日上限 %d，间隔 %ds'
        % (TARGET_CITY, TARGET_PROV, DAILY_CAP, INTERVAL))
    log('造池代理：四家真实商户 %s（星宇/站大爷/神龙/神龙）' % ','.join(MERCHANTS))
    last_clean = 0
    while True:
        try:
            if time.time() - last_clean > CLEAN_EVERY:
                r = cleanup()
                if r and any(r.get(k) for k in ('expired', 'recycled', 'purged')):
                    log('清扫：过期 %s / 回收 %s / 删除 %s'
                        % (r.get('expired'), r.get('recycled'), r.get('purged')))
                last_clean = time.time()
            fill_round()
        except Exception as e:
            log('轮次异常: %s' % e)
        time.sleep(INTERVAL)


if __name__ == '__main__':
    main()
