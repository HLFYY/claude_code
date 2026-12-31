#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""d_farm.py — 通过指定代理向 173 指纹农场申请数美设备指纹 d（2026-11-30）

为什么需要这个模块
------------------
设备池（mcd:device:*）里的 d 是 dpool_worker **直连农场**批量签发的：d 是在农场自己的
住宅出口 IP 上生成的，而注册时发码用的是站大爷短效代理。数美按「设备注册 IP ≠ 业务 IP」
做关联判定 → 直接 706070「设备环境异常」。

注册任务勾了「D 值过代理」后，改成：**用本次发码要用的那个短效代理去农场生成 d**
（农场把 proxy 当作自己的出网通道），于是「造 d 的出口」和「发码的出口」天然是同一个 IP。

农场接口
--------
  GET http://103.107.191.173:2025/ishumei?proxy=218.93.131.207:18241
  → {"code":.., "detail":{"deviceId":"..."}, "ip":"218.93.131.207", "requestId":"..."}

d 的拼法与 dpool_worker / local_device_gen 一致：数美原生 deviceId 不带 B 前缀
（首字符随机、长度 88），我们的 d = "B" + deviceId。

与设备池的区别
--------------
1. 不 claim、不写回池子（用户 2026-11-30 定：一次一用，别污染批量池）；
2. 农场只给 d 不给 token，token 由调用方 generate_token() 现生成；
3. 失败重试 retries 次（用户定 3 次），全失败抛 RuntimeError → 该号注册失败。
"""
import os
import time

import requests

# 173 指纹农场（2026-12-14 换新接口：/gen，端口 8088，proxy 要带 http://）
# 老接口 http://103.107.191.173:2025/ishumei?proxy=ip:port 已停用。
FARM_URL = os.getenv('MCD_DFARM_URL', 'http://103.107.191.173:8088/gen')
# 单次请求超时：农场上游要现开代理隧道，比直连慢，给足 20s
FARM_TIMEOUT = float(os.getenv('MCD_DFARM_TIMEOUT', '20'))
# 两次重试之间的间隔（给对家喘息，也避免瞬时限频）
FARM_RETRY_INTERVAL = float(os.getenv('MCD_DFARM_RETRY_INTERVAL', '1.5'))


def _log(msg):
    print('[d_farm] %s' % msg, flush=True)


def fetch_d_via_proxy(proxy_ip_port, retries=3, timeout=None, interval=None):
    """用指定代理向农场申请一个 d。

    Args:
        proxy_ip_port: "ip:port"（农场参数格式，不带 scheme）。
        retries: 最多尝试次数（用户定 3）。
        timeout: 单次超时，默认 FARM_TIMEOUT。
        interval: 重试间隔，默认 FARM_RETRY_INTERVAL。

    Returns:
        {'d': 'B...', 'device_id': '...', 'ip': '...', 'request_id': '...'}

    ⚠️ 返回里的 'ip' 是农场**自己的出网 IP**，不是我们这条代理的出口（2026-11-30 实测：
       同一条代理真实出口 117.14.141.69，农场报的却是 100.4.20.225 / 205.112.158.171，
       每次还不一样）。只留作排查线索，别拿它当「造 d 用的 IP」来比对。

    Raises:
        ValueError: 代理参数为空（调用方应先取到代理再调）。
        RuntimeError: 重试 retries 次仍失败（网络断/农场异常/没给 deviceId）。
    """
    import time

    target = str(proxy_ip_port or '').strip()
    if not target:
        raise ValueError('fetch_d_via_proxy: proxy 为空')
    timeout = FARM_TIMEOUT if timeout is None else timeout
    interval = FARM_RETRY_INTERVAL if interval is None else interval
    tries = max(1, int(retries or 1))

    last_err = ''
    sep = '&' if '?' in FARM_URL else '?'
    # 手工拼 query（不走 requests params：会把 :// 编码，农场按原文切分）
    url = '%s%scount=1&proxy=%s' % (FARM_URL, sep, _norm_proxy(target))
    for i in range(1, tries + 1):
        try:
            r = requests.get(url, timeout=timeout)
            r.raise_for_status()
            j = r.json() or {}
            out = _parse_gen(j)
            if out:
                out['ip'] = str(j.get('ip') or '')
                return out
            last_err = '农场未返回 d: %s' % str(j)[:160]
            _log('第 %d/%d 次失败：%s' % (i, tries, last_err))
        except Exception as e:
            last_err = '%s: %s' % (type(e).__name__, str(e)[:120])
            _log('第 %d/%d 次失败（proxy=%s）：%s' % (i, tries, target, last_err))
        if i < tries:
            time.sleep(interval)
    raise RuntimeError('农场申请 D 失败（已试 %d 次，proxy=%s）：%s' % (tries, target, last_err))


def _norm_proxy(p):
    """代理统一成带 scheme 的 http://ip:port（新农场要求带 http://）。"""
    p = str(p or '').strip()
    if not p:
        return ''
    if '://' not in p:
        p = 'http://' + p
    return p


def _parse_gen(j):
    """解析 2026-12 新农场返回：
    {"ok":true,"items":[{"ok":true,"code":1100,"d":"B...","deviceId":"...","a24":"..."}],...}
    """
    items = (j or {}).get('items') or []
    if not items:
        return None
    it = items[0] or {}
    if it.get('ok') is False or (it.get('code') not in (None, 1100)):
        return None
    d = str(it.get('d') or '').strip()
    did = str(it.get('deviceId') or '').strip()
    if not d and did:
        d = did if (did.startswith('B') and len(did) >= 89) else 'B' + did
    if not d:
        return None
    return {
        'd': d,
        'device_id': did or d[1:],
        'code': it.get('code'),
        'request_id': str(it.get('requestId') or ''),
    }


def fetch_d(proxy_url, retries=1, timeout=None):
    """按新农场接口现造一个 d：GET /gen?count=1&proxy=http://ip:port。

    2026-12-14 实测：新造的 d 不需要放 60 秒老化，造完立刻发码即可
    （同一号同一条 d，南京出口 0 秒连过两次；失败的都是出口/号本身的问题）。

    Returns: {'d', 'device_id', 'code', 'request_id'}
    Raises: ValueError(代理为空) / RuntimeError(重试后仍失败)
    """
    target = _norm_proxy(proxy_url)
    # 2026-12-14：允许「不带代理」造 d（老板要验证 707053 是不是 d 出生地造成的）：
    # proxy 为空就不拼 proxy 参数，农场用自己出口造。
    timeout = FARM_TIMEOUT if timeout is None else timeout
    sep = '&' if '?' in FARM_URL else '?'
    url = ('%s%scount=1&proxy=%s' % (FARM_URL, sep, target)) if target else ('%s%scount=1' % (FARM_URL, sep))
    last_err = ''
    for i in range(1, max(1, int(retries or 1)) + 1):
        try:
            r = requests.get(url, timeout=timeout)
            r.raise_for_status()
            out = _parse_gen(r.json() or {})
            if out:
                out['proxy'] = target   # 空表示「不带代理造」
                return out
            last_err = '农场没有返回可用 d: %s' % r.text[:160]
        except Exception as e:
            last_err = '%s: %s' % (type(e).__name__, str(e)[:120])
        if i < max(1, int(retries or 1)):
            time.sleep(FARM_RETRY_INTERVAL)
    raise RuntimeError('农场造 D 失败（proxy=%s）：%s' % (target, last_err))


def fetch_d_for_login(lm, attempts=3, timeout=15):
    """给一个 LoginManager 现场造 d：取短效代理 → 农场带 proxy 生成 → 返回 (dev, proxy_url)。

    每一步都是「取新代理 → 农场生成 d」：农场失败通常意味着那条代理死了，用同一个代理
    原地重试没有意义，所以每次失败都换一条新代理（force_new=True）。

    Args:
        lm: LoginManager 实例（只用它取代理，不改它的状态）。
        attempts: 最多几轮「取代理+农场」。
        timeout: 单轮农场请求超时。3 轮 × (探活≤12s + 15s) 最坏 81s，
                 压在 mcd_server 的 gunicorn --timeout 100 之内。

    Returns:
        (dev_dict, proxy_url)，proxy_url 形如 http://ip:port（要钉给发码 worker）。

    Raises:
        RuntimeError: attempts 轮都失败。
    """
    from login_manager import proxy_url_to_ip_port

    last = ''
    tries = max(1, int(attempts or 1))
    for i in range(1, tries + 1):
        try:
            pxy = lm.get_login_proxy(is_send_code=True, force_new=(i > 1))
        except Exception as e:
            last = '取代理失败: %s' % e
            _log('第 %d/%d 轮 %s' % (i, tries, last))
            continue
        url = (pxy or {}).get('http') or (pxy or {}).get('https') or ''
        hp = proxy_url_to_ip_port(url)
        if not hp:
            last = '取不到可用代理（站大爷白名单/余额？）'
            _log('第 %d/%d 轮 %s' % (i, tries, last))
            continue
        try:
            # retries=1：外层已按轮次换代理重试，这里不再同一代理重试
            dev = fetch_d(url, retries=1, timeout=timeout)
        except Exception as e:
            last = str(e)
            continue
        return dev, _norm_proxy(url)
    raise RuntimeError(last or 'D 值过代理失败')



def fetch_d_many(proxy_url, count=5, retries=2, timeout=None):
    """一次向农场要 count 条 d（2026-12-15 补池用）。

    农场支持 count 参数，返回 items[]。老板要求单次别超过 5 条、避免被限流，
    所以调用方传 5，这里不做内部拆分。

    Returns: [{'d','device_id','code','request_id'}, ...]（可能少于 count，全都失败返回 []）
    """
    import time

    target = _norm_proxy(proxy_url)
    timeout = FARM_TIMEOUT if timeout is None else timeout
    sep = '&' if '?' in FARM_URL else '?'
    url = ('%s%scount=%d&proxy=%s' % (FARM_URL, sep, int(count), target)) if target \
        else ('%s%scount=%d' % (FARM_URL, sep, int(count)))
    last_err = ''
    for i in range(1, max(1, int(retries or 1)) + 1):
        try:
            r = requests.get(url, timeout=timeout)
            r.raise_for_status()
            j = r.json() or {}
            out = _parse_gen_multi(j)
            if out:
                return out
            last_err = '农场没有返回可用 d: %s' % str(j)[:160]
        except Exception as e:
            last_err = '%s: %s' % (type(e).__name__, str(e)[:120])
        if i < max(1, int(retries or 1)):
            time.sleep(FARM_RETRY_INTERVAL)
    _log('批量造 d 失败（proxy=%s, count=%s）：%s' % (target, count, last_err))
    return []


def _parse_gen_multi(j):
    """解析 items[]，逐条过滤掉失败的（ok=false / code!=1100 / 没有 d）。"""
    items = (j or {}).get('items') or []
    out = []
    for it in items:
        it = it or {}
        if it.get('ok') is False or (it.get('code') not in (None, 1100)):
            continue
        d = str(it.get('d') or '').strip()
        did = str(it.get('deviceId') or '').strip()
        if not d and did:
            d = did if (did.startswith('B') and len(did) >= 89) else 'B' + did
        if not d:
            continue
        out.append({'d': d, 'device_id': did or d[1:], 'code': it.get('code'),
                    'request_id': str(it.get('requestId') or '')})
    return out
# ---------------------------------------------------------------------------
# 2026-12-28：领券 vdata / D 前置链（V44.3 文档）
#   ishumei:6677 -> deviceId + ep + data（一次拿齐 D 和 vdata）
#   d:5185       -> detail.deviceId（只给 D）
#   gen:8088     -> d/deviceId（d_farm.fetch_d，旧主链）
# 三者都必须带本次业务出口代理；换出口必须重取。
# ---------------------------------------------------------------------------
ISHUMEI_URL = os.getenv("MCD_ISHUMEI_URL", "http://103.107.191.173:6677/ishumei")
D5185_URL = os.getenv("MCD_D5185_URL", "http://43.143.80.174:5185/d")


def _bare_proxy(p):
    p = str(p or "").strip()
    if p.startswith("http://"):
        p = p[7:]
    elif p.startswith("https://"):
        p = p[8:]
    return p.strip().strip("/")


def _get_chain_json(base_url, proxy_ip_port, timeout=25, retries=1):
    target = _bare_proxy(proxy_ip_port)
    if not target:
        raise ValueError("proxy 为空")
    sep = "&" if "?" in base_url else "?"
    url = f"{base_url}{sep}proxy={target}"
    last = ""
    for i in range(max(1, int(retries or 1))):
        try:
            r = requests.get(url, timeout=timeout)
            r.raise_for_status()
            return r.json() or {}
        except Exception as e:
            last = f"{type(e).__name__}: {str(e)[:120]}"
            if i + 1 < max(1, int(retries or 1)):
                time.sleep(0.8)
    raise RuntimeError(f"请求失败 {base_url}: {last}")


def fetch_ishumei_via_proxy(proxy_ip_port, timeout=28, retries=1):
    """ishumei:6677 通过指定代理取 deviceId + ep + data（D 与 web vdata 同源）。
    返回 {'d','device_id','ep','data','source':'ishumei'}。
    """
    j = _get_chain_json(ISHUMEI_URL, proxy_ip_port, timeout=timeout, retries=retries)
    did = str(j.get("deviceId") or "").strip()
    ep = str(j.get("ep") or "").strip()
    data = str(j.get("data") or "").strip()
    if not did or not ep or not data:
        raise RuntimeError(f"ishumei 返回缺少字段: keys={list(j.keys())}")
    d = did if (did.startswith("B") and len(did) >= 89) else "B" + did
    return {"d": d, "device_id": did, "ep": ep, "data": data, "source": "ishumei"}


def fetch_d_5185_via_proxy(proxy_ip_port, timeout=22, retries=1):
    """d:5185 通过指定代理取 D：返回 detail.deviceId。"""
    j = _get_chain_json(D5185_URL, proxy_ip_port, timeout=timeout, retries=retries)
    detail = j.get("detail") if isinstance(j, dict) else None
    did = ""
    if isinstance(detail, dict):
        did = str(detail.get("deviceId") or "").strip()
    if not did:
        raise RuntimeError(f"d:5185 未返回 deviceId: {str(j)[:160]}")
    d = did if (did.startswith("B") and len(did) >= 89) else "B" + did

    return {"d": d, "device_id": did, "source": "d5185"}

def fetch_d_any(proxy_url, retries=1, timeout=None):
    """注册/发码造 D 兜底链：gen:8088（旧主链）→ ishumei:6677 → d:5185。

    只要 d；ishumei 返回的 ep/data 这里不用。必须带完整代理（含账密），
    否则 d:5185/ishumei 会拿不到可用出口而 5xx。
    """
    proxy_url = str(proxy_url or "").strip()
    errs = []
    try:
        out = fetch_d(proxy_url, retries=retries, timeout=timeout or FARM_TIMEOUT)
        out["source"] = "gen"
        return out
    except Exception as e:
        errs.append("gen8088:%s" % str(e)[:180])
    if not proxy_url:
        raise RuntimeError("造 D 失败：" + " | ".join(errs))
    px = _bare_proxy(proxy_url)
    try:
        out = fetch_ishumei_via_proxy(px, timeout=min(timeout or 10, 10), retries=1)
        out["source"] = "ishumei"
        return out
    except Exception as e:
        errs.append("ishumei6677:%s" % str(e)[:180])
    try:
        out = fetch_d_5185_via_proxy(px, timeout=min(timeout or 15, 15), retries=1)
        out["source"] = "d5185"
        return out
    except Exception as e:
        errs.append("d5185:%s" % str(e)[:180])
    raise RuntimeError("造 D 全部通道失败：" + " | ".join(errs))
