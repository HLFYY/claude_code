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

import requests

# 173 指纹农场（与 dpool_worker 同一台；可用环境变量覆盖，便于换机器）
FARM_URL = os.getenv('MCD_DFARM_URL', 'http://103.107.191.173:2025/ishumei')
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
    # 手工拼 query：requests 的 params 会把冒号编码成 %3A（proxy=218.93.131.207%3A18241），
    # 农场那边是照用户给定的原文做字符串切分的，宁可给原样 ip:port（冒号在 query 里合法）。
    sep = '&' if '?' in FARM_URL else '?'
    url = '%s%sproxy=%s' % (FARM_URL, sep, target)
    for i in range(1, tries + 1):
        try:
            r = requests.get(url, timeout=timeout)
            r.raise_for_status()
            j = r.json() or {}
            did = str(((j.get('detail') or {}).get('deviceId')) or '').strip()
            if not did:
                last_err = '农场未返回 deviceId: %s' % str(j)[:160]
                _log('第 %d/%d 次失败：%s' % (i, tries, last_err))
            else:
                d = did if (did.startswith('B') and len(did) >= 89) else 'B' + did
                return {
                    'd': d,
                    'device_id': did,
                    'ip': str(j.get('ip') or ''),
                    'request_id': str(j.get('requestId') or ''),
                }
        except Exception as e:
            last_err = '%s: %s' % (type(e).__name__, str(e)[:120])
            _log('第 %d/%d 次失败（proxy=%s）：%s' % (i, tries, target, last_err))
        if i < tries:
            time.sleep(interval)
    raise RuntimeError('农场申请 D 失败（已试 %d 次，proxy=%s）：%s' % (tries, target, last_err))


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
            dev = fetch_d_via_proxy(hp, retries=1, timeout=timeout)
        except Exception as e:
            last = str(e)
            continue
        if not url.startswith('http'):
            url = 'http://' + url
        return dev, url
    raise RuntimeError(last or 'D 值过代理失败')

