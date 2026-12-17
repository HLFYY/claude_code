"""构建业务 HTTP 请求头，以及通过数美注册接口将 D 值换成 B 值。"""

import base64
import binascii
import contextvars
import hashlib
import hmac
import json
import random
import re
import time
import uuid
from email.utils import formatdate
from urllib.parse import quote, urlsplit

import requests
from Crypto.Cipher import AES
from Crypto.Util.Padding import pad

# 固定配置
AUTH_VERSION = 'hmac-auth-v1'
ALGORITHM = 'hmac-sha256'
# 真机抓包 2026-11-23：80 条 api2 业务请求 routingid 全部为 '17'
ROUTING_ID = '17'
SIGNED_HEADERS = ['ct', 'language', 'p', 'sid', 'sv', 'token', 'v', 'x-mcd-gw-v']

# HTTP 请求头使用的客户端配置
API_BASE = 'https://api2.mcd.cn'
version = '7.0.45.1'
platform = '102'
client_type = '102'
user_gent = f'mcdonald_Android/{version} (Android)'
# APP版本号-7.0.45.1， 不同版本的V4SK和V4AK不一样
V4SK = 'ipxpa0xYshlRby1U1QU2oYsmQEtw3vpoHlJczAnz'
V4AK = 'YmV1nJ6bCs5nmbxKTe9z'
API2_BASE = 'https://api2.mcd.cn'

AES_KEY = 'w8ZJ4wrUl7dDB1A7'

REGISTER_URL = 'https://fp-it.fengkongcloud.com/deviceprofile/v4'
REGISTER_HEADERS = {
    'Content-Type': 'application/octet-stream',
    'User-Agent': 'Dalvik/2.1.0 (Linux; U; Android 10; Pixel Build/QP1A.190711.020)',
    'Host': 'fp-it.fengkongcloud.com',
    'Accept-Encoding': 'gzip',
    'Connection': 'close',
}


def get_b_from_d(d, proxies=None, timeout=20):
    """提交已有 D 值或其注册报文，返回带 B 前缀的设备指纹字符串。

    Args:
        d: D + Base64(JSON) 字符串，或解码后的注册 JSON 字符串 / dict。
            dict 是 make_box 返回的注册报文，不是原始设备字段 shortbox。
        proxies: requests 代理字典；注册与后续业务请求可共用同一代理。
        timeout: 注册请求超时（秒），默认 20。

    Raises:
        ValueError: 输入格式无效，或注册响应不是有效 JSON 对象。
        RuntimeError: 数美拒绝注册，或未返回有效 deviceId。
        requests.RequestException: 网络、代理、超时或 HTTP 状态错误。
    """
    if isinstance(d, str):
        payload = d.strip()
        if payload.startswith('D'):
            encoded = payload[1:]
            try:
                payload = base64.b64decode(
                    encoded + '=' * (-len(encoded) % 4), validate=True
                ).decode('utf-8')
            except (ValueError, binascii.Error, UnicodeDecodeError) as exc:
                raise ValueError('D 值必须是 D + Base64(注册 JSON)') from exc
        try:
            box = json.loads(payload)
        except ValueError as exc:
            raise ValueError('D 值的注册报文不是有效 JSON') from exc
    elif isinstance(d, dict):
        box = d
        payload = None
    else:
        raise ValueError('d 必须是 D 值字符串、注册 JSON 字符串或 dict')

    if not isinstance(box, dict) or not box:
        raise ValueError('D 值的注册报文必须是非空 JSON 对象')
    if payload is None:
        payload = json.dumps(
            box, ensure_ascii=False, separators=(',', ':'), allow_nan=False
        ).replace('/', '\\/')

    response = requests.post(
        REGISTER_URL, data=payload.encode('utf-8'),
        headers=REGISTER_HEADERS.copy(), proxies=proxies, timeout=timeout,
    )
    response.raise_for_status()
    try:
        result = response.json()
    except ValueError as exc:
        raise ValueError('数美注册响应不是有效 JSON') from exc
    if not isinstance(result, dict):
        raise ValueError('数美注册响应必须是 JSON 对象')
    print(result)
    detail = result.get('detail')
    device_id = detail.get('deviceId') if isinstance(detail, dict) else None
    if result.get('code') != 1100 or not isinstance(device_id, str) or not device_id.strip():
        raise RuntimeError(
            f"数美注册失败 code={result.get('code')} msg={result.get('msg')}"
        )
    return 'B' + device_id


BIZ_MAP = {
    '/bff/passport/verifyCode/sms/send': ('500', '1011'),
}
_BIZ_DEFAULT = ('102', '1006')


def _norm_path(path):
    """把 path 里的数字 id / 商品 code 规整成占位,用于 BIZ_MAP 查表。"""
    p = (path or '').split('?')[0]
    p = re.sub(r'/getNearest/[^/]+', '/getNearest/{id}', p)
    p = re.sub(r'/detail/[^/]+', '/detail/{code}', p)
    p = re.sub(r'/stores/\d+$', '/stores/{id}', p)
    return p


def biz_for(path):
    """按 path 返回真机 (biz_scenario, biz_from);未命中用默认。"""
    return BIZ_MAP.get(_norm_path(path), _BIZ_DEFAULT)

# 当前请求的数美设备指纹 d（按请求隔离，LoginManager 加载凭证后设置；build_headers 兜底使用）
_active_d = contextvars.ContextVar('active_d', default='')
# 当前请求使用的 tid（Token 激活返回；7天有效，由 LoginManager.ensure_tid 设置）
_active_tid = contextvars.ContextVar('active_tid', default='')
# 当前请求的 meddyId（账号级，真机 80/80 请求都带同一个值；从凭证加载后设置）
_active_meddy = contextvars.ContextVar('active_meddy', default='')


def set_active_meddy(meddy_id):
    """设置当前请求的 meddyId；空则清除。服务端通用路由加载凭证后调用。"""
    _active_meddy.set(str(meddy_id or ''))


def set_active_d(d):
    """设置当前请求使用的 d（数美设备指纹）；空则清除。供 LoginManager/server 在取到账号凭证后调用。"""
    _active_d.set(d or '')


def set_active_tid(tid):
    """设置当前请求使用的 tid（Token 激活标识）；空则清除。"""
    _active_tid.set(tid or '')


def generate_authorization(method, path, query_string, headers, date, sign_key):
    """
    生成 Authorization 签名头

    关键发现（通过 Frida Native Hook 获取）：
    1. 签名消息格式：method\npath\nquery_string\nv4ak\ndate\ncanonical_headers\n\n
    2. 查询参数必须按字母顺序排序
    3. 规范化请求头格式：key:value（用 \n 连接，不是分号）
    4. 签名消息末尾有一个空行

    Args:
        method: HTTP 方法 (GET/POST/PUT)
        path: API 路径 (如 /bff/common/proxy/tid)
        query_string: 查询参数字符串（已排序）
        headers: 包含所有签名参数的字典
        date: GMT 格式时间字符串
        sign_key: HMAC 签名密钥

    Returns:
        完整的 authorization 字符串
    """
    if not sign_key:
        raise ValueError("V4SK 未设置！需要从 SO 库中提取")

    # 构建规范化请求头（key:value 格式，用 \n 连接）
    canonical_headers_list = []
    for k in SIGNED_HEADERS:
        value = headers.get(k, '')
        canonical_headers_list.append(f"{k}:{value}")
    canonical_headers = '\n'.join(canonical_headers_list)

    # 构建签名消息（注意：末尾有空行）
    message = '\n'.join([
        method.upper(),
        path,
        query_string if query_string else '',
        V4AK,
        date,
        canonical_headers,
        ''  # 重要：最后有一个空行
    ])

    # 计算 HMAC-SHA256 签名
    signature = base64.b64encode(
        hmac.new(
            sign_key.encode('utf-8'),
            message.encode('utf-8'),
            hashlib.sha256
        ).digest()
    ).decode('ascii')

    # 组装完整的 authorization
    signed_headers_str = ';'.join(SIGNED_HEADERS)
    return f"{AUTH_VERSION}#{V4AK}#{signature}#{ALGORITHM}#{date}#{signed_headers_str}"


def generate_x_hmac_digest(body, sign_key):
    """
    生成 X-Hmac-Digest 签名头

    Args:
        body: JSON 请求体字符串
        sign_key: HMAC 签名密钥

    Returns:
        Base64 编码的签名
    """
    if not sign_key:
        raise ValueError("V4SK 未设置！需要从 SO 库中提取")

    signature = hmac.new(
        sign_key.encode('utf-8'),
        body.encode('utf-8'),
        hashlib.sha256
    ).digest()

    return base64.b64encode(signature).decode('ascii')


def build_headers(token, sid='', body=None, method='GET', path='/', query_params=None,
                  tid='', st=None, nonce=None, d='', biz_scenario=None, biz_from=None):
    """
    构建完整的请求头

    Args:
        token: 设备 Token
        sid: 会话 SID (登录后获得)
        body: JSON 请求体 (用于 x-hmac-digest 签名)
        method: HTTP 方法 (GET/POST/PUT)
        path: API 路径
        query_params: 查询参数字典 (用于签名，会自动排序)
        tid: Token 激活返回的 tid（真机登录场景会带，非签名头）
        st: 秒级时间戳（默认当前时间，非签名头）
        nonce: 防重放随机数（默认自动生成，非签名头）
        d: 数美设备指纹 deviceId（真机 'B'+deviceId，非签名头，空则不带）
        biz_scenario / biz_from: 业务场景码；登录/发码场景传 500 / 1011，默认业务 102 / 1006
    注：tid/st/nonce/d/biz_* 均不在 authorization 签名范围内，增减不影响 HMAC。

    Returns:
        完整的请求头字典
    """
    # 生成 GMT 时间
    date = formatdate(timeval=None, localtime=False, usegmt=True)

    # 基础请求头
    headers = {
        'ct': client_type,
        'language': 'cn',
        'p': platform,
        'sid': sid,
        'sv': 'v4',
        'token': token,
        'v': version,
        'x-mcd-gw-v': '1',
    }

    # 构建查询字符串（按字母顺序排序）
    query_string = ''
    if query_params:
        sorted_params = sorted(query_params.items())
        query_string = '&'.join([f"{k}={quote(str(v), 'utf-8')}" for k, v in sorted_params])

    # 生成 authorization
    authorization = generate_authorization(method, path, query_string, headers, date, V4SK)

    # 生成 x-hmac-digest
    body_str = body if body else ''
    x_hmac_digest = generate_x_hmac_digest(body_str, V4SK)

    # 未显式传 d 时，用当前请求设置的 d（LoginManager 从账号凭证加载后设置）
    d = d or _active_d.get()
    # 未显式传 tid 时，用当前请求设置的 tid（Token 激活返回，真机登录场景带）
    tid = tid or _active_tid.get()

    # biz_scenario / biz_from：未显式传则按 path 对齐真机（见 BIZ_MAP）
    if biz_scenario is None or biz_from is None:
        _bs, _bf = biz_for(path)
        biz_scenario = biz_scenario if biz_scenario is not None else _bs
        biz_from = biz_from if biz_from is not None else _bf

    # st / nonce（非签名头，默认自动生成，模拟真机）
    st_val = str(st if st is not None else int(time.time()))
    nonce_val = str(nonce) if nonce is not None else f"{int(time.time() * 1000)}{random.randint(100000, 999999)}"

    # 返回完整请求头
    result = {
        'Host': urlsplit(API_BASE).netloc,
        'user-agent': user_gent,
        'ct': headers['ct'],
        'language': headers['language'],
        'p': headers['p'],
        'sid': headers['sid'],
        'sv': headers['sv'],
        'token': headers['token'],
        'v': headers['v'],
        'x-mcd-gw-v': headers['x-mcd-gw-v'],
        'mcdtoken': token,
        'authorization': authorization,
        'x-hmac-digest': x_hmac_digest,
        'biz_scenario': biz_scenario,
        'biz_from': biz_from,
        'st': st_val,
        'nonce': nonce_val,
        # 真机抓包 2026-11-23：routingid 恒为 '17'（80/80），meddyid 为账号级固定值（80/80）。
        # 两者都不参与 HMAC 签名，可直接带上；meddyid 由服务端通用路由从凭证注入。
        'routingid': ROUTING_ID,
        'meddyid': _active_meddy.get(),
        'Content-Type': 'application/json; charset=UTF-8' if body_str else 'application/json',
    }
    # tid / d 仅在有值时带上（真机登录场景）
    if tid:
        result['tid'] = tid
    if d:
        result['d'] = d
    # 真机每请求都会生成新的交互 UUID 与链路追踪 ID（98/87 个不同值），
    # 二者都不参与 HMAC 签名，随机生成无风险，可显著减少「固定头」指纹。
    result['br_interactive_uuid'] = str(uuid.uuid4())
    result['x-b3-traceid'] = uuid.uuid4().hex.upper()
    result['x-b3-spanid'] = uuid.uuid4().hex[:16].upper()

    return result

def aes_encrypt(plaintext, key):
    """
    AES/ECB/PKCS5Padding 加密 (模拟 SecurityUtils.aesEncrypt())

    Args:
        plaintext: 明文字符串 (手机号或验证码)
        key: AES 密钥

    Returns:
        32字符十六进制字符串
    """
    if not key:
        raise ValueError("AES_KEY 未设置！需要从 SO 库中提取")

    # 创建 AES cipher (ECB 模式)
    cipher = AES.new(key.encode('utf-8'), AES.MODE_ECB)

    # PKCS5 填充
    padded = pad(plaintext.encode('utf-8'), AES.block_size)

    # 加密
    encrypted = cipher.encrypt(padded)

    # 转换为十六进制字符串 (小写)
    return encrypted.hex()

def send_verification_code(phone, token, d, proxies=None):
    """
    步骤 2: 发送验证码

    Args:
        phone: 手机号 (明文)
        token: 设备 Token
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, message)
    """
    # 加密手机号
    encrypted_phone = aes_encrypt(phone, AES_KEY)

    # 构建请求体
    body_data = {
        "regionCode": "86",
        "tel": encrypted_phone,
        "type": 1
    }
    body_str = json.dumps(body_data, separators=(',', ':'))

    # 构建请求头（POST 请求到 API2；biz 由 BIZ_MAP 按 path 自动对齐真机 = 500/1011）
    path = '/bff/passport/verifyCode/sms/send'
    headers = build_headers(token, sid='', body=body_str, method='POST', path=path, d=d)
    headers['Host'] = 'api2.mcd.cn'

    # 发送请求
    url = f'{API2_BASE}{path}'
    print(url)
    print(headers)
    print(body_data)
    response = requests.post(url, headers=headers, data=body_str, proxies=proxies, timeout=15)
    print(response.status_code)
    print(response.text)


if __name__ == '__main__':
    # 有效D-可以注册成功，但是发送验证码失败
    D = 'DeyJvcmdhbml6YXRpb24iOiJxdmRUcjdBOWsxRElVMDRoYTRlUCIsIm9zIjoiYW5kcm9pZCIsImFwcElkIjoiZGVmYXVsdCIsImVuY29kZSI6MiwiY29tcHJlc3MiOjMsImRhdGEiOiJ3N2s3ZXp3bE5lVmxuR1M2a1k3cTJsNGVNUHVnemJFQ0dQQUwzZWxZL2JqZnVsZHo2RmM1UzVvc1dqZ0VjZFppdGFPMGJBbDJaYlhXVk5mZmNrUlloNkl5Z3ErblB3YXQ3ZkJSVlZFV0dRZmxLZlR6Y3VNT0x6ejlUZ3NKUHdVdklNajRIamdPdm9WcWVjNk01dEtxaURtcUZ5U295UUR5OFMxZjhaSUJHYW1hSnZqUmU4SHR3MUk2UG14TXNKSStIdlVBUTNDbnpSeExjQ3loNE03Z0NVMitGbGNRVU5KOVZXMWlUM253MzZLNE5lYmswM2dHcFdOUHZKb1RDQ1FZK2g3YWtta1VNbTlSd2NYWFEyQnNYSnFHaUczQ0ZwbDk0eXdhVXl1c2ozTkhVeXJxSVZ0aDVuQW9wU0Y4QzlaamEyU0c1aEdRMUxqKzBGbnRFcEdWMzRLRnRsYVFQd21pdlpHSk1LeGRObm0yTUFKY2ZrOVhKdFFGa243eXlRWXRvSnh0VTNOVUhwRTAwa25yRTNaWTkrZFN0YkpQQlRJS3V2OHQ3ZU9RNndPK1JWOFUvdlluZHlUM1VES0svRTRCOGlJVjVtL256eFUzcnFBam1ZUjB0cFFiRlV2cFJ1UGwyK2ZZNWJhQ2d6RjJIQmgvWGxFU0d5YnEwakVvNVFENTd6T2NHOFZ4aXp2djBFYjhpWnk2aTFCckh2Q3kyenpxa296Z2ZTYkc4MFJFR2pzbnZsZk93bk9Pdi9wc1p5emQ2NVp1SEpQM3NVOXQwVTJ5VHVNL0lyenBvUVdFN0E2RkhIWG5MRktuRkR6aVBNeG11RXIzOC91N3RIRXhxZlg2ZUh5UkdtVk13ckdpOFU3VmVTQ0VMNVlUL01PN3ViUG1BSzdzUk1SQkl5S0tqR05mVytXMVFHMjRsQXlGQW5RZEJkYTYrQmRtVzNEVW45UHRCL3AwV2FTM0VJVG1OaDlMUnlEeXh3SGxhQ0dwZG9QaU5tU0tJRFRMbUJKY1Y3bVkycllpUEVNMWF5dnFBN0gzRzljTzVWVlJJdlBmOTFwU3FjUWFhdlBRVGQ0cXlBZEwwaFJOUU5pNWxmYUx1Q3hoUnQyYzFBK0Ntd0RtVm5rdHlFbDZXczJ2U2h6aWtxL08rb0dnVjdVb3ZTV2FzQ2kvelduMnN2QnJiM1F6UUtZeFhPVzcxWXlqR2YwdW96NHNyUHNWM29mWXRibG1FQlhWUCtGblVNWG1xdkZERi9KeE9UYTF5TVJYTE5WcUpLdkZ0OTArcWpiT2ZXU0lueGZnczhsWmVpYk5JNmVoZC9MNnFJeWVHLytJVGlaSFI2cjh6NS9ubFlWQ0p1ZzZYYXcydWl1NmJPZU1odFFOakRWRnRRa1JmeExFM2cxQjVBQ3M3MHFSMTlNc2tjaTNZUWpOQVJJOUVZVVFXTFRlZGxONWRwVmRNZmxvaHI0azdDSVp3bmordkVaTjB0TEhuOTByYXpBK1ErbDE0dTVIcDZQZWZZSFVsVUR3T09wQlp3TUxIQVNyN0xYR3lYU2JEOEZGVlh0T3U2SGJNSTZ5ejY2NjI4eTQ1enNvVndReCtSc041MEhqS0NWZUVVdU1YbktzbE5nbEFWZGNxRHQ3VlRGRE0xcVVFL1ByeHlKaERPYWJsd2FMb3ZxODZ4UVVmS3QrZmw2cndPZXNyb3ZVazcwM0tOYlNIQTA4OVhubVRmbUZtVUQ5N3ZxMUZlNDlFdkhITWEzakVrWHRJR1h0S09xRVRuWXExMXVUdTkzYnRkdmMiLCJ0biI6IiIsImVwIjoiUlA3Y2dIRGtZTGtEVlJQZ2dDaFNocDRDUWpzRXpGR0hMWDQ5enRFR3dVWDRHYllxS2N2N2JDNStGNy81YVdTWlVzMVgwUzBEYmpNTmkyWFRqcjRsL2JtaGNmVmVzWU9YWEJlQjRnMm1aUG9zQjN3UmZseTMyUSt0SzZLNkZRTjg4cjhmUjhhMEg5T1I2TnlIdzRjRHYybFByL2o0eXBwaGNVaUxuSytQT1p2YkhTMmxPV01yWjNpL0RvU2FCZlh2aVZKWDNBVjV5MGFjUnl4WXR2bllrKzkwOXJZWVZ0RmwvQ0ZVTDZURkxNNWVWWEZ2c3RtK0ZQMjl5ZHBRc2dFVWVxZzlnYnJ3WE1MTlNYczRDMk54Mjk2SXh2QTJIQ1FrbllQbE9hK0pFY1Z6SUVzaFQ1NXlacHpla0FTK1RpRytHeTBDVVBTT3h2c3FCdnlyb2hHSjVBPT0ifQ=='
    # shumei_d.py生成的D，第一步注册失败
    D = 'DeyJvcmdhbml6YXRpb24iOiJxdmRUcjdBOWsxRElVMDRoYTRlUCIsIm9zIjoiYW5kcm9pZCIsImFwcElkIjoiZGVmYXVsdCIsImVuY29kZSI6MiwiY29tcHJlc3MiOjMsImRhdGEiOiJrMFBCMzNzQ1h4NGhiRjl4cmFFRkdDblFLSGdVUlVcL0o1eTNDeWJFSmgwMDRyRVZSQUFOUHRXK1cwQndTdm9WQ2FGemJzXC9EOGZUc1VzSVNvK1NUQStraW5JR3hvcEJlb1J6UnMyUDFGWFJ2dDZHcjFvenFMRTYwUnZHakJzZlwvbEk4bmMrOWRCXC90d0l3Y1ppaVFmWDNcL0JTY25QcDdrWDlwQ0NlZ0RLRkE4NnM4dlU3OStuVUVcLzQySkdicXF6OFoiLCJ0biI6IkNpUkhEenV2ZGF6em1va2ZpcW1HRUtIbGc0ZTZqb29EZG4wXC9rNEJSYUJUZ0NmWWR3eVFUSlc3MDdVaFY0MzVUbURpSWhZREpwWkUxQmhrWmVlTGdqdTJyTDZaZEIyM0RBWVwvYnBHaHRRZFJNT1VqS3QraE84NHNLYVJRQ2lPeFJKQXNJU0hPbHhkVXJrcDBXR3ZyUGx6NDI0MEF3T1dHdXdtc2ZUaU9UVlcxTUJKUlA3bEIwMTA1cDlcL1lxQlZuNG5VSEU2bnVsVWswR3VJT21RM0lSMkpVaUVKSjVOaHJmVUl0ODVxU0l2Qmpza2NOeVFndmFFNXJCc2lrdXA0c3hPZ2dVS1phRnFoSStmU0lHUVR6SmZibWY3Vk1Nck8ydjN4SktCZ0VOQ0orNnFOOGZNNUFHTTU2WkVXcUNYU1VjTHc0ZTNLN3F4aXJvamtqRDQzMzFoZz09IiwiZXAiOiJXRWdmTmtXWWJlM3laT0NSXC9yd1Jmbng0Q0RXU0JqK2VSTWdpUUZoeFlIZHI0MW8zN2RCMkJwazFxTHlXUXlwTjd5VmVxZVZFcUNCY0RpRElXaWYyWjVQelc3V29EN2NEbjMzVFhkU2pvSlN6dXpuT3B1dmZla0w0c3hmSHM1WXhTZ250cVRmQXp6NVBjNXF5SmdXMnVZWHFzbUM5ZkpYTUNJTUE0M2dHMmJLZG11aWIybG9EdGU4MlNJNGdqWkw4MklhbWRJY0hQT3U2WGRjYlRnMmZUS3hBb1VKQnprY2l5TzczXC9TYUtWR0EwQlpxXC9CTElIR0VVTmJ4N0dzcFFzT0hmT3NxS1F1RTBKM1gydzhhOXQxV0xyRmxJS0xBM3c0U0tYUHlKcTFXSkRuWTJmMEw0N2tyNnhiQ1VwcHZlNmhoNCtGTVQ0WG5JYnZ1VUFUb09HTVE9PSIsIm1zZ0lkIjoiMGdybDZFMGQxQkJvVmVHdVJBc1Bha1E3MVJEVnRMeTNmd2ljVzMrWk1RbXlHcjl2QkQ5bkVVanBvMEZrVXRhNGg5b2RQOHVHTTYyRUo3ZGFjeXJFR2Z1NHBRSTZJc0xkUUR0UWFwXC9tSEl6NFlVdzhIU09JNlRwQW1FaXJvV1wvQUd4RHEzUU5tbFZ6M2pVSjMzaUZianE4SVh1TkhLK3ZDMHBjWU92NzBNZDNOcGc5dmh2K09QbytvKzhDbUVmNlRXZDBOWWloQ0hqNXJUd0FKWGtQd3dMamRTWE1LOHVTN2lxM1hHRVdHYlpNPSJ9'
    # 第一步：注册获取B值
    B = get_b_from_d(D)
    print(B)
    if B:
        # 第二步：用注册的B值，发送验证码
        send_verification_code('17717284532', uuid.uuid4().hex, B)

