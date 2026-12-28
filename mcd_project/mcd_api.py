#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
麦当劳完整登录流程实现
包括: Token生成 → 发送验证码 → 登录 → 获取SID

需要填充密钥:
- AES_KEY: 从 SecBox.getAesKey() 提取
- V4SK: 从 SecBox.getV4sk() 提取（用于签名）
- V4AK: 从 SecBox.getV4ak() 提取（访问密钥）
"""

import os
import hmac
import hashlib
import base64
import uuid
import json
import time
import random
import re
import zlib
from urllib.parse import quote, urlsplit

import requests
from datetime import datetime, timedelta
from email.utils import formatdate
from Crypto.Cipher import AES, PKCS1_v1_5
from Crypto.PublicKey import RSA
from Crypto.Util.Padding import pad

# 导入配置
from config import PROXY_REQUEST_TIMEOUT
from utils import log_info, maybe_async_whitelist_refresh
from mcd_profiles import get_client_profile, IOS_PROFILE

# v5 RPC 客户端（可选）
try:
    from v5_rpc_client import get_v5_sign_rpc, check_v5_rpc_health, configure_v5_rpc
    V5_RPC_AVAILABLE = True
except ImportError:
    V5_RPC_AVAILABLE = False
    get_v5_sign_rpc = None
    check_v5_rpc_health = None
    configure_v5_rpc = None


# ========== 配置区域 ==========

# 从 SecBox 提取的密钥 (通过 Frida hook 获取)
CLIENT_PROFILE = get_client_profile()
AES_KEY = CLIENT_PROFILE.aes_key
V4SK = CLIENT_PROFILE.v4sk
V4AK = CLIENT_PROFILE.v4ak

# 固定配置
AUTH_VERSION = 'hmac-auth-v1'
ALGORITHM = 'hmac-sha256'
# 真机抓包 2026-11-23：80 条 api2 业务请求 routingid 全部为 '17'
ROUTING_ID = '17'
SIGNED_HEADERS = ['ct', 'language', 'p', 'sid', 'sv', 'token', 'v', 'x-mcd-gw-v']
# iOS 签名头：7 个，没有 p（2026-12-22 实测）
IOS_SIGNED_HEADERS = ['ct', 'language', 'sid', 'sv', 'token', 'v', 'x-mcd-gw-v']

# ---- H5 WebView 签名（2026-12-21 抓包 flows_261221-1005 还原并验签通过）----
# 活动页 cdn.mcd.cn/cms/pages/memberdayAPP.html 里的 XHR（查可领券/领券）不走 native 签名：
# 另一套 AK/SK（见 mcd_profiles.ClientProfile.web_v4ak/web_v4sk）、签名头顺序无 p 而多 hct/hv、
# ct/v 取 profile 的 web_ct/web_version、language=zh、token 为空。
# 这里只放协议/页面常量，密钥与版本参数统一由 mcd_profiles 按客户端构建管理。
WEB_SIGNED_HEADERS = ['ct', 'language', 'sid', 'sv', 'token', 'v', 'x-mcd-gw-v', 'hct', 'hv']
WEB_ORIGIN = 'https://cdn.mcd.cn'
WEB_REFERER = 'https://cdn.mcd.cn/cms/pages/memberdayAPP.html?envH=r2'

# API 端点
API_BASE = CLIENT_PROFILE.api_base
API2_BASE = 'https://api2.mcd.cn'

# 各接口的 biz_scenario / biz_from（真机抓包实测，2026-10-21）。
# biz_* 不参与 HMAC 签名，但标识来源页面；写死 102/1006 是指纹破绽，按 path 对齐真机。
# key = 规整后的 path（数字 id / detail code 用占位）。未命中则用默认 ('102','1006')。
BIZ_MAP = {
    '/bff/passport/verifyCode/sms/send': ('500', '1011'),
    '/bff/passport/login/mobile': ('500', '1004'),
    # 微信授权绑定（2026-12-06 抓包实测）：wx=500/1005、bind=500/1010
    '/bff/passport/login/wx': ('500', '1005'),
    '/bff/passport/login/bind': ('500', '1010'),
    '/bff/passport/login/session/refresh': ('500', '1020'),
    '/bff/passport/login/refresh': ('500', '1020'),
    '/bff/store/cities': ('100', '1002'),
    '/bff/store/cities/group': ('103', '1007'),
    '/bff/store/stores': ('103', '1013'),
    '/bff/store/stores/vicinity': ('100', '1005'),   # 抓包实测 100/1005（原 103/1012 是首页入口的）
    '/bff/store/stores/hottags': ('103', '1014'),
    '/bff/store/stores/{id}': ('101', '1004'),
    '/bff/store/stores/getNearest/{id}': ('202', '1021'),
    '/bff/spc/menu': ('101', '1009'),                  # 12-21 抓包修正（原 101/1006）
    '/bff/spc/menu/campaign': ('', ''),               # 抓包实测不带场景头
    '/bff/spc/frequent': ('101', '1009'),
    '/bff/spc/products/detail/{code}': ('101', '1001'),
    '/bff/cart/carts': ('101', '1007'),
    '/bff/cart/carts/empty': ('200', '1003'),
    '/bff/promotion/coupons/card': ('', ''),          # 抓包实测不带场景头
    '/bff/promotion/price/calculate/product': ('', ''),  # 12-21 抓包实测不带场景头（原 101/1001）
    '/bff/order/confirmation/validationinfo': ('200', '1004'),
    '/bff/order/confirmation/promotion': ('202', '1020'),
    '/bff/order/confirmation/addon': ('', ''),        # 11-26 真机实测不带场景头（原 202/1012 是旧版入口）
    '/bff/order/confirmation/rightcard': ('202', '1019'),
    # 真机 2026-12-18 抓包 flows_261218-1315：结算页勾选订单级券（5元到店取餐福利金）
    # PUT /bff/order/confirmation/carts，场景头 202/1018；body 带 useCouponList
    '/bff/order/confirmation/carts': ('202', '1018'),
    '/bff/order/orders': ('202', '1012'),
    '/bff/order/orders/list': ('202', '1006'),
    '/bff/cashier/channels': ('501', '1001'),
    '/bff/cashier/preorder': ('501', '1002'),
    '/bff/member/device/collect': ('100', '1020'),
    '/bff/member/user/portal/v2': ('100', '1027'),
    '/bff/common/proxy/tid': ('100', '1002'),
    # ---- 2026-11-24 启动/进店动作（真机抓包 16:42:01-16:42:18）----
    '/bff/common/normal/config': ('500', '1002'),
    '/bff/portal/home/index': ('100', '1003'),
    '/bff/common/normal/ab/experiments': ('', ''),
    '/bff/mc/remind/login/submit': ('', ''),
    # ---- 2026-11-29 启动痕迹补齐（真机 11-28 后台包，15 类接口）----
    # 有场景头：newcomer/tabBar/center=100/1025, splash=100/1021,
    #           upgrade=100/1017, share=100/1012, msg/box=100/1018,
    #           richpop=100/1006；无场景头：UserWidget/grills/index-user/
    #           exclusive/portal-v3/journey-calendar。
    '/bff/myrewards/home/newcomer/guide': ('100', '1025'),
    '/bff/portal/home/tabBar': ('100', '1025'),
    '/bff/portal/account/center/base': ('100', '1025'),
    '/bff/portal/home/splash': ('100', '1021'),
    '/bff/portal/version/upgrade': ('100, 201', '1017, 1020'),
    '/bff/common/normal/share': ('100, 500', '1012, 1025'),
    '/mc/api/msg/box/unread': ('100, 201', '1018, 1025'),
    '/bff/portal/richpop/v2': ('100', '1006'),
    '/bff/common/widget/UserWidget': ('', ''),
    '/bff/spc/bias/grills/collection': ('', ''),
    '/bff/portal/home/index/user': ('', ''),
    '/bff/portal/home/app/exclusive': ('', ''),
    '/bff/member/user/portal/v3': ('', ''),
    '/bff/journey/calendar/campaign': ('', ''),
    # ---- 2026-12-18 查询类接口（真机 flows_261218-1351 / 1315 / 261217-16 抓包实测）----
    '/bff/promotion/coupons/v2': ('100, 201', '1011, 1013'),
    '/bff/promotion/coupons/{code}': ('', ''),
    '/bff/promotion/coupons/products': ('101', '1012'),
    '/bff/promotion/coupons/menu/available': ('201', '1074'),
    '/bff/member/mwallet/balance': ('501', '1006'),
    '/mc/api/msg/box/list': ('201', '1055'),
    '/bff/order/orders/needInvoice': ('201', '1083'),
    '/bff/order/orders/category': ('202', '1002'),
    '/bff/order/orders/invoices': ('201', '1082'),
    '/bff/order/orders/{id}': ('202', '1023'),
    '/bff/member/user/portal/info': ('201', '1029'),
    '/bff/myrewards/api/omm/channel': ('', ''),
    '/bff/market/lottery/point/channel': ('', ''),
    '/bff/market/lottery/point/prize/list': ('', ''),
    '/bff/ecmall/points/shop/account': ('', ''),
    '/bff/ecmall/mallPosition/getPointAndCredits': ('', ''),
    '/bff/ecmall/detail/{code}': ('300', '1018'),
    '/bff/market/pointCommodity/list': ('', ''),
    '/bff/ectrade/gift/pending/list': ('', ''),
    '/bff/ectrade/v2/order/list': ('202', '1006'),
    '/bff/market/user/prize/list': ('', ''),
    '/bff/myrewards/benefit/use/detail/{code}': ('', ''),
    # ---- 2026-12-18 顺带补齐已有函数的场景头缺口（全抓包实测）----
    '/bff/ectrade/order/create': ('300', '1021'),
    '/bff/portal/home/orderinfo': ('100', '1009'),
    '/bff/myrewards/benefit/detail/spec/{benefit_id}': ('', ''),
    '/bff/common/normal/campaign/materials': ('', ''),
    '/bff/journey/badge/order/pop': ('', ''),
    '/bff/mc/loyalty/reward/preCalculateReward': ('', ''),
    '/bff/portal/home/hotActivity': ('', ''),
    '/bff/portal/version/mdl': ('', ''),
    '/bff/store/stores/community': ('', ''),
    # ---- 2026-12-21 抓包 flows_261221-1005（领券页/下单/积分商城/取消订单）----
    '/bff/order/pin/inprogress': ('', ''),
    '/bff/ectrade/order/exchangeRecord/latest': ('', ''),
    '/bff/ecmall/aggregation/spu/list': ('', ''),
    '/bff/ecmall/mallPosition/getGroupBuy': ('', ''),
    '/bff/ecmall/v2/feeds': ('', ''),
    '/bff/ecmall/mallPosition/getWelfare': ('', ''),
    '/bff/store/menu/nearby/stores': ('', ''),
    '/bff/market/lottery/point/slot/carousel/{activity_code}': ('', ''),
    '/bff/ecmall/detail/spec/{spu_id}': ('300', '1019'),
    '/bff/ecmall/gift/card/packages': ('', ''),
    '/bff/ectrade/settle/detail': ('300', ''),
    '/bff/ectrade/order/detail': ('300', ''),
    # 同 path 的 GET(202/1003) 与 PUT(202/1033) 场景头不同，cancel_order 显式传 202/1033
    '/bff/order/orders/{id}/cancellation': ('202', '1003'),
}
_BIZ_DEFAULT = ('102', '1006')


def _norm_path(path):
    """把 path 里的数字 id / 商品 code 规整成占位,用于 BIZ_MAP 查表。"""
    p = (path or '').split('?')[0]
    p = re.sub(r'/getNearest/[^/]+', '/getNearest/{id}', p)
    p = re.sub(r'/benefit/detail/spec/[^/]+', '/benefit/detail/spec/{benefit_id}', p)
    p = re.sub(r'^/bff/ecmall/detail/spec/[^/]+', '/bff/ecmall/detail/spec/{spu_id}', p)
    p = re.sub(r'/detail/(?!spec/)[^/]+', '/detail/{code}', p)
    p = re.sub(r'/stores/\d+$', '/stores/{id}', p)
    p = re.sub(r'^/bff/order/orders/\d+$', '/bff/order/orders/{id}', p)
    p = re.sub(r'^/bff/order/orders/\d+/cancellation$', '/bff/order/orders/{id}/cancellation', p)
    p = re.sub(r'/slot/carousel/[^/]+', '/slot/carousel/{activity_code}', p)
    p = re.sub(r'^/bff/promotion/coupons/(?!v2$|card$|products$)[^/]+$',
               '/bff/promotion/coupons/{code}', p)
    return p


def biz_for(path):
    """按 path 返回真机 (biz_scenario, biz_from);未命中用默认。"""
    return BIZ_MAP.get(_norm_path(path), _BIZ_DEFAULT)

# 当前请求的数美设备指纹 d（按请求隔离，LoginManager 加载凭证后设置；build_headers 兜底使用）
import contextvars
_active_d = contextvars.ContextVar('active_d', default='')
# 当前请求使用的 tid（Token 激活返回；7天有效，由 LoginManager.ensure_tid 设置）
_active_tid = contextvars.ContextVar('active_tid', default='')
# 当前请求的 meddyId（账号级，真机 80/80 请求都带同一个值；从凭证加载后设置）
_active_meddy = contextvars.ContextVar('active_meddy', default='')
# 当前请求的客户端协议（''/android=默认安卓 7.0.45.1；ios=iOS 7.0.47.1，见 IOS_PROFILE）
_active_protocol = contextvars.ContextVar('active_protocol', default='')


def set_active_protocol(protocol):
    """按账号切换签名协议档；空/android=默认安卓，ios=使用 IOS_PROFILE。"""
    _active_protocol.set((protocol or '').strip().lower())


def get_active_protocol():
    """当前线程/上下文生效的协议档（'' 或 'ios'）。线程池 worker 需显式 set。"""
    return _active_protocol.get()


def _active_client_profile():
    """当前请求实际使用的客户端 profile（默认安卓，protocol=ios 时切 iOS）。"""
    return IOS_PROFILE if _active_protocol.get() == 'ios' else CLIENT_PROFILE


def set_active_meddy(meddy_id):
    """设置当前请求的 meddyId；空则清除。服务端通用路由加载凭证后调用。"""
    _active_meddy.set(str(meddy_id or ''))


def set_active_d(d):
    """设置当前请求使用的 d（数美设备指纹）；空则清除。供 LoginManager/server 在取到账号凭证后调用。"""
    _active_d.set(d or '')


def set_active_tid(tid):
    """设置当前请求使用的 tid（Token 激活标识）；空则清除。"""
    _active_tid.set(tid or '')


# ========== 工具函数 ==========

def normalize_proxies(proxies):
    """把代理参数标准化成 requests 认识的 dict（2026-12-24 兼容修）。

    假启动/注册链路会把「钉住的那条代理」以 ['http://ip:port'] 传进来，而 requests
    内部 select_proxy 会调 proxies.get(scheme) —— list 直接 AttributeError，被
    make_request 兜底成「请求异常: 'list' object has no attribute 'get'」，38 个动作全灭。
    兼容口径：dict 原样（老调用零影响）、None 原样、str / list / tuple 取第一条转成
    {'http': p, 'https': p}；空值返回 None。
    """
    if proxies is None or isinstance(proxies, dict):
        return proxies
    if isinstance(proxies, str):
        proxies = [proxies]
    if isinstance(proxies, (list, tuple)):
        p = str(proxies[0]).strip() if proxies else ''
        return {'http': p, 'https': p} if p else None
    return proxies


def make_request(method, url, headers, params=None, data=None, proxies=None, timeout=None,
                 keep_data=False):
    """
    统一的 HTTP 请求处理函数

    Args:
        method: HTTP 方法 ('GET', 'POST', 'PUT')
        url: 请求 URL
        headers: 请求头字典
        params: 查询参数字典 (可选)
        data: 请求体字符串 (可选)
        proxies: 代理字典 {'http': '...', 'https': '...'} (可选)
        timeout: 超时时间（秒），默认使用 config.PROXY_REQUEST_TIMEOUT
        keep_data: 失败时是否把原始响应的 data 一并带回。默认 False（保持旧行为，data 为空）。
            麦当劳的业务失败码（如提单 420）可能在 data.securityContext 里带滑块凭证
            (punishId / verifySdk)，丢了就永远查不清「420 能不能靠过滑块解决」。
            所以只有需要排查的调用点（目前仅 submit_order）才打开。

    Returns:
        (success, result_data, message)
    """
    if timeout is None:
        timeout = PROXY_REQUEST_TIMEOUT
    proxies = normalize_proxies(proxies)

    try:
        if method.upper() == 'GET':
            response = requests.get(url, headers=headers, params=params, proxies=proxies, timeout=timeout)
        elif method.upper() == 'POST':
            response = requests.post(url, headers=headers, data=data, proxies=proxies, timeout=timeout)
        elif method.upper() == 'PUT':
            response = requests.put(url, headers=headers, data=data, proxies=proxies, timeout=timeout)
        else:
            return False, {}, f"不支持的 HTTP 方法: {method}"

        result = response.json()

        if result.get('success'):
            data = result.get('data', {})
            msg = str(result.get('message') or '').strip()
            if not msg:
                # 麦当劳很多接口不回 message：以前一律落「请求成功」，订单日志看不出是哪一步
                try:
                    ep = url.split('?')[0].rstrip('/').rsplit('/', 1)[-1]
                except Exception:
                    ep = ''
                msg = f'请求成功（{ep}）' if ep else '请求成功'
            return True, data, msg
        else:
            # 失败时默认仍返回空 data（旧行为不变）；keep_data=True 的调用点保留原始 data
            payload = (result.get('data') or {}) if keep_data else {}
            return False, payload, f"{result.get('code', '')}, {result.get('message', '请求失败')}"

    except requests.exceptions.Timeout:
        return False, {}, f"请求超时 ({timeout}秒)"
    except requests.exceptions.ProxyError:
        # 代理连不上，多半是「本机出口公网 IP 变了，但站大爷白名单没跟上」（2026-11-12 事故：
        # 宽带 03:30 重拨换 IP → 白名单过期 → 407 → 每单都报这句，全店停摆）。
        # 这里顺手在后台补一次白名单（Redis 锁节流 5 分钟，不阻塞本次请求）；
        # 本次仍按失败返回，重试/换号由调用方决定。
        try:
            maybe_async_whitelist_refresh()
        except Exception:
            pass
        return False, {}, "代理连接失败"
    except requests.exceptions.ConnectionError:
        return False, {}, "网络连接失败"
    except Exception as e:
        return False, {}, f"请求异常: {str(e)}"


def get_current_daypart_code():
    """
    根据当前时间自动获取时段代码

    Returns:
        str: 时段代码
    """
    now = datetime.now()
    hour = now.hour
    minute = now.minute

    # 根据时间判断时段
    if (hour == 5 and minute >= 0) or (5 < hour < 10) or (hour == 10 and minute < 30):
        return '1'  # 早餐 05:00-10:29
    elif (hour == 10 and minute >= 30) or (10 < hour < 14) or (hour == 14 and minute < 30):
        return '8'  # 午餐 10:30-14:29
    elif (hour == 14 and minute >= 30) or (14 < hour < 17):
        return '4'  # 下午茶 14:30-16:59
    elif 17 <= hour < 22:
        return '5'  # 夜市 17:00-21:59
    else:  # 22:00-04:59
        return '6'  # 宵夜 22:00-04:59


def generate_token():
    """
    生成 Token (模拟 AppInfoUtil.getToken())

    优先级:
    1. DeviceId (IMEI 或 Android ID) - 需要设备权限
    2. UUID - 随机生成

    Returns:
        32字符十六进制字符串
    """
    # 生成 UUID 并去掉连字符
    return uuid.uuid4().hex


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


def generate_authorization(method, path, query_string, headers, date, sign_key,
                           signed_headers=None, v4ak=None):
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
        ak: 可选，签名串里的 AK（默认 native V4AK；H5 web 请求传 WEB_V4AK）
        signed_headers: 可选，参与签名的头顺序（默认 SIGNED_HEADERS；web 传 WEB_SIGNED_HEADERS）

    Returns:
        完整的 authorization 字符串
    """
    if not sign_key:
        raise ValueError("V4SK 未设置！需要从 SO 库中提取")

    signed_headers = signed_headers or SIGNED_HEADERS
    v4ak = v4ak or V4AK

    # 构建规范化请求头（key:value 格式，用 \n 连接）
    canonical_headers_list = []
    for k in signed_headers:
        value = headers.get(k, '')
        canonical_headers_list.append(f"{k}:{value}")
    canonical_headers = '\n'.join(canonical_headers_list)

    # 构建签名消息（注意：末尾有空行）
    message = '\n'.join([
        method.upper(),
        path,
        query_string if query_string else '',
        v4ak,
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
    signed_headers_str = ';'.join(signed_headers)
    return f"{AUTH_VERSION}#{v4ak}#{signature}#{ALGORITHM}#{date}#{signed_headers_str}"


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

    profile = _active_client_profile()
    is_ios = getattr(profile, 'protocol', 'android') == 'ios'
    token = token or ''

    # 基础请求头（iOS 无 p 头）
    headers = {
        'ct': profile.client_type,
        'language': 'cn',
        'sid': sid,
        'sv': 'v4',
        'token': token,
        'v': profile.version,
        'x-mcd-gw-v': '1',
    }
    if not is_ios:
        headers['p'] = profile.platform

    # 构建查询字符串（按字母顺序排序）
    query_string = ''
    if query_params:
        sorted_params = sorted(query_params.items())
        query_string = '&'.join([f"{k}={quote(str(v), 'utf-8')}" for k, v in sorted_params])

    # 生成 authorization（iOS 签名头 7 个无 p、独立 ak/sk）
    signed_headers = IOS_SIGNED_HEADERS if is_ios else SIGNED_HEADERS
    authorization = generate_authorization(method, path, query_string, headers, date,
                                           profile.v4sk, signed_headers, profile.v4ak)

    # 生成 x-hmac-digest
    body_str = body if body else ''
    x_hmac_digest = generate_x_hmac_digest(body_str, profile.v4sk)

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
        'user-agent': profile.user_agent,
        'ct': headers['ct'],
        'language': headers['language'],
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
        # iOS：routingid=28，无 p 头（profile.routing_id / profile.platform）。
        'routingid': profile.routing_id,
        'meddyid': _active_meddy.get(),
        'Content-Type': 'application/json; charset=UTF-8' if body_str else 'application/json',
    }
    if not is_ios:
        result['p'] = headers['p']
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


def build_web_headers(sid, body='', method='GET', path='/', query_params=None,
                      d='', st=None, nonce=None, sec_verify=''):
    """构建 H5 WebView 请求头（web 签名，2026-12-21 抓包 flows_261221-1005 实测）

    与 native build_headers 的差异（全部来自抓包，已验签）：
      - AK/SK 用 CLIENT_PROFILE.web_v4ak / web_v4sk；签名头顺序 WEB_SIGNED_HEADERS（无 p，多 hct/hv）
      - ct=web_ct、v=web_version、language=zh、hct=client_type、hv=version、token 为空
      - sid 同时放 header 和 query（调用方把 sid 放进 query_params）
      - 多 request-timestamp（毫秒）、origin/referer 指向 cdn.mcd.cn 活动页
      - d 头直接复用 native 设备 d（H5 通过 SMSdk.getDeviceId() 拿到的就是同一个值）
    注意：x-mcd-sec-verify 不参与签名；420 过滑块后重发时传 sec_verify。
    """
    if not (CLIENT_PROFILE.web_v4ak and CLIENT_PROFILE.web_v4sk):
        raise ValueError(f'客户端版本 {CLIENT_PROFILE.version!r} 未配置 H5 web 签名密钥')
    date = formatdate(timeval=None, localtime=False, usegmt=True)

    # 参与签名的头（值必须与最终下发的头一致）
    signed = {
        'ct': CLIENT_PROFILE.web_ct,
        'language': 'zh',
        'sid': sid,
        'sv': 'v4',
        'token': '',
        'v': CLIENT_PROFILE.web_version,
        'x-mcd-gw-v': '1',
        'hct': CLIENT_PROFILE.client_type,
        'hv': CLIENT_PROFILE.version,
    }

    query_string = ''
    if query_params:
        sorted_params = sorted(query_params.items())
        query_string = '&'.join([f"{k}={quote(str(v), 'utf-8')}" for k, v in sorted_params])

    authorization = generate_authorization(method, path, query_string, signed, date,
                                           CLIENT_PROFILE.web_v4sk,
                                           signed_headers=WEB_SIGNED_HEADERS,
                                           v4ak=CLIENT_PROFILE.web_v4ak)

    body_str = body if body else ''
    x_hmac_digest = generate_x_hmac_digest(body_str, CLIENT_PROFILE.web_v4sk)

    d = d or _active_d.get()
    now_ms = int(time.time() * 1000)
    st_val = str(st if st is not None else int(time.time()))
    nonce_val = str(nonce) if nonce is not None else f"{now_ms}{random.randint(100000, 999999)}"
    trace_id = uuid.uuid4().hex.upper()

    result = {
        'Host': urlsplit(API_BASE).netloc,
        'hct': signed['hct'],
        'hv': signed['hv'],
        'sid': sid,
        'origin': WEB_ORIGIN,
        'referer': WEB_REFERER,
        'language': signed['language'],
        'ct': signed['ct'],
        'v': signed['v'],
        'sv': signed['sv'],
        'x-mcd-gw-v': signed['x-mcd-gw-v'],
        'token': '',
        'user-agent': CLIENT_PROFILE.user_agent,
        'accept': 'application/json, text/plain, */*',
        'accept-language': 'zh-CN,zh;q=0.9,en-US;q=0.8,en;q=0.7',
        'x-requested-with': 'com.mcdonalds.gma.cn',
        'authorization': authorization,
        'x-hmac-digest': x_hmac_digest,
        'st': st_val,
        'nonce': nonce_val,
        'request-timestamp': str(now_ms),
        'x-b3-traceid': trace_id,
        'x-b3-spanid': trace_id[:16],
    }
    if body_str:
        result['Content-Type'] = 'application/json'
    if d:
        result['d'] = d
    if sec_verify:
        result['x-mcd-sec-verify'] = sec_verify
    return result


# ========== 主要功能 ==========

def activate_token(token, proxies=None):
    """
    步骤 1.5: Token 激活 (获取 tid)

    API: GET /bff/common/proxy/tid

    Args:
        token: 设备 Token
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, tid, message)
    """
    # 构建请求参数
    params = {
        'channelId': '96',
        'campaignId': '0',
        'exposureId': '0',
        'groupId': '0',
        'salerId': '0'
    }

    # 构建请求头（传递 query_params 用于签名）
    headers = build_headers(token, sid='', body=None, method='GET', path='/bff/common/proxy/tid', query_params=params)

    # 发送请求
    url = f'{API_BASE}/bff/common/proxy/tid'
    success, data, message = make_request('GET', url, headers, params=params, proxies=proxies)

    if success:
        tid = data.get('tid', '')
        return True, tid, "Token 激活成功"
    else:
        return False, '', message


def login_refresh(token, sid, d='', proxies=None):
    """
    登录态刷新/校验（闸门）: POST /bff/passport/login/refresh

    无请求体（真机为空体，但空体仍参与 x-hmac-digest 签名）。只凭请求头里的
    sid + token + v4 HMAC 签名校验"当前登录态是否被服务端接受"——服务端返回
    data=true 即通过。biz_scenario/biz_from 按真机 = 500/1020（见 BIZ_MAP）。

    注意：refresh 只做闸门校验，不会把 token 绑定到 sid、不会下发新 sid，也不会延长 sid 寿命；
    【11-28 实测】sid 原样返回，refresh 续不了命，alive 仅代表此刻 sid 被接受；
    失败只说明这套 sid+设备头此刻不被接受（sid 失效 / 换设备被拒），应走重登。

    Args:
        token: 设备 Token（应为账号固定 token，非每次随机）
        sid: 登录会话 SID
        d: 数美设备指纹（可空；非签名头，有则带上更贴近真机）
        proxies: 代理字典

    Returns:
        (success, message)  success=True 表示登录态有效
    """
    path = '/bff/passport/login/refresh'
    body_str = ''  # 空体
    headers = build_headers(token, sid=sid, body=body_str, method='POST', path=path, d=d)
    headers['Host'] = 'api2.mcd.cn'

    url = f'{API2_BASE}{path}'
    success, data, message = make_request('POST', url, headers, data=body_str, proxies=proxies)

    if success:
        return True, "登录态刷新成功"
    return False, message


def login_session_refresh(token, sid, refresh_token=None, d='', proxies=None):
    """
    刷新登录会话: POST /bff/passport/login/session/refresh。

    与空体 login_refresh 不同，本接口发送 {"refreshToken": "..."}，
    返回 (success, data, message)，成功时 data 包含 sid 和 refreshToken。
    依据：2026-10-21 服务器 /tmp/mcd_cap.tgz 中的 0055 请求及成功响应。
    该样本返回的 sid/refreshToken 与请求相同，不能据此认定每次都会轮换，
    也未验证已失效 sid 能否恢复。调用方应保存成功响应，不在此处修改凭证。

    Args:
        token: 账号固定的设备 Token。
        sid: 当前登录会话 SID。
        refresh_token: 登录或上次刷新返回的 refreshToken，原样传入。
        d: 数美设备指纹；未传时沿用当前请求上下文。
        proxies: 代理字典。

    Returns:
        (success, data, message)，data 保留上游字段名 sid/refreshToken。
    """
    if not isinstance(refresh_token, str) or not refresh_token.strip():
        return False, {}, "缺少有效的 refresh_token"

    path = '/bff/passport/login/session/refresh'
    body_str = json.dumps({'refreshToken': refresh_token}, separators=(',', ':'))
    headers = build_headers(token, sid=sid, body=body_str, method='POST', path=path, d=d)
    headers['Host'] = 'api2.mcd.cn'
    headers['Content-Type'] = 'application/json; charset=UTF-8'

    url = f'{API2_BASE}{path}'
    return make_request('POST', url, headers, data=body_str, proxies=proxies)


def send_verification_code(phone, token, proxies=None, d=''):
    """
    步骤 2: 发送验证码

    Args:
        phone: 手机号 (明文)
        token: 设备 Token
        proxies: 代理字典 {'http': '...', 'https': '...'}
        d: 数美设备指纹（可选，2026-12-06 微信绑定场景要带；非签名头）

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
    success, data, message = make_request('POST', url, headers, data=body_str, proxies=proxies)

    if success:
        return True, "验证码已发送"
    else:
        return False, f"message:{message}, data:{data}"


def login(phone, verify_code, token, proxies=None):
    """
    步骤 3: 提交登录

    Args:
        phone: 手机号 (明文)
        verify_code: 短信验证码 (明文)
        token: 设备 Token
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, sid, meddy_id, refresh_token, message)
    """
    # 加密手机号和验证码
    encrypted_phone = aes_encrypt(phone, AES_KEY)
    encrypted_code = aes_encrypt(verify_code, AES_KEY)

    # 构建请求体
    body_data = {
        "citicRegister": True,
        "code": encrypted_code,
        "deviceInfoId": token,
        "regionCode": "86",
        "tel": encrypted_phone,
        "secondPhoneFlag": False
    }
    body_str = json.dumps(body_data, separators=(',', ':'))

    # 构建请求头（POST 请求到 API2；biz 由 BIZ_MAP 按 path 自动对齐真机 = 500/1004）
    path = '/bff/passport/login/mobile'
    headers = build_headers(token, sid='', body=body_str, method='POST', path=path)
    headers['Host'] = 'api2.mcd.cn'

    # 发送请求
    url = f'{API2_BASE}{path}'
    success, data, message = make_request('POST', url, headers, data=body_str, proxies=proxies)

    if success:
        sid = data.get('sid', '')
        meddy_id = data.get('meddyId', '')
        # refreshToken（2026-11-21）：登录响应 data 里除 sid/meddyId 还有 refreshToken，
        # 之前整块丢弃。它用于 session/refresh 校验会话；【11-24 实测】sid 被顶掉后
        # 旧 sid + 旧 rt 调 session/refresh 同样 401、救不回 —— 不能免接码恢复登录。
        # 返回值：success, sid, meddy_id, refresh_token, message（唯一调用方 login_manager.do_login）
        refresh_token = str(data.get('refreshToken') or data.get('refresh_token') or '')
        return True, sid, meddy_id, refresh_token, "登录成功"
    else:
        return False, '', '', '', message


def login_wx(wx_code, token, proxies=None, d=''):
    """微信授权登录（2026-12-06）：wxCode 换 openid，未绑号时 tpaInfo 回 openid、sid/rt 为 null。

    Args:
        wx_code: 微信移动应用一次性授权码（10分钟有效）
        token: deviceInfoId（设备 ID）
        proxies: 代理字典
        d: 数美设备指纹（可选，非签名头）

    Returns:
        (success, openid, sid, refresh_token, message)
        - 未绑号：success=True, openid 有值, sid/rt 空 → 走 bind_phone
        - 已绑号：success=True, openid 空, sid/rt 有值 → 直接登录完成
    """
    body_data = {
        "deviceInfoId": token,
        "wxCode": wx_code,
        "secondPhoneFlag": False,
    }
    body_str = json.dumps(body_data, separators=(',', ':'))
    path = '/bff/passport/login/wx'
    # biz 由 BIZ_MAP 对齐真机 500/1005；d 不进签名
    headers = build_headers(token, sid='', body=body_str, method='POST', path=path, d=d)
    headers['Host'] = 'api2.mcd.cn'
    url = f'{API2_BASE}{path}'
    success, data, message = make_request('POST', url, headers, data=body_str, proxies=proxies)
    if not success:
        return False, '', '', '', message
    data = data or {}
    openid = ''
    for tpa in (data.get('tpaInfo') or []):
        if isinstance(tpa, dict) and (tpa.get('extendId') or tpa.get('id')):
            openid = str(tpa.get('extendId') or tpa.get('id'))
            break
    sid = str(data.get('sid') or '')
    refresh_token = str(data.get('refreshToken') or data.get('refresh_token') or '')
    return True, openid, sid, refresh_token, message


def bind_phone(phone, verify_code, openid, token, proxies=None, d=''):
    """微信绑定手机号（2026-12-06）：与 login/mobile 同构，多 tpaId=openid、citicRegister=false。

    Args:
        phone: 手机号明文
        verify_code: 短信验证码明文（6位）
        openid: login_wx 拿到的 tpaInfo.extendId
        token: deviceInfoId（与 login_wx 同一个）
        proxies: 代理字典
        d: 数美设备指纹（可选）

    Returns:
        (success, sid, meddy_id, refresh_token, new_user, message)
    """
    encrypted_phone = aes_encrypt(phone, AES_KEY)
    encrypted_code = aes_encrypt(verify_code, AES_KEY)
    body_data = {
        "citicRegister": False,
        "code": encrypted_code,
        "deviceInfoId": token,
        "regionCode": "86",
        "tel": encrypted_phone,
        "tpaId": openid,
        "secondPhoneFlag": False,
    }
    body_str = json.dumps(body_data, separators=(',', ':'))
    path = '/bff/passport/login/bind'
    headers = build_headers(token, sid='', body=body_str, method='POST', path=path, d=d)
    headers['Host'] = 'api2.mcd.cn'
    url = f'{API2_BASE}{path}'
    success, data, message = make_request('POST', url, headers, data=body_str, proxies=proxies)
    if not success:
        return False, '', '', '', False, message
    data = data or {}
    sid = str(data.get('sid') or '')
    meddy_id = str(data.get('meddyId') or '')
    refresh_token = str(data.get('refreshToken') or data.get('refresh_token') or '')
    new_user = bool(data.get('newUser'))
    return True, sid, meddy_id, refresh_token, new_user, message


# ========== 店铺相关 API ==========

def get_all_cities(token, sid, proxies=None):
    """
    获取所有城市信息 (对应 curl: /bff/store/cities/group)

    Args:
        token: 设备 Token
        sid: 会话 SID
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, cities_data, message)
    """
    headers = build_headers(token, sid=sid, body='', method='GET', path='/bff/store/cities/group')
    url = f'{API_BASE}/bff/store/cities/group'

    success, data, message = make_request('GET', url, headers, proxies=proxies)

    if success:
        return True, data, "获取城市信息成功"
    else:
        return False, {}, message


def get_city_by_location(token, sid, latitude, longitude, proxies=None):
    """
    通过经纬度获取当前城市信息 (对应 curl: /bff/store/cities)

    Args:
        token: 设备 Token
        sid: 会话 SID
        latitude: 纬度
        longitude: 经度
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, city_data, message)
    """
    params = {
        'latitude': str(latitude),
        'longitude': str(longitude)
    }
    headers = build_headers(token, sid=sid, body='', method='GET', path='/bff/store/cities', query_params=params)
    url = f'{API_BASE}/bff/store/cities'

    success, data, message = make_request('GET', url, headers, params=params, proxies=proxies)

    if success:
        city = data.get('city', {})
        return True, data, f"获取城市成功: {city.get('name', '')}"
    else:
        return False, {}, message


def search_stores(token, sid, city_code, keyword, page_no=1, page_size=10, hot_tag_code='', be_type='', daypart_codes='', proxies=None):
    """
    通过搜索获取店铺列表 (对应 curl: /bff/store/stores)

    Args:
        token: 设备 Token
        sid: 会话 SID
        city_code: 城市代码
        keyword: 搜索关键词
        page_no: 页码 (默认1)
        page_size: 每页数量 (默认10)
        hot_tag_code: 热门标签代码
        be_type: BE类型
        daypart_codes: 时段代码
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, stores_data, message)
    """
    params = {
        'pageNo': str(page_no),
        'pageSize': str(page_size),
        'cityCode': city_code,
        'keyword': keyword,
        'hotTagCode': hot_tag_code,
        'beType': be_type,
        'dayPartCodes': daypart_codes
    }
    headers = build_headers(token, sid=sid, body='', method='GET', path='/bff/store/stores', query_params=params)
    url = f'{API_BASE}/bff/store/stores'

    success, data, message = make_request('GET', url, headers, params=params, proxies=proxies)

    if success:
        stores = data.get('stores', [])
        total_size = data.get('totalSize', 0)
        return True, data, f"找到 {total_size} 家店铺"
    else:
        return False, {}, message


def get_nearby_stores(token, sid, latitude, longitude, show_type='2', be_type='', order_type=1, keyword='', proxies=None):
    """
    获取附近店铺

    Args:
        token: 设备 Token
        sid: 会话 SID
        latitude: 纬度
        longitude: 经度
        show_type: 显示类型 (默认2)
        be_type: BE类型
        order_type: 订单类型 (1=堂食, 2=外卖)
        keyword: 搜索关键词
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, stores_list, message)
    """
    params = {
        'showType': show_type,
        'beType': be_type,
        'orderType': str(order_type),
        'latitude': str(latitude),
        'dayPartCodes': '',
        'longitude': str(longitude),
        'keyword': keyword
    }
    headers = build_headers(token, sid=sid, body='', method='GET', path='/bff/store/stores/vicinity', query_params=params)
    url = f'{API_BASE}/bff/store/stores/vicinity'

    success, data, message = make_request('GET', url, headers, params=params, proxies=proxies)

    if success:
        stores = data.get('stores', [])
        return True, data, f"找到 {len(stores)} 家店铺"
    else:
        return False, [], message


def get_store_menu(token, sid, store_code, be_code='', order_type=1, daypart_code=None, order_mode='0', pin_id='', proxies=None):
    """
    获取店铺菜单 (对应 curl: /bff/spc/menu)

    Args:
        token: 设备 Token
        sid: 会话 SID
        store_code: 店铺编码
        be_code: BE编码
        order_type: 订单类型 (1=堂食, 2=外卖)
        daypart_code: 时段编码 (None=自动获取)
        order_mode: 订单模式 (默认'0')
        pin_id: Pin ID (默认'')
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, menu_data, message)
    """
    # 自动获取时段代码
    if daypart_code is None:
        daypart_code = get_current_daypart_code()

    # beType: 1=堂食, 2=外卖 (注意：curl中beType为1表示堂食)
    be_type = '1' if order_type == 1 else '2'

    params = {
        'storeCode': store_code,
        'orderType': str(order_type),
        'beCode': be_code,
        'beType': be_type,
        'orderMode': order_mode,
        'pinId': pin_id,
        'dayPartCode': str(daypart_code)
    }
    headers = build_headers(token, sid=sid, body='', method='GET', path='/bff/spc/menu', query_params=params)
    url = f'{API_BASE}/bff/spc/menu'

    success, data, message = make_request('GET', url, headers, params=params, proxies=proxies)

    if success:
        return True, data, "获取菜单成功"
    else:
        return False, {}, message


def get_available_coupons(token, sid, store_code, order_type=1, coupon_ids=None, proxies=None):
    """拉账号券包里「本店 + 本取餐方式」可用的券（对应 /bff/promotion/coupons/menu/available）

    券码是账号维度的：同一个 coupon_id 不同账号下的实例码不同，所以下单时只能用
    履约账号自己拉到的码，不能用方案里存的（那是编辑方案时账号的码）。

    Args:
        token: 设备 Token
        sid: 会话 SID
        store_code: 门店编码（必填，不传麦当劳报 10010）
        order_type: 1=到店取餐 2=麦乐送
        coupon_ids: 期望的券模板 ID 列表（仅 mock 用；真接口会返回全量，这里用不到）
        proxies: 代理字典

    Returns:
        (success, {'coupons': [{coupon_id, code, title, enable, special_product_codes,
                                trade_end, total_available}]}, message)
    """
    params = {'storeCode': store_code, 'orderType': str(order_type)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/promotion/coupons/menu/available', query_params=params)
    url = f'{API_BASE}/bff/promotion/coupons/menu/available'
    success, data, message = make_request('GET', url, headers, params=params, proxies=proxies)
    if not success:
        return False, {}, message

    coupons = []
    for tab in (data or {}).get('couponTabList') or []:
        for group in tab.get('coupons') or []:
            for c in group.get('coupons') or []:
                code = str(c.get('code') or '').strip()
                if not code:
                    continue
                coupons.append({
                    'coupon_id': str(c.get('id') or group.get('id') or ''),
                    'code': code,
                    'title': c.get('title') or '',
                    'enable': bool(c.get('enable')),
                    'special_product_codes': c.get('specialProductCodes') or [],
                    'trade_end': c.get('tradeEndDateTime') or '',
                    'total_available': c.get('totalAvailableCount'),
                })
    return True, {'coupons': coupons}, f'共 {len(coupons)} 张券'


def get_rightcard_detail(token, sid, membership_code='116', proxies=None):
    """GET /bff/promotion/coupons/rightCard/detail/v3?membershipCode=116 —— 查账号名下某张权益卡。

    2026-12-16 实测（100014 13104888683 有卡 / 100003 15507672233 无卡，均走代理）：
      - 有卡：data.title='早餐卡'、data.period='有效期：2026-11-30至2026-12-24'、
              data.phraseText='有效期至2026-12-24'、data.faceUrl 有卡面图、buttonText='去续费'
      - 无卡：data.title 仍为'早餐卡'，但 data.period='--'、phraseText='--'、faceUrl 空
      - data.benefits（早餐6折/麦咖啡9.9元）是静态权益介绍，有无卡都返回，不能用来判断

    判断口径：**period 有真实有效期（不是 '--'）→ 有卡**。title 人人都有，不可判断。

    Args:
        token: 设备 Token
        sid: 会话 SID
        membership_code: 权益卡 code（116=早餐卡，106=麦金卡）
        proxies: 代理字典

    Returns:
        (success, {'has_card': bool, 'title': str, 'period': str,
                   'phrase_text': str, 'face_url': str, 'button_text': str, 'raw': dict}, message)
    """
    path = '/bff/promotion/coupons/rightCard/detail/v3'
    params = {'membershipCode': str(membership_code)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path=path, query_params=params)
    url = f'{API_BASE}{path}'
    success, data, message = make_request('GET', url, headers, params=params, proxies=proxies)
    if not success:
        return False, {}, message
    raw = data or {}
    period = str(raw.get('period') or '').strip()
    has_card = bool(period) and period != '--'
    out = {
        'has_card': has_card,
        'title': str(raw.get('title') or '').strip(),
        'period': period,
        'phrase_text': str(raw.get('phraseText') or '').strip(),
        'face_url': str(raw.get('faceUrl') or '').strip(),
        'button_text': str(raw.get('buttonText') or '').strip(),
        'raw': raw,
    }
    return True, out, ('有早餐卡' if has_card else '无早餐卡')


def get_product_detail(token, sid, product_code, store_code, be_code='', order_type=1, daypart_code=None,
                       card_id='', coupon_code='', coupon_id='', channel_code='03', order_mode='0',
                       page_source=1, pin_id='', product_promotions=None, proxies=None):
    """
    获取商品详情 (对应 curl: /bff/spc/products/detail/{product_code})

    Args:
        token: 设备 Token
        sid: 会话 SID
        product_code: 商品编码
        store_code: 店铺编码
        be_code: BE编码
        order_type: 订单类型 (1=堂食, 2=外卖)
        daypart_code: 时段编码 (None=自动获取)
        card_id: 卡片ID
        coupon_code: 优惠券代码
        coupon_id: 优惠券ID
        channel_code: 渠道代码 (默认'03')
        order_mode: 订单模式 (默认'0')
        page_source: 页面来源 (默认1)
        pin_id: Pin ID
        product_promotions: 商品促销信息列表
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, product_data, message)
    """
    # 自动获取时段代码
    if daypart_code is None:
        daypart_code = get_current_daypart_code()

    # 默认促销信息
    if product_promotions is None:
        product_promotions = []

    body_data = {
        "cardId": card_id,
        "cartBoGo": False,
        "cartType": "1",
        "channelCode": channel_code,
        "couponCode": coupon_code,
        "couponId": coupon_id,
        "daypartCode": str(daypart_code),
        "hasCard": False,
        "id": f"1-{product_code}",
        "orderMode": order_mode,
        "orderType": order_type,
        "pageSource": page_source,
        "pinId": pin_id,
        "productCode": product_code,
        "productPromotions": product_promotions,
        "storeCode": store_code
    }
    body_str = json.dumps(body_data, separators=(',', ':'))

    headers = build_headers(token, sid=sid, body=body_str, method='POST', path=f'/bff/spc/products/detail/{product_code}')
    url = f'{API_BASE}/bff/spc/products/detail/{product_code}'

    success, data, message = make_request('POST', url, headers, data=body_str, proxies=proxies)

    if success:
        return True, data, "获取商品详情成功"
    else:
        return False, {}, message


# ========== 购物车相关 API ==========

def get_cart(token, sid, store_code, be_code='', order_type=1, daypart_code=None, proxies=None):
    """
    查询购物车

    Args:
        token: 设备 Token
        sid: 会话 SID
        store_code: 店铺编码
        be_code: BE编码
        order_type: 订单类型 (1=堂食, 2=外卖)
        daypart_code: 时段编码 (None=自动获取)
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, cart_data, message)
    """
    # 自动获取时段代码
    if daypart_code is None:
        daypart_code = get_current_daypart_code()

    params = {
        'cartType': '1',
        'channelCode': '03',
        'daypartCode': str(daypart_code),
        'orderType': str(order_type),
        'storeCode': store_code,
        'beCode': be_code,
        'orderMode': '0',
        'pinId': '',
        'pickupTimeType': ''
    }
    headers = build_headers(token, sid=sid, body='', method='GET', path='/bff/cart/carts', query_params=params)
    url = f'{API_BASE}/bff/cart/carts'

    success, data, message = make_request('GET', url, headers, params=params, proxies=proxies)

    if success:
        return True, data, "获取购物车成功"
    else:
        return False, {}, message


def clear_cart(token, sid, store_code, be_code='', order_type=1, daypart_code=None,
               store_name='', channel_code='03', order_mode='0', pin_id='', pickup_time_type='', proxies=None):
    """
    清空购物车 (对应 curl: /bff/cart/carts/empty)

    Args:
        token: 设备 Token
        sid: 会话 SID
        store_code: 店铺编码
        be_code: BE编码
        order_type: 订单类型 (1=堂食, 2=外卖)
        daypart_code: 时段编码 (None=自动获取)
        store_name: 店铺名称
        channel_code: 渠道代码 (默认'03')
        order_mode: 订单模式 (默认'0')
        pin_id: Pin ID
        pickup_time_type: 取餐时间类型
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, message)
    """
    # 自动获取时段代码
    if daypart_code is None:
        daypart_code = get_current_daypart_code()

    # beType: 0=堂食, 1=外卖 (清空购物车curl中用的是0)
    be_type = 0 if order_type == 1 else 1

    body_data = {
        "beCode": be_code,
        "beType": be_type,
        "canReverse": False,
        "cartType": "1",
        "changeAddress": 1,
        "channelCode": channel_code,
        "daypartCode": str(daypart_code),
        "orderMode": order_mode,
        "orderType": order_type,
        "pickupTimeType": pickup_time_type,
        "pinId": pin_id,
        "storeCode": store_code,
        "storeName": store_name,
        "supportGroupMealPromotion": False
    }
    body_str = json.dumps(body_data, separators=(',', ':'))

    headers = build_headers(token, sid=sid, body=body_str, method='PUT', path='/bff/cart/carts/empty')
    url = f'{API_BASE}/bff/cart/carts/empty'

    success, data, message = make_request('PUT', url, headers, data=body_str, proxies=proxies)

    if success:
        return True, data, "清空购物车成功"
    else:
        return False, {}, message


def extract_default_modification(product_detail):
    """
    从产品详情中提取默认的 modification 结构

    Args:
        product_detail: 产品详情数据 (来自 get_product_detail 的返回)

    Returns:
        modification 字典，格式: {"values": [{"code": "xxx", "key": "0-1", "quantity": 1}]}
        如果没有默认规格则返回 None
    """
    modification = product_detail.get('modification', {})
    items = modification.get('items', [])

    if not items:
        return None

    values = []
    for item in items:
        item_values = item.get('values', [])
        for val in item_values:
            if val.get('selectedQuantity', 0) > 0:
                values.append({
                    "code": val.get('code'),
                    "key": val.get('selectedKey'),
                    "quantity": val.get('selectedQuantity')
                })

    if values:
        return {"values": values}
    return None


def add_to_cart(token, sid, store_code, be_code='', product_code='', product_name='', product_image='',
                quantity=1, order_type=1, daypart_code=None, product_type='1', combo_items=None,
                modification=None, suggestion_embedding='',
                store_name='', channel_code='03', order_mode='0', pin_id='', pickup_time_type='',
                card_id='', card_type=0, coupon_code='', coupon_id='', gm_assist_service_code='',
                membership_code='', sequence=-1, animation_id='', promotion_id='', proxies=None):
    """
    添加商品到购物车 (对应 curl: /bff/cart/carts PUT)

    Args:
        token: 设备 Token
        sid: 会话 SID
        store_code: 店铺编码
        be_code: BE编码
        product_code: 商品编码
        product_name: 商品名称
        product_image: 商品图片
        quantity: 数量
        order_type: 订单类型 (1=堂食, 2=外卖)
        daypart_code: 时段编码 (None=自动获取)
        product_type: 商品类型 (1=单品, 7=套餐)
        combo_items: 套餐子项列表 (仅套餐需要)
        modification: 商品规格修改 (如冰度、配料等)
        suggestion_embedding: 推荐嵌入数据
        store_name: 店铺名称
        channel_code: 渠道代码 (默认'03')
        order_mode: 订单模式 (默认'0')
        pin_id: Pin ID
        pickup_time_type: 取餐时间类型
        card_id: 卡片ID
        card_type: 卡片类型
        coupon_code: 优惠券代码
        coupon_id: 优惠券ID
        promotion_id: 促销活动ID（用券必需）。不带这个字段，麦当劳不会把券挂到商品上：
            实测同券码带 promotionId → discountAmount=1160（券后 11.9），不带 → discountAmount=0（按原价 23.5）。
            取值来自 GET /bff/promotion/coupons/v2 里该券模板组的 promotionId（与 coupon_id 对应）。
            留空则完全不下发该字段，行为与改造前一致（不影响原有加购/早餐卡逻辑）。
        gm_assist_service_code: GM助手服务代码
        membership_code: 会员代码
        sequence: 序列号
        animation_id: 动画ID
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, cart_data, message)
    """
    # 自动获取时段代码
    if daypart_code is None:
        daypart_code = get_current_daypart_code()

    # beType: 1=堂食, 2=外卖 (curl中beType为1表示堂食)
    be_type = 1 if order_type == 1 else 2

    # 构建商品数据
    product_data = {
        "animationId": animation_id,
        "cardId": card_id,
        "cardType": card_type,
        "code": product_code,
        "gmAssistServiceCode": gm_assist_service_code,
        "id": f"1-{product_code}",
        "image": product_image,
        "membershipCode": membership_code,
        "name": product_name,
        "quantity": quantity,
        "sequence": sequence,
        "type": product_type
    }
    # 2026-11-26 修：couponCode/couponId 空串不再下发（与 promotionId 同款模式）。
    # 原生抓包（11-25 棒球帽单）products 里根本没有这两个字段——空串疑似导致
    # 麦当劳不挂「限时特权立减5元」促销券（MKTT1795593717851 差 5 元的嫌疑根因）。
    if coupon_code:
        product_data["couponCode"] = coupon_code
    if coupon_id:
        product_data["couponId"] = coupon_id

    # 用券必需：麦当劳只有拿到 promotionId 才会把券挂到商品上（不带 → 按原价结算）。
    # 留空就不下发这个 key，行为与改造前完全一致。
    if promotion_id:
        product_data["promotionId"] = promotion_id

    # 添加规格修改 (modification)
    if modification:
        product_data["modification"] = modification

    # 添加推荐嵌入数据 (suggestionEmbedding)
    if suggestion_embedding:
        product_data["suggestionEmbedding"] = suggestion_embedding

    # 如果是套餐，添加套餐子项
    if combo_items:
        product_data["comboItems"] = combo_items

    body_data = {
        "beCode": be_code,
        "beType": be_type,
        "cartType": "1",
        "channelCode": channel_code,
        "dataSource": 1,
        "daypartCode": str(daypart_code),
        "hasCustomized": False,
        "maxPurchaseQuantity": 999,
        "orderMode": order_mode,
        "orderType": order_type,
        "pickupTimeType": pickup_time_type,
        "pinId": pin_id,
        "products": [product_data],
        "storeCode": store_code,
        "storeName": store_name,
        "supportGroupMealPromotion": False
    }
    body_str = json.dumps(body_data, separators=(',', ':'))

    headers = build_headers(token, sid=sid, body=body_str, method='PUT', path='/bff/cart/carts')
    url = f'{API_BASE}/bff/cart/carts'

    success, data, message = make_request('PUT', url, headers, data=body_str, proxies=proxies)

    if success:
        return True, data, "添加购物车成功"
    else:
        return False, {}, message


# ========== 订单相关 API ==========

def get_order_validation_info(token, sid, store_code, channel_code='03', order_type=1, cart_type=1,
                               daypart_code=None, be_code='', table_id='', date='', time='',
                               pickup_time_type='', pin_id='', order_mode=0, proxies=None):
    """
    获取订单验证信息 (对应 curl: /bff/order/confirmation/validationinfo)
    购物车点击去结算请求1

    Args:
        token: 设备 Token
        sid: 会话 SID
        store_code: 店铺编码
        channel_code: 渠道代码 (默认'03')
        order_type: 订单类型 (1=堂食, 2=外卖)
        cart_type: 购物车类型 (默认1)
        daypart_code: 时段编码 (None=自动获取)
        be_code: BE编码
        table_id: 桌号
        date: 日期
        time: 时间
        pickup_time_type: 取餐时间类型
        pin_id: Pin ID
        order_mode: 订单模式 (默认0)
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, validation_data, message)
    """
    # 自动获取时段代码
    if daypart_code is None:
        daypart_code = get_current_daypart_code()

    params = {
        'storeCode': store_code,
        'channelCode': channel_code,
        'orderType': str(order_type),
        'cartType': str(cart_type),
        'dayPartCode': str(daypart_code),
        'beCode': be_code,
        'tableId': table_id,
        'date': date,
        'time': time,
        'pickupTimeType': pickup_time_type,
        'pinId': pin_id,
        'orderMode': str(order_mode)
    }
    headers = build_headers(token, sid=sid, body='', method='GET', path='/bff/order/confirmation/validationinfo', query_params=params)
    url = f'{API_BASE}/bff/order/confirmation/validationinfo'

    success, data, message = make_request('GET', url, headers, params=params, proxies=proxies)

    if success:
        return True, data, "获取订单验证信息成功"
    else:
        return False, {}, message


def get_order_promotion_info(token, sid, store_code, cart_items, be_type='1', daypart_code=None,
                             order_type='1', eat_type_code='eat-in', tableware_code='no',
                             order_mode='0', pin_id='', real_total_amount='0', proxies=None,
                             menu_card_list=None, use_coupon_list=None, promotion_list=None):
    """
    获取促销/优惠券信息 (对应 curl: /bff/order/confirmation/promotion)
    购物车点击去结算请求2

    Args:
        token: 设备 Token
        sid: 会话 SID
        store_code: 店铺编码
        cart_items: 购物车商品列表
        be_type: BE类型 (1=堂食, 2=外卖)
        daypart_code: 时段编码 (None=自动获取)
        order_type: 订单类型 ('1'=堂食, '2'=外卖)
        eat_type_code: 就餐方式代码 (eat-in=堂食, locker-in=外带)
        tableware_code: 餐具代码 (no=不需要, yes=需要)
        order_mode: 订单模式 (默认'0')
        pin_id: Pin ID
        real_total_amount: 实际总金额
        proxies: 代理字典 {'http': '...', 'https': '...'}
        menu_card_list: 菜单卡信息列表（默认空列表，透传调用方提供的卡信息）

    Returns:
        (success, promotion_data, message)
    """
    # 自动获取时段代码
    if daypart_code is None:
        daypart_code = get_current_daypart_code()

    body_data = {
        "activityOrder": 0,
        "autoMatch": False,
        "beType": be_type,
        "cartItems": cart_items,
        "customerConfirm": False,
        "date": "",
        "dayPartCode": str(daypart_code),
        "driveDuration": -1,
        "driveDurationNew": -1,
        "eatTypeCode": eat_type_code,
        "expectDeliveryDateCode": "",
        "latitude": 0.0,
        "longitude": 0.0,
        "menuCardList": menu_card_list if menu_card_list is not None else [],
        "orderMode": order_mode,
        "orderType": order_type,
        "pinId": pin_id,
        "pinType": 0,
        "realTotalAmount": real_total_amount,
        "simulationTest": 0,
        "skipDtTimeCheck": False,
        "skipPriceChange": False,
        "source": 0,
        "storeCode": store_code,
        "tablewareCode": tableware_code,
        "time": ""
    }
    # 订单级券（如麦金卡 5元到店取餐福利金）：真机在选中券后 promotion/orders 两步
    # 都要原样带 useCouponList + promotionList，否则券不进单（2026-12-18 抓包实证）。
    if use_coupon_list:
        body_data["useCouponList"] = use_coupon_list
    if promotion_list:
        body_data["promotionList"] = promotion_list
    body_str = json.dumps(body_data, separators=(',', ':'))

    headers = build_headers(token, sid=sid, body=body_str, method='POST', path='/bff/order/confirmation/promotion')
    url = f'{API_BASE}/bff/order/confirmation/promotion'

    success, data, message = make_request('POST', url, headers, data=body_str, proxies=proxies)

    if success:
        return True, data, "获取促销信息成功"
    else:
        return False, {}, message


def get_nearest_store_info(token, sid, store_code, latitude, longitude, be_code='', proxies=None):
    """
    获取最近门店信息 (对应 curl: /bff/store/stores/getNearest/{store_code})
    点击去支付时验证门店

    Args:
        token: 设备 Token
        sid: 会话 SID
        store_code: 店铺编码
        latitude: 纬度
        longitude: 经度
        be_code: BE编码
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, store_info, message)
    """
    body_data = {
        "beCode": be_code,
        "latitude": latitude,
        "longitude": longitude
    }
    body_str = json.dumps(body_data, separators=(',', ':'))

    headers = build_headers(token, sid=sid, body=body_str, method='POST', path=f'/bff/store/stores/getNearest/{store_code}')
    url = f'{API_BASE}/bff/store/stores/getNearest/{store_code}'

    success, data, message = make_request('POST', url, headers, data=body_str, proxies=proxies)

    if success:
        return True, data, "获取门店信息成功"
    else:
        return False, {}, message


def submit_order(token, sid, store_code, cart_items, be_type='1', daypart_code=None,
                order_type='1', eat_type_code='eat-in', tableware_code='no',
                order_mode='0', pin_id='', latitude=0.0, longitude=0.0,
                date='', time='', menu_card_list=None, real_total_amount=0,
                sec_verify=None, pin_proxy=None, proxies=None,
                use_coupon_list=None, promotion_list=None):
    """
    提交订单 (对应 curl: /bff/order/orders)
    使用 v5 加密

    Args:
        token: 设备 Token
        sid: 会话 SID
        store_code: 店铺编码
        cart_items: 购物车商品列表
        be_type: BE类型 ('1'=堂食, '2'=外卖)
        daypart_code: 时段编码 (None=自动获取)
        order_type: 订单类型 ('1'=堂食, '2'=外卖)
        eat_type_code: 就餐方式代码 (eat-in=堂食, locker-in=外带)
        tableware_code: 餐具代码 (no=不需要, yes=需要)
        order_mode: 订单模式 (默认'0')
        pin_id: Pin ID
        latitude: 纬度
        longitude: 经度
        date: 预约日期
        time: 预约时间
        menu_card_list: 菜单卡列表
        real_total_amount: 实际总金额
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, order_data, message)
    """
    # 自动获取时段代码
    if daypart_code is None:
        daypart_code = get_current_daypart_code()

    if menu_card_list is None:
        menu_card_list = []

    body_data = {
        "activityOrder": 0,
        "autoMatch": False,
        "beType": be_type,
        "cartItems": cart_items,
        "customerConfirm": False,
        "date": date,
        "dayPartCode": str(daypart_code),
        "driveDuration": -1,
        "driveDurationNew": -1,
        "eatTypeCode": eat_type_code,
        "expectDeliveryDateCode": "",
        "latitude": float(latitude),
        "longitude": float(longitude),
        "menuCardList": menu_card_list,
        "orderMode": order_mode,
        "orderType": order_type,
        "pinId": pin_id,
        "pinType": 0,
        "realTotalAmount": str(real_total_amount),  # 会自动计算
        "simulationTest": 0,
        "skipDtTimeCheck": False,
        "skipPriceChange": False,
        "source": 0,
        "storeCode": store_code,
        "tablewareCode": tableware_code,
        "time": time
    }
    # 订单级券（麦金卡 5 元到店取餐福利金）：真机提单必带 useCouponList + promotionList，
    # 且 realTotalAmount 用勾选券后的金额；不带则券不生效（2026-12-18 抓包实证）。
    if use_coupon_list:
        body_data["useCouponList"] = use_coupon_list
    if promotion_list:
        body_data["promotionList"] = promotion_list
    body_str = json.dumps(body_data, separators=(',', ':'))
    path = '/bff/order/orders'
    url = f'{API_BASE}{path}'

    # 尝试使用 v5 签名（通过 RPC）
    use_v5 = False
    v5_signature = None

    if V5_RPC_AVAILABLE and get_v5_sign_rpc is not None and _active_protocol.get() != 'ios':
        success, signature, msg = get_v5_sign_rpc(path)
        if success:
            use_v5 = True
            v5_signature = signature
            log_info(f"✅ 使用 v5 签名")
        else:
            log_info(f"⚠️  v5 签名获取失败({msg})，降级到 v4")

    # 构建请求头
    if use_v5:
        # v5 签名：不使用 Authorization 和 X-HMAC-DIGEST
        headers = {
            'Content-Type': 'application/json',
            'sv': 'v5',
            'x-mcd-sign': v5_signature,
            'token': token,
            'sid': sid,
            'v': CLIENT_PROFILE.version,
            'p': CLIENT_PROFILE.platform,
            'ct': CLIENT_PROFILE.client_type,
            'language': 'en',
            'x-mcd-gw-v': '1',
            'Date': formatdate(timeval=None, localtime=False, usegmt=True),
            'User-Agent': 'okhttp/4.9.0'
        }
        if sec_verify:
            headers['x-mcd-sec-verify'] = sec_verify
    else:
        # v4 签名（降级）
        headers = build_headers(token, sid=sid, body=body_str, method='POST', path=path)
        if sec_verify:
            headers['x-mcd-sec-verify'] = sec_verify

    success, data, message = make_request('POST', url, headers, data=body_str, proxies=proxies,
                                          keep_data=True)

    if success:
        order_id = data.get('orderId')
        return True, data, f"订单提交成功，订单号: {order_id}"
    else:
        # 失败也要把原始 data 带回去：420 可能在 data.securityContext 里带滑块凭证
        # (punishId / verifySdk / verifyType)，这里丢掉的话就永远判断不了要不要给提单接滑块。
        return False, data or {}, message


def get_member_benefit_spec(token, sid, benefit_id=106, scene=0, proxies=None):
    """
    获取麦金卡(付费会员)开通规格 (GET /bff/myrewards/benefit/detail/spec/{benefit_id})。

    Args:
        token/sid: 鉴权
        benefit_id: 权益/活动 id（麦金卡=106，真机抓包实测）
        scene: 场景，默认 0
        proxies: 代理

    Returns:
        (success, data, message)。data.skuDetails 为各套餐:
        skuId 17690=15天9.9 / 12534=30天19 / 12535=90天39 / 12536=365天118；另含 shopId、openRules 等。
    """
    path = f'/bff/myrewards/benefit/detail/spec/{benefit_id}'
    params = {'scene': str(scene)}
    headers = build_headers(token, sid=sid, body='', method='GET', path=path, query_params=params)
    url = f'{API_BASE}{path}'
    success, data, message = make_request('GET', url, headers, params=params, proxies=proxies)
    if success:
        return True, data, "获取麦金卡规格成功"
    return False, {}, message


def ectrade_order_create(token, sid, mcd_id, sku_id, city_code='310100', shop_id=1,
                         count=1, scene=1, execute_type=1, gift=0, sec_kill=0,
                         pre_commit_no=None, sec_verify=None, proxies=None):
    """
    低层:发一次 /bff/ectrade/order/create,返回【完整响应 json(dict)】。
    - 成功: {"success":true,"data":{"orderId","payId",...}}
    - 需过滑块: {"success":false,"code":420,"data":{"securityContext":{"punishId","verifyType","verifySdk"}}}
      过滑块后重提：sec_verify = base64("{punishId};{verifySdk};{毫秒ts};{rid}")（worker 过滑块拿 rid），
      pin_proxy = 第一次提单的出口代理（http://...， punishId 绑定出口 IP，重提必须同 IP）
    - 设备风控: {"success":false,"code":6000232,"message":"账号环境存在异常"}
    sec_verify: 过滑块后拼的 x-mcd-sec-verify(base64(punishId;verifySdk;ts;rid)),重试时带。
    每次调用自动用新 preCommitNo(未显式传时),符合真机"重试换号"规则。
    """
    if not pre_commit_no:
        pre_commit_no = f"{mcd_id}{int(time.time() * 1000)}"
    body_data = {
        "cityCode": str(city_code),
        "goods": [{"count": int(count), "skuId": int(sku_id)}],
        "preCommitNo": pre_commit_no,
        "shopId": int(shop_id),
        "scene": int(scene),
        "executeType": int(execute_type),
        "gift": int(gift),
        "secKill": int(sec_kill),
    }
    body_str = json.dumps(body_data, separators=(',', ':'))
    path = '/bff/ectrade/order/create'
    headers = build_headers(token, sid=sid, body=body_str, method='POST', path=path)
    if sec_verify:
        headers['x-mcd-sec-verify'] = sec_verify
    url = f'{API_BASE}{path}'
    try:
        return requests.post(url, headers=headers, data=body_str, proxies=proxies,
                             timeout=PROXY_REQUEST_TIMEOUT).json()
    except Exception as e:
        return {'success': False, 'code': -1, 'message': f'请求异常: {str(e)}'}


def create_ectrade_order(token, sid, mcd_id, sku_id, city_code='310100', shop_id=1,
                         count=1, scene=1, execute_type=1, gift=0, sec_kill=0,
                         pre_commit_no=None, sec_verify=None, proxies=None):
    """
    电商下单 / 开通麦金卡 (POST /bff/ectrade/order/create) —— 发【一次】,不自动过滑块。

    开通麦金卡: sku_id 取 get_member_benefit_spec 的套餐(如 17690=15天9.9)。成功返回 orderId/payId,
    再走 get_payment_channels + create_payment 支付。若返回 420(data.securityContext)需过滑块后带
    sec_verify 重试 —— 全自动过滑块的开通走服务端 /api/member/open(见 mcd_server)。

    Returns:
        (success, data, message)。420/风控时 success=False,data 仍带 securityContext,message 带 code。
    """
    r = ectrade_order_create(token, sid, mcd_id, sku_id, city_code=city_code, shop_id=shop_id,
                             count=count, scene=scene, execute_type=execute_type, gift=gift,
                             sec_kill=sec_kill, pre_commit_no=pre_commit_no, sec_verify=sec_verify,
                             proxies=proxies)
    data = r.get('data') or {}
    if r.get('success'):
        return True, data, r.get('message', '麦金卡下单成功')
    return False, data, f"{r.get('code', '')}, {r.get('message', '')}"


def get_payment_channels(token, sid, order_id, pay_id, mcd_id, source=0, shop_id=None, proxies=None):
    """
    获取支付渠道 (对应 curl: /bff/cashier/channels)

    Args:
        token: 设备 Token
        sid: 会话 SID
        order_id: 订单ID
        pay_id: 支付ID
        mcd_id: 麦当劳用户ID (meddyId)
        source: 来源 (普通下单 0；麦金卡/电商 1)
        shop_id: 店铺/活动 shopId(麦金卡=1；传了才带,并附空 lastPayChannel,对齐真机)
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, channels_data, message)
    """
    params = {
        'orderId': order_id,
        'payId': pay_id,
        'mcdId': mcd_id,
        'source': str(source)
    }
    if shop_id is not None and str(shop_id) != '':
        params['shopId'] = str(shop_id)
        params['lastPayChannel'] = ''
    headers = build_headers(token, sid=sid, body='', method='GET', path='/bff/cashier/channels', query_params=params)
    url = f'{API_BASE}/bff/cashier/channels'

    success, data, message = make_request('GET', url, headers, params=params, proxies=proxies)

    if success:
        return True, data, "获取支付渠道成功"
    else:
        return False, {}, message


def create_payment(token, sid, pay_id, pay_channel='ALI', free_pay_flg=False, source=0,
                   order_id=None, shop_id=None, proxies=None):
    """
    创建支付订单 (对应 curl: /bff/cashier/preorder)

    Args:
        token: 设备 Token
        sid: 会话 SID
        pay_id: 支付ID
        pay_channel: 支付渠道 (ALI=支付宝, WX=微信, UNION=银联)
        free_pay_flg: 是否免密支付
        source: 来源 (普通下单 0；麦金卡/电商 1)
        order_id: 订单ID(麦金卡 preorder 需带；传了才加)
        shop_id: 店铺/活动 shopId(麦金卡=1；传了才加,字符串形式对齐真机)
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, payment_data, message)。data.channelPayData 为支付宝/微信拉起参数。
    """
    body_data = {
        "freePayFlg": free_pay_flg,
        "payChannel": pay_channel,
        "payId": pay_id,
        "source": source
    }
    if order_id:
        body_data["orderId"] = order_id
    if shop_id is not None and str(shop_id) != '':
        body_data["shopId"] = str(shop_id)
    body_str = json.dumps(body_data, separators=(',', ':'))

    headers = build_headers(token, sid=sid, body=body_str, method='POST', path='/bff/cashier/preorder')
    url = f'{API_BASE}/bff/cashier/preorder'

    success, data, message = make_request('POST', url, headers, data=body_str, proxies=proxies)

    if success:
        return True, data, "创建支付订单成功"
    else:
        return False, {}, message


def get_order_list(token, sid, cursor='', page_size=10, proxies=None):
    """
    获取账号订单列表 (对应 curl: /bff/order/orders/list)

    Args:
        token: 设备 Token
        sid: 会话 SID
        cursor: 分页游标（空字符串表示第一页）
        page_size: 每页数量（默认10）
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, order_list_data, message)
    """
    body_data = {
        "cursor": cursor,
        "pageSize": page_size
    }
    body_str = json.dumps(body_data, separators=(',', ':'))

    headers = build_headers(token, sid=sid, body=body_str, method='POST', path='/bff/order/orders/list')
    url = f'{API_BASE}/bff/order/orders/list'

    success, data, message = make_request('POST', url, headers, data=body_str, proxies=proxies)

    if success:
        return True, data, "获取订单列表成功"
    else:
        return False, {}, message


def get_order_detail(token, sid, order_id, proxies=None):
    """
    获取订单详情 (对应 curl: /bff/order/orders/{order_id})

    Args:
        token: 设备 Token
        sid: 会话 SID
        order_id: 订单ID
        proxies: 代理字典 {'http': '...', 'https': '...'}

    Returns:
        (success, order_data, message)
    """
    params = {'isShowMLandCover': 'false'}
    headers = build_headers(token, sid=sid, body='', method='GET', path=f'/bff/order/orders/{order_id}', query_params=params)
    url = f'{API_BASE}/bff/order/orders/{order_id}'

    success, data, message = make_request('GET', url, headers, params=params, proxies=proxies)

    if success:
        return True, data, "获取订单详情成功"
    else:
        return False, {}, message


# ==================== App 启动 / 进店 动作（2026-11-24 真机抓包对照新增） ====================
# 背景：真机从打开 APP 到进店有一整套动作（本次抓包 16:42:01–16:42:18），
# 我们此前直接「清车→加购→提单」，行为链上缺了「打开 APP / 进店看车看券」这两段。
# 以下接口全部为只读（device_collect/remind 为上报），失败不阻断下单。

def get_normal_config(token, sid='', proxies=None):
    """GET /bff/common/normal/config —— App 启动拉全局配置（无参数，场景头 500/1002）"""
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/common/normal/config')
    url = f'{API_BASE}/bff/common/normal/config'
    return make_request('GET', url, headers, proxies=proxies)


def get_home_index(token, sid, city_code, store_code, home_version=2, proxies=None):
    """GET /bff/portal/home/index —— 首页（真机必带 cityCode+storeCode+homeVersion=2）"""
    params = {'cityCode': str(city_code), 'storeCode': str(store_code),
              'homeVersion': str(home_version)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/portal/home/index', query_params=params)
    url = f'{API_BASE}/bff/portal/home/index'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_member_portal(token, sid, city_code, proxies=None):
    """GET /bff/member/user/portal/v2 —— 会员信息（体现「登录用户在用」）"""
    params = {'cityCode': str(city_code)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/member/user/portal/v2', query_params=params)
    url = f'{API_BASE}/bff/member/user/portal/v2'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_ab_experiments(token, sid, proxies=None):
    """GET /bff/common/normal/ab/experiments —— AB 实验分组（无参数、无场景头）"""
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/common/normal/ab/experiments')
    url = f'{API_BASE}/bff/common/normal/ab/experiments'
    return make_request('GET', url, headers, proxies=proxies)


def post_remind_login_submit(token, sid, proxies=None):
    """POST /bff/mc/remind/login/submit —— 启动时上报通知/弹窗状态（与登录无关）"""
    body = json.dumps({'noticeStatus': 1, 'noticeStatusChange': 0, 'startupState': 1},
                      separators=(',', ':'))
    headers = build_headers(token, sid=sid, body=body, method='POST',
                            path='/bff/mc/remind/login/submit')
    url = f'{API_BASE}/bff/mc/remind/login/submit'
    return make_request('POST', url, headers, data=body, proxies=proxies)


def post_device_collect(token, sid, city_code, latitude, longitude,
                        um_token='', sys_version='10', proxies=None):
    """POST /bff/member/device/collect —— 设备信息上报。

    真机实测 imei/oaid/mcdToken 三个字段填的都是同一个 token 值（不校验真实性），
    umToken 是友盟设备级 token（同设备固定，非账号级），拿不到真值时可留空。
    """
    body = json.dumps({
        'allowNotice': 1, 'cityCode': str(city_code), 'collectType': 0,
        'imei': token, 'latitude': latitude, 'longitude': longitude,
        'mcdToken': token, 'oaid': token, 'pushType': 2,
        'sysVersion': str(sys_version), 'umToken': um_token or '',
    }, separators=(',', ':'))
    headers = build_headers(token, sid=sid, body=body, method='POST',
                            path='/bff/member/device/collect')
    url = f'{API_BASE}/bff/member/device/collect'
    return make_request('POST', url, headers, data=body, proxies=proxies)


def get_coupons_card(token, sid, store_code, city_code, daypart_code=None,
                     order_type=1, proxies=None):
    """GET /bff/promotion/coupons/card —— 进店看券卡包（真机无场景头）"""
    if daypart_code is None:
        daypart_code = get_current_daypart_code()
    params = {'beCode': '', 'beType': '1', 'cityCode': str(city_code),
              'orderType': str(order_type), 'storeCode': str(store_code),
              'daypartCode': str(daypart_code), 'orderMode': '0',
              'isPromoter': '0', 'themeId': '', 'uniCode': '', 'scene': '3',
              'date': '', 'time': ''}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/promotion/coupons/card', query_params=params)
    url = f'{API_BASE}/bff/promotion/coupons/card'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_spc_frequent(token, sid, store_code, daypart_code=None, order_type=1, proxies=None):
    """GET /bff/spc/frequent —— 常点列表（进店第二批，场景头 101/1009）"""
    if daypart_code is None:
        daypart_code = get_current_daypart_code()
    params = {'storeCode': str(store_code), 'orderType': str(order_type),
              'dayPartCode': str(daypart_code), 'beType': '1',
              'beCode': '', 'orderMode': '0'}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/spc/frequent', query_params=params)
    url = f'{API_BASE}/bff/spc/frequent'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_menu_campaign(token, sid, store_code, daypart_code=None, order_type=1, proxies=None):
    """GET /bff/spc/menu/campaign —— 店内活动（真机无场景头）"""
    if daypart_code is None:
        daypart_code = get_current_daypart_code()
    params = {'beCode': '', 'beType': '1', 'orderType': str(order_type),
              'storeCode': str(store_code), 'dayPartCode': str(daypart_code),
              'orderMode': '0', 'uniCode': '', 'hasStoreAnnounce': '0',
              'date': '', 'time': '', 'pinId': ''}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/spc/menu/campaign', query_params=params)
    url = f'{API_BASE}/bff/spc/menu/campaign'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_store_hottags(token, sid, scene='1', proxies=None):
    """GET /bff/store/stores/hottags —— 门店标签（真机进店带 scene=1，场景头 103/1014）"""
    params = {'scene': str(scene)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/store/stores/hottags', query_params=params)
    url = f'{API_BASE}/bff/store/stores/hottags'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_store_info(token, sid, store_code, be_type='1', order_type=1, proxies=None):
    """GET /bff/store/stores/{storeCode} —— 进店门票（看门店详情）。

    真机参数：beType=1&date=&dayPartCodes=&time=&simulationTest=0（场景头 101/1004）
    """
    params = {'beType': str(be_type), 'date': '', 'dayPartCodes': '',
              'time': '', 'simulationTest': '0'}
    path = f'/bff/store/stores/{store_code}'
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path=path, query_params=params)
    url = f'{API_BASE}{path}'
    return make_request('GET', url, headers, params=params, proxies=proxies)


# ==================== 画像/上报类动作（2026-11-26 真机三阶段抓包对照新增） ====================
# 背景：开卡成功后第二次用优惠下单必撞 701135（「暂无法使用优惠」= 优惠使用资格审查）。
# 对照真机抓包：我们的号画像 = 只有交易动作、零设备行为上报。
# 真机启动必调 mdl×2 / ab / session/refresh / 首页周边，付款后有 badge 勋章上报与
# community 页面动作，全程维持 pulse WebSocket 心跳。以下接口全部失败不阻断下单。

def post_version_mdl(token, sid='', proxies=None):
    """POST /bff/portal/version/mdl —— 启动设备模块清单上报（真机连打 ×2，无场景头）。

    body 为固定模板：11 个模块索引 mi=1..11；响应带 ct/v，无业务价值，纯画像信号。
    """
    body = json.dumps({'audit': False,
                       'rvs': [{'mi': i} for i in range(1, 12)]},
                      separators=(',', ':'))
    headers = build_headers(token, sid=sid, body=body, method='POST',
                            path='/bff/portal/version/mdl')
    url = f'{API_BASE}/bff/portal/version/mdl'
    return make_request('POST', url, headers, data=body, proxies=proxies)


def get_home_orderinfo(token, sid, proxies=None):
    """GET /bff/portal/home/orderinfo —— 首页「我的订单」摘要（场景头 100/1009）"""
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/portal/home/orderinfo',
                            query_params=None)
    url = f'{API_BASE}/bff/portal/home/orderinfo'
    return make_request('GET', url, headers, proxies=proxies)


def get_hot_activity(token, sid, proxies=None):
    """GET /bff/portal/home/hotActivity —— 首页热门活动（真机无场景头）"""
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/portal/home/hotActivity')
    url = f'{API_BASE}/bff/portal/home/hotActivity'
    return make_request('GET', url, headers, proxies=proxies)


# ---- 2026-11-29 启动痕迹补齐：真机启动段另外 14 类接口 ----
# 来源：11-28 后台对照包 mitm 原文（path/query/biz 头/body 全部实测提取），
# 参数与场景头见 BIZ_MAP。全部只读或纯上报，失败不阻断；签名 v4 与其它接口一致。
def get_newcomer_guide(token, sid, city_code, proxies=None):
    """GET /bff/myrewards/home/newcomer/guide —— 新人引导（真机带 cityCode，100/1025）"""
    params = {'cityCode': str(city_code)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/myrewards/home/newcomer/guide', query_params=params)
    url = f'{API_BASE}/bff/myrewards/home/newcomer/guide'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_home_tabbar(token, sid, proxies=None):
    """GET /bff/portal/home/tabBar —— 首页 tab 配置（无参数，100/1025）"""
    headers = build_headers(token, sid=sid, body='', method='GET', path='/bff/portal/home/tabBar')
    url = f'{API_BASE}/bff/portal/home/tabBar'
    return make_request('GET', url, headers, proxies=proxies)


def get_home_splash(token, sid, width=1080, height=1794, proxies=None):
    """GET /bff/portal/home/splash —— 启动闪屏（真机带 width/height，100/1021）"""
    params = {'width': str(width), 'height': str(height)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/portal/home/splash', query_params=params)
    url = f'{API_BASE}/bff/portal/home/splash'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_account_center_base(token, sid, proxies=None):
    """GET /bff/portal/account/center/base —— 账户中心基础信息（无参数，100/1025）"""
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/portal/account/center/base')
    url = f'{API_BASE}/bff/portal/account/center/base'
    return make_request('GET', url, headers, proxies=proxies)


def get_user_widget(token, sid, step_num='', proxies=None):
    """GET /bff/common/widget/UserWidget —— 首页用户组件（真机带空 stepNum，无场景头）"""
    params = {'stepNum': step_num}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/common/widget/UserWidget', query_params=params)
    url = f'{API_BASE}/bff/common/widget/UserWidget'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_version_upgrade(token, sid, proxies=None):
    """GET /bff/portal/version/upgrade —— 版本升级检查（无参数，100/1017）"""
    headers = build_headers(token, sid=sid, body='', method='GET', path='/bff/portal/version/upgrade')
    url = f'{API_BASE}/bff/portal/version/upgrade'
    return make_request('GET', url, headers, proxies=proxies)


def get_bias_grills_collection(token, sid, proxies=None):
    """GET /bff/spc/bias/grills/collection —— 烤炉推荐集合（无参数，无场景头）"""
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/spc/bias/grills/collection')
    url = f'{API_BASE}/bff/spc/bias/grills/collection'
    return make_request('GET', url, headers, proxies=proxies)


def get_home_index_user(token, sid, store_code, proxies=None):
    """GET /bff/portal/home/index/user —— 首页用户态（真机带 storeCode，无场景头）"""
    params = {'storeCode': str(store_code)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/portal/home/index/user', query_params=params)
    url = f'{API_BASE}/bff/portal/home/index/user'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def post_richpop_v2(token, sid, city_code='', store_code='', tid='', proxies=None):
    """POST /bff/portal/richpop/v2 —— 弹窗配置（100/1006）
    真机 body: {"cityCode":"310100","pageIndex":1,"storeCode":"1450745","storeWhitelist":0,"tid":"00003TuN"}
    """
    body = json.dumps({'cityCode': str(city_code), 'pageIndex': 1,
                       'storeCode': str(store_code), 'storeWhitelist': 0,
                       'tid': str(tid)}, separators=(',', ':'))
    headers = build_headers(token, sid=sid, body=body, method='POST', path='/bff/portal/richpop/v2')
    url = f'{API_BASE}/bff/portal/richpop/v2'
    return make_request('POST', url, headers, data=body, proxies=proxies)


def post_app_exclusive(token, sid, city_code='', store_code='', proxies=None):
    """POST /bff/portal/home/app/exclusive —— APP 专属活动（无场景头）
    真机 body: {"cityCode":"310100","simulationTest":0,"storeCode":"1450745"}
    """
    body = json.dumps({'cityCode': str(city_code), 'simulationTest': 0,
                       'storeCode': str(store_code)}, separators=(',', ':'))
    headers = build_headers(token, sid=sid, body=body, method='POST',
                            path='/bff/portal/home/app/exclusive')
    url = f'{API_BASE}/bff/portal/home/app/exclusive'
    return make_request('POST', url, headers, data=body, proxies=proxies)


def get_normal_share(token, sid, proxies=None):
    """GET /bff/common/normal/share —— 分享配置（无参数，100/1012）"""
    headers = build_headers(token, sid=sid, body='', method='GET', path='/bff/common/normal/share')
    url = f'{API_BASE}/bff/common/normal/share'
    return make_request('GET', url, headers, proxies=proxies)


def get_member_portal_v3(token, sid, proxies=None):
    """GET /bff/member/user/portal/v3 —— 会员中心 v3（真机启动段末批，无参数无场景头）"""
    headers = build_headers(token, sid=sid, body='', method='GET', path='/bff/member/user/portal/v3')
    url = f'{API_BASE}/bff/member/user/portal/v3'
    return make_request('GET', url, headers, proxies=proxies)


def get_msg_box_unread(token, sid, proxies=None):
    """GET /mc/api/msg/box/unread —— 消息未读数（100/1018）"""
    headers = build_headers(token, sid=sid, body='', method='GET', path='/mc/api/msg/box/unread')
    url = f'{API_BASE}/mc/api/msg/box/unread'
    return make_request('GET', url, headers, proxies=proxies)


def get_journey_calendar(token, sid, proxies=None):
    """GET /bff/journey/calendar/campaign —— 旅程日历活动（无参数无场景头）"""
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/journey/calendar/campaign')
    url = f'{API_BASE}/bff/journey/calendar/campaign'
    return make_request('GET', url, headers, proxies=proxies)


def get_order_addon(token, sid, store_code, daypart_code=None, be_type=1,
                    order_type=1, proxies=None):
    """GET /bff/order/confirmation/addon —— 结算页加购推荐（真机无场景头，11-26 实测）"""
    params = {'beType': str(be_type), 'orderType': str(order_type),
              'storeCode': str(store_code), 'expectDeliveryTime': '',
              'date': '', 'time': '', 'pickupTimeType': '',
              'dayPartCode': str(daypart_code or get_current_daypart_code())}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/order/confirmation/addon', query_params=params)
    url = f'{API_BASE}/bff/order/confirmation/addon'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def put_order_rightcard(token, sid, store_code, cart_items, daypart_code=None,
                        be_type='1', eat_type_code='eat-in', tableware_code='no',
                        real_total_amount='0', menu_card_list=None,
                        order_type='1', order_mode='0', pin_id='', proxies=None):
    """PUT /bff/order/confirmation/rightcard —— 结算页选卡规格确认（场景头 202/1019）。

    body 与 promotion/orders 同构：cartItems + menuCardList + realTotalAmount。
    menuCardList 真机带 menuMembershipCode/menuMembershipSpecId/productCode 三字段。
    仅随单开卡单调用（已有卡用户结算页无此步）。
    """
    if daypart_code is None:
        daypart_code = get_current_daypart_code()
    body_data = {
        "activityOrder": 0, "autoMatch": False, "beType": be_type,
        "cartItems": cart_items, "customerConfirm": False, "date": "",
        "dayPartCode": str(daypart_code), "driveDuration": -1,
        "driveDurationNew": -1, "eatTypeCode": eat_type_code,
        "expectDeliveryDateCode": "", "latitude": 0.0, "longitude": 0.0,
        "menuCardList": menu_card_list if menu_card_list is not None else [],
        "orderMode": order_mode, "orderType": order_type, "pinId": pin_id,
        "pinType": 0, "realTotalAmount": str(real_total_amount),
        "simulationTest": 0, "skipDtTimeCheck": False, "skipPriceChange": False,
        "source": 0, "storeCode": store_code, "tablewareCode": tableware_code,
        "time": "",
    }
    body = json.dumps(body_data, separators=(',', ':'), ensure_ascii=False)
    headers = build_headers(token, sid=sid, body=body, method='PUT',
                            path='/bff/order/confirmation/rightcard')
    url = f'{API_BASE}/bff/order/confirmation/rightcard'
    return make_request('PUT', url, headers, data=body, proxies=proxies)


def put_order_confirmation_carts(token, sid, store_code, cart_items, daypart_code=None,
                                 be_type='1', eat_type_code='eat-in', tableware_code='no',
                                 real_total_amount='0', menu_card_list=None,
                                 order_type='1', order_mode='0', pin_id='',
                                 use_coupon_list=None, promotion_list=None, proxies=None):
    """PUT /bff/order/confirmation/carts —— 结算页勾选订单级券（2026-12-18 真机抓包）

    真机 flows_261218-1315(1).mitm：
      validationinfo 返回 orderCouponInfo.couponList[0].isSelect=false；
      PUT /bff/order/confirmation/carts 带 useCouponList 选中后，
      返回的 confirmInfo.productPriceInfo.realTotalAmount 从 39.9 变 34.9，
      orderCouponInfo.couponList[0].isSelect=true；
      后续 promotion / orders 两步原样带 useCouponList + promotionList。
    场景头 202/1018（biz_from=1018，与 rightcard 的 1019 不同）。
    """
    if daypart_code is None:
        daypart_code = get_current_daypart_code()
    body_data = {
        "activityOrder": 0, "autoMatch": False, "beType": be_type,
        "cartItems": cart_items, "customerConfirm": False, "date": "",
        "dayPartCode": str(daypart_code), "driveDuration": -1,
        "driveDurationNew": -1, "eatTypeCode": eat_type_code,
        "expectDeliveryDateCode": "", "latitude": 0.0, "longitude": 0.0,
        "menuCardList": menu_card_list if menu_card_list is not None else [],
        "orderMode": order_mode, "orderType": order_type, "pinId": pin_id,
        "pinType": 0, "realTotalAmount": str(real_total_amount),
        "simulationTest": 0, "skipDtTimeCheck": False, "skipPriceChange": False,
        # 真机 2026-12-18 抓包 flows_261218-1315：结算页 confirmation/carts 的
        # source=3（promotion/orders 也是 3）；传 0 会被麦当劳判 701002 参数无效。
        "source": 3, "storeCode": store_code, "tablewareCode": tableware_code,
        "time": "",
    }
    if use_coupon_list:
        body_data["useCouponList"] = use_coupon_list
    if promotion_list:
        body_data["promotionList"] = promotion_list
    body = json.dumps(body_data, separators=(',', ':'), ensure_ascii=False)
    headers = build_headers(token, sid=sid, body=body, method='PUT',
                            path='/bff/order/confirmation/carts')
    url = f'{API_BASE}/bff/order/confirmation/carts'
    return make_request('PUT', url, headers, data=body, proxies=proxies)


def post_badge_order_pop(token, sid, order_id, proxies=None):
    """POST /bff/journey/badge/order/pop —— 付款成功后勋章弹窗上报（真机无场景头）"""
    body = json.dumps({'orderId': str(order_id)}, separators=(',', ':'))
    headers = build_headers(token, sid=sid, body=body, method='POST',
                            path='/bff/journey/badge/order/pop')
    url = f'{API_BASE}/bff/journey/badge/order/pop'
    return make_request('POST', url, headers, data=body, proxies=proxies)


def post_badge_collect(token, sid, material_code_list, proxies=None):
    """POST /bff/journey/badge/collect —— 勋章领取（materialCodeList 取自 order/pop 响应）"""
    body = json.dumps({'materialCodeList': list(material_code_list or [])},
                      separators=(',', ':'))
    headers = build_headers(token, sid=sid, body=body, method='POST',
                            path='/bff/journey/badge/collect')
    url = f'{API_BASE}/bff/journey/badge/collect'
    return make_request('POST', url, headers, data=body, proxies=proxies)


def get_store_community(token, sid, store_code='', proxies=None):
    """GET /bff/store/stores/community?storeCode=… —— 门店社群页（付款后详情轮询伴随，无场景头）"""
    params = {'storeCode': str(store_code or '')}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/store/stores/community', query_params=params)
    url = f'{API_BASE}/bff/store/stores/community'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_loyalty_reward_precalc(token, sid, proxies=None):
    """GET /bff/mc/loyalty/reward/preCalculateReward —— 会员积分预计算（付款后，无场景头）"""
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/mc/loyalty/reward/preCalculateReward')
    url = f'{API_BASE}/bff/mc/loyalty/reward/preCalculateReward'
    return make_request('GET', url, headers, proxies=proxies)


def post_campaign_materials(token, sid, store_code, scene='menu', be_type=1, proxies=None):
    """POST /bff/common/normal/campaign/materials —— 进店营销素材拉取（真机每次进店都调，无场景头）"""
    body = json.dumps({'beType': int(be_type), 'scene': scene,
                       'storeCode': str(store_code)}, separators=(',', ':'))
    headers = build_headers(token, sid=sid, body=body, method='POST',
                            path='/bff/common/normal/campaign/materials')
    url = f'{API_BASE}/bff/common/normal/campaign/materials'
    return make_request('POST', url, headers, data=body, proxies=proxies)


def post_price_calculate_product(token, sid, store_code, product_code, quantity=1,
                                 order_type=1, proxies=None):
    """POST /bff/promotion/price/calculate/product —— 加购前券后价试算（真机每次加购前必调）。

    只读接口：返回 originalPrice/price/estimatePrice，不改购物车与订单状态，
    我们的实际金额判定仍以 validation 为准（此处纯行为链补齐）。
    请求体极简（11-26 真机实测）：products[].promotionInfos 传空 cardId/promotionId。
    场景头 101/1001（BIZ_MAP 已有）。
    """
    body = json.dumps({
        'beCode': '', 'orderType': int(order_type),
        'products': [{'code': str(product_code), 'quantity': int(quantity),
                      'promotionInfos': [{'cardId': '', 'promotionId': ''}]}],
        'storeCode': str(store_code),
    }, separators=(',', ':'))
    headers = build_headers(token, sid=sid, body=body, method='POST',
                            path='/bff/promotion/price/calculate/product')
    url = f'{API_BASE}/bff/promotion/price/calculate/product'
    return make_request('POST', url, headers, data=body, proxies=proxies)


def mimic_launch(token, sid, city_code='', store_code='', lat=None, lng=None,
                 um_token='', profile='order', proxies=None):
    """模仿真机打开 APP 的完整启动动作序列（2026-11-29 统一封装）。

    走通用路由 /api/mcd/mimic_launch：服务端自动注入 token/sid 与【一个】代理，
    全程共用（真机一次打开不会中途换出口 IP）。动作表与 6 批节奏在 mimic_actions
    单一维护；本函数只把「进程内直调 mcd_api」适配成 executor 注入进去。

    参数：
      city_code/store_code/lat/lng/um_token —— 动作所需上下文，缺则对应动作自动跳过
      profile —— 'order'(默认,≈6s) / 'live'(≈15s)
    返回 (success, data, message)，data 为 mimic_actions 的统计 dict。
    """
    import mimic_actions

    # contextvar 不跨线程传播（run_mimic 用 ThreadPoolExecutor 发动作）：
    # 在主线程先捕获当前账号协议，子线程 executor 里重新 set，否则 iOS 账号在
    # 线程池里会掉回安卓签名（全部 401）。空协议时 set('') 等价于默认安卓，无副作用。
    _proto = _active_protocol.get()

    def _executor(label, fn_name, kwargs):
        try:
            set_active_protocol(_proto)
            func = globals().get(fn_name)
            if not func:
                return False, '无此方法:' + fn_name
            ok, _data, msg = func(token, sid, proxies=proxies, **kwargs)
            return bool(ok), (str(msg)[:60] if not ok else '')
        except Exception as e:
            return False, type(e).__name__ + ':' + str(e)[:50]

    ctx = {
        'city_code': city_code, 'store_code': store_code,
        'lat': lat, 'lng': lng, 'um_token': um_token,
    }
    stat = mimic_actions.run_mimic(_executor, ctx, profile=profile)
    ok_n = stat.get('ok', 0)
    total = stat.get('total', 0)
    # 全部动作都没成功（且不是因缺条件全跳过）才算失败 —— 与旧 warmup「失败不阻断」一致，
    # 这里返回 False 仅让调用方记一笔，不会中断下单主流程。
    success = total > 0 and ok_n > 0
    return success, stat, 'mimic %s %d/%d ok, skipped=%d, %.1fs' % (
        profile, ok_n, total, stat.get('skipped', 0), stat.get('elapsed', 0))


# ==================== 查询类接口（2026-12-18 文档 + 真机抓包对照新增） ====================
# 来源：M记查询类接口文档.md + flows_261218-1351 / 1315 / flows_261217-16 原生请求（ct=102）。
# 全部只读，只返回接口原始 data（不做字段裁剪/解析），风格与 get_coupons_card 等一致。
# 场景头由 BIZ_MAP 按 path 自动对齐；个别真机不带场景头的 GET 显式传空。

def get_coupon_book(token, sid, is_promoter=0, order_mode='', scene='3', proxies=None):
    """GET /bff/promotion/coupons/v2 —— 查券包（普通券/充值卡/麦金卡/权益卡，场景头 100, 201 / 1011, 1013）"""
    params = {'isPromoter': str(is_promoter), 'orderMode': str(order_mode), 'scene': str(scene)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/promotion/coupons/v2', query_params=params)
    url = f'{API_BASE}/bff/promotion/coupons/v2'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_coupon_detail(token, sid, coupon_code, coupon_id='', scene='0', proxies=None):
    """GET /bff/promotion/coupons/{couponCode} —— 单张券详情（真机无场景头，query 带 couponId + scene=0）"""
    path = f'/bff/promotion/coupons/{coupon_code}'
    params = {'couponId': str(coupon_id), 'scene': str(scene)}
    headers = build_headers(token, sid=sid, body='', method='GET', path=path, query_params=params)
    url = f'{API_BASE}{path}'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_wallet_balance(token, sid, proxies=None):
    """GET /bff/member/mwallet/balance —— 钱包余额（无参数，场景头 501/1006）"""
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/member/mwallet/balance')
    url = f'{API_BASE}/bff/member/mwallet/balance'
    return make_request('GET', url, headers, proxies=proxies)


def get_msg_box_list(token, sid, page=1, size=10, category='1', proxies=None):
    """GET /mc/api/msg/box/list —— 消息盒子分页（场景头 201/1055）

    category: 1 服务通知 / 2 优惠活动 / 3 积分通知
    """
    params = {'page': str(page), 'size': str(size), 'category': str(category)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/mc/api/msg/box/list', query_params=params)
    url = f'{API_BASE}/mc/api/msg/box/list'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_need_invoice_count(token, sid, page=1, size=10, proxies=None):
    """GET /bff/order/orders/needInvoice —— 可开票订单分页（场景头 201/1083）"""
    params = {'page': str(page), 'size': str(size)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/order/orders/needInvoice', query_params=params)
    url = f'{API_BASE}/bff/order/orders/needInvoice'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_orders_page(token, sid, order_category_id='0', page=1, proxies=None):
    """GET /bff/order/orders?orderCategoryId=0&page=1 —— 订单列表（平铺 list）

    真机该 GET 不带 biz 场景头（与同 path 的 POST 提单 202/1012 不同），这里显式传空覆盖 BIZ_MAP。
    与已有 get_order_list（POST /bff/order/orders/list，cursor 分页）互补。
    """
    params = {'orderCategoryId': str(order_category_id), 'page': str(page)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/order/orders', query_params=params,
                            biz_scenario='', biz_from='')
    url = f'{API_BASE}/bff/order/orders'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_order_category(token, sid, proxies=None):
    """GET /bff/order/orders/category?v=1 —— 订单分类（场景头 202/1002）"""
    params = {'v': '1'}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/order/orders/category', query_params=params)
    url = f'{API_BASE}/bff/order/orders/category'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_orders_invoices(token, sid, page=1, size=10, proxies=None):
    """GET /bff/order/orders/invoices —— 已开票订单分页（场景头 201/1082）"""
    params = {'page': str(page), 'size': str(size)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/order/orders/invoices', query_params=params)
    url = f'{API_BASE}/bff/order/orders/invoices'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_member_portal_info(token, sid, scene=1, proxies=None):
    """GET /bff/member/user/portal/info?scene=1 —— 手机号/meddyId 等账号信息（场景头 201/1029）"""
    params = {'scene': str(scene)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/member/user/portal/info', query_params=params)
    url = f'{API_BASE}/bff/member/user/portal/info'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_user_profile(token, sid, proxies=None):
    """会员档案透传（portal/info）—— 验活 T6 调用的 /api/mcd/get_user_profile 入口。

    2026-12-24 补：验活客户端一直按这个函数名请求，但 mcd_api 里只有
    get_member_portal_info → 通用路由 404（日志「mcd_server 未提供 profile 透传」），
    麦金卡状态一直没回写平台。这里直接转发 portal/info，返回结构保持原样：
      data = {phoneNumber, meddyId, identityName, availablePoints, membershipCode,
              paidMembershipFlag, membershipValidTime, membershipInValidTime, ...}
    """
    return get_member_portal_info(token, sid, scene=1, proxies=proxies)


def get_benefit_introduce_detail(token, sid, benefit_code='106', city_code='', proxies=None):
    """GET /bff/myrewards/benefit/introduce/detail/{benefit_code}?cityCode= —— 会员/O金权益详情。

    2026-12-24 实测（100014 18182902598 广州，有麦金卡）：
      data.mygoldFlag=True；data.userInfo.tagName='麦金卡'；popLayerDesc='2027-01-07到期'；
      descList=['您的麦金卡将于2027-01-07到期','2027-01-07']；
      membershipInValidTime='2027-01-08 00:00:00'（到期日次日 0 点）
    """
    path = f'/bff/myrewards/benefit/introduce/detail/{benefit_code}'
    params = {'cityCode': str(city_code)} if str(city_code or '').strip() else {}
    headers = build_headers(token, sid=sid, body='', method='GET', path=path, query_params=params)
    url = f'{API_BASE}{path}'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def _expire_iso_from_text(text):
    """从文本里抠第一个日期 → 'YYYY-MM-DDT00:00:00+08:00'；没有返回 ''。"""
    m = re.search(r'(\d{4}-\d{2}-\d{2})', str(text or ''))
    if not m:
        return ''
    return f'{m.group(1)}T00:00:00+08:00'


def _store_active_daypart(token, sid, store_code, proxies=None):
    """GET /bff/store/stores/{store_code} → (当前时段 daypartCode, dayparts, msg)。

    2026-12-24 实测：data.dayparts[].daypartFlag 标识当前时段，daypartCode 1=早餐 8=午餐 4=下午茶 5=夜市 6=宵夜。
    """
    path = f'/bff/store/stores/{store_code}'
    headers = build_headers(token, sid=sid, body='', method='GET', path=path, query_params={})
    ok, data, msg = make_request('GET', API_BASE + path, headers, params={}, proxies=proxies)
    if not ok:
        return '', [], msg
    dps = (data or {}).get('dayparts') or []
    active = ''
    for d in dps:
        if d.get('daypartFlag'):
            active = str(d.get('daypartCode') or '')
            break
    return active, dps, msg


def _menu_breakfast_benefit(token, sid, store_code, daypart_code, proxies=None):
    """早餐权益：/bff/promotion/coupons/menu/available 里找「早餐6折起」券及当日可用次数。"""
    params = {
        'beCode': '', 'beType': '1', 'cardId': '', 'couponChannel': 'menu',
        'daypartCode': str(daypart_code), 'storeCode': str(store_code), 'orderType': '1',
    }
    path = '/bff/promotion/coupons/menu/available'
    headers = build_headers(token, sid=sid, body='', method='GET', path=path, query_params=params)
    ok, data, msg = make_request('GET', API_BASE + path, headers, params=params, proxies=proxies)
    out = {'checked': bool(ok), 'available': False, 'title': '', 'count': 0,
           'daypart_code': str(daypart_code)}
    if not ok:
        out['error'] = str(msg)[:120]
        return out
    best = None
    for tab in (data or {}).get('couponTabList') or []:
        for group in tab.get('coupons') or []:
            for c in group.get('coupons') or []:
                title = str(c.get('title') or '').strip()
                if '早餐' in title and '折' in title:
                    try:
                        cnt = int(c.get('currentDayAvailableCount') or 0)
                    except (TypeError, ValueError):
                        cnt = 0
                    if best is None or cnt > best['count']:
                        best = {'title': title, 'count': cnt}
    if best:
        out.update(available=best['count'] > 0, title=best['title'], count=best['count'])
    return out


_CITY_CODE_CACHE = None


def _city_code_by_name(city_name):
    """城市名 → cityCode（city_codes.json，键带「市」；兼容带/不带「市」）。查不到返回 ''。"""
    global _CITY_CODE_CACHE
    name = str(city_name or '').strip()
    if not name:
        return ''
    if _CITY_CODE_CACHE is None:
        _CITY_CODE_CACHE = {}
        try:
            import os
            path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'city_codes.json')
            with open(path, 'r', encoding='utf-8') as f:
                raw = json.load(f)
            for k, v in (raw or {}).items():
                code = str((v or {}).get('code') or '').strip()
                if code:
                    _CITY_CODE_CACHE[k] = code
                    _CITY_CODE_CACHE.setdefault(k.rstrip('市'), code)
        except Exception:
            pass
    return _CITY_CODE_CACHE.get(name) or _CITY_CODE_CACHE.get(name.rstrip('市')) or ''


def get_member_status(token, sid, city_code='', city_name='', store_code='', daypart_code='', proxies=None):
    """会员状态查询（2026-12-24）：麦金卡 + 早餐卡 + 早餐权益 三接口合一。

    1) 麦金卡：/bff/myrewards/benefit/introduce/detail/106?cityCode=
         取 mygoldFlag / userInfo.tagName / popLayerDesc / descList / membershipInValidTime
         （cityCode 必填，缺了会报 765003 权益广告位未配置；失败时回落 portal/info 的
          membershipCode/paidMembershipFlag/membershipInValidTime）
    2) 早餐卡：/bff/promotion/coupons/rightCard/detail/v3?membershipCode=116
         取 data.title / data.period（period 非空且非 '--' = 有卡；末段日期为到期日）
    3) 早餐权益（需 store_code）：/bff/store/stores/{store_code} 取当前时段 daypartFlag →
         /bff/promotion/coupons/menu/available 找「早餐6折起」券与 currentDayAvailableCount

    city_name：城市中文名（如「广州」），没传 city_code 时按 city_codes.json 自动换算。

    返回 data（平台口径字段在前，明细在后）：
      card_type: mcjin / breakfast / both / none
      vip_status: valid / invalid
      vip_expire_at: ISO（两卡取较晚到期；都无卡为 ''）
      mcjin: {has_card, tag_name, expire_at, expire_desc}
      breakfast: {has_card, title, period, expire_at}
      breakfast_benefit: {checked, available, title, count, daypart_code}
      errors: [接口失败说明]
    """
    errors = []
    cc = str(city_code or '').strip() or _city_code_by_name(city_name)
    mcjin = {'has_card': False, 'tag_name': '', 'expire_at': '', 'expire_desc': ''}
    ok1, data1, msg1 = get_benefit_introduce_detail(token, sid, '106', city_code=cc, proxies=proxies)
    if ok1 and isinstance(data1, dict):
        ui = data1.get('userInfo') or {}
        tag = str(ui.get('tagName') or '').strip()
        in_valid = str(ui.get('membershipInValidTime') or '').strip()
        desc_list = ui.get('descList') or []
        desc0 = str(desc_list[0]) if desc_list else ''
        # ⚠️ mygoldFlag 不能单独判断：非麦金账号（积分会员）也返回 True（只是展示入口）
        # 实测 18699115866（早餐卡，积分会员）：mygoldFlag=True / tagName='积分会员' /
        # membershipInValidTime=None / memberFlag=1；麦金号：tagName='麦金卡' / memberFlag=2 / 有到期时间
        try:
            member_flag = int(ui.get('memberFlag') or 0)
        except (TypeError, ValueError):
            member_flag = 0
        has1 = ('麦金' in tag) and (bool(in_valid) or member_flag == 2)
        mcjin.update({
            'has_card': has1,
            'tag_name': tag,
            'expire_at': _expire_iso_from_text(in_valid) if has1 else '',
            'expire_desc': str(ui.get('popLayerDesc') or desc0 or '').strip() if has1 else '',
        })
    else:
        # 回落 portal/info（不需要 cityCode）：membershipCode=106 / paidMembershipFlag=1 / membershipInValidTime
        okp, datap, msgp = get_member_portal_info(token, sid, scene=1, proxies=proxies)
        if okp and isinstance(datap, dict):
            code = str(datap.get('membershipCode') or '').strip()
            paid = str(datap.get('paidMembershipFlag') or '').strip().lower() in ('1', 'true')
            in_valid = str(datap.get('membershipInValidTime') or '').strip()
            has1 = (code == '106' or paid) and (bool(in_valid) or paid)
            mcjin.update({
                'has_card': has1,
                'tag_name': str(datap.get('identityName') or '').strip(),
                'expire_at': _expire_iso_from_text(in_valid) if has1 else '',
                'expire_desc': in_valid if has1 else '',
            })
            ok1 = True
        else:
            errors.append('麦金卡查询失败: ' + str(msg1)[:80] + ' / portal: ' + str(msgp)[:60])

    breakfast = {'has_card': False, 'title': '', 'period': '', 'expire_at': ''}
    ok2, data2, msg2 = get_rightcard_detail(token, sid, membership_code='116', proxies=proxies)
    if ok2 and isinstance(data2, dict):
        period = str(data2.get('period') or '').strip()
        has2 = bool(data2.get('has_card'))
        exp2 = ''
        if has2:
            dates = re.findall(r'\d{4}-\d{2}-\d{2}', period)
            if dates:
                try:
                    exp2 = (datetime.strptime(dates[-1], '%Y-%m-%d') + timedelta(days=1)).strftime('%Y-%m-%dT00:00:00+08:00')
                except ValueError:
                    exp2 = ''
        breakfast.update({
            'has_card': has2,
            'title': str(data2.get('title') or '').strip(),
            'period': period,
            'expire_at': exp2,
        })
    else:
        errors.append('早餐卡查询失败: ' + str(msg2)[:100])

    benefit = {'checked': False, 'available': False, 'title': '', 'count': 0,
               'daypart_code': str(daypart_code or '').strip()}
    if str(store_code or '').strip():
        dp = benefit['daypart_code']
        if not dp:
            active, _dps, _m = _store_active_daypart(token, sid, store_code, proxies=proxies)
            dp = active or get_current_daypart_code()
            benefit['daypart_code'] = dp
        benefit = _menu_breakfast_benefit(token, sid, store_code, dp, proxies=proxies)
        benefit['daypart_code'] = dp

    has_m, has_b = mcjin['has_card'], breakfast['has_card']
    if has_m and has_b:
        card_type = 'both'
    elif has_m:
        card_type = 'mcjin'
    elif has_b:
        card_type = 'breakfast'
    else:
        card_type = 'none'
    expires = [x for x in (mcjin['expire_at'], breakfast['expire_at']) if x]
    out = {
        'card_type': card_type,
        'vip_status': 'valid' if (has_m or has_b) else 'invalid',
        'vip_expire_at': max(expires) if expires else '',
        'mcjin': mcjin,
        'breakfast': breakfast,
        'breakfast_benefit': benefit,
        'errors': errors,
    }
    if not ok1 and not ok2:
        return False, out, '; '.join(errors) or '会员状态查询失败'
    msg = f'card_type={card_type} vip_status={out["vip_status"]} expire={out["vip_expire_at"] or "-"}'
    return True, out, msg


def get_omm_channel(token, sid, store_code, be_code='', latitude='', longitude='',
                    mds_store_code=None, proxies=None):
    """GET /bff/myrewards/api/omm/channel —— 麦金卡/O金会员权益页（无场景头）

    真机样本：beCode=145068802&latitude=31.153754&longitude=121.554937
             &storeCode=1450688&mdsStoreCode=1450688
    mds_store_code 未传时默认与 store_code 相同（抓包中两者一致）。

    麦金卡权益全量在此响应 data 里（真机 2026-12-18 1351 包）：
      - data.userInfo.membershipInValidTime / descList —— 卡有效期（如 2027-01-10 23:59:59）
      - data.benefitIntroduces[] —— 权益列表：benefitId / benefitName / benefitCount /
        relatedBenefits[]（titleName、countText 如今日剩N次、introduce/useDesc 权限详情）
    点进单个权益看剩余次数用 get_benefit_use_detail(benefitId)。
    """
    params = {
        'beCode': str(be_code),
        'latitude': str(latitude),
        'longitude': str(longitude),
        'storeCode': str(store_code),
        'mdsStoreCode': str(store_code if mds_store_code is None else mds_store_code),
    }
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/myrewards/api/omm/channel', query_params=params)
    url = f'{API_BASE}/bff/myrewards/api/omm/channel'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_lottery_point_channel(token, sid, store_code='', style='2', proxies=None):
    """GET /bff/market/lottery/point/channel?style=2&storeCode= —— 积分抽奖频道/可抽次数（无场景头）"""
    params = {'style': str(style), 'storeCode': str(store_code)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/market/lottery/point/channel', query_params=params)
    url = f'{API_BASE}/bff/market/lottery/point/channel'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_lottery_point_prizes(token, sid, store_code='', activity_code='dtx2', style='1',
                             proxies=None):
    """GET /bff/market/lottery/point/prize/list?activityCode=dtx2&style=1&storeCode= —— 抽奖奖品列表（无场景头）"""
    params = {'activityCode': str(activity_code), 'style': str(style),
              'storeCode': str(store_code)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/market/lottery/point/prize/list', query_params=params)
    url = f'{API_BASE}/bff/market/lottery/point/prize/list'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_points_shop_account(token, sid, point_type='0', proxies=None):
    """GET /bff/ecmall/points/shop/account?pointType=0 —— 积分商城账户积分（无场景头）"""
    params = {'pointType': str(point_type)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/ecmall/points/shop/account', query_params=params)
    url = f'{API_BASE}/bff/ecmall/points/shop/account'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_points_mall_credits(token, sid, city_code, proxies=None):
    """GET /bff/ecmall/mallPosition/getPointAndCredits?cityCode= —— 积分商城积分/抵用金（无场景头）"""
    params = {'cityCode': str(city_code)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/ecmall/mallPosition/getPointAndCredits', query_params=params)
    url = f'{API_BASE}/bff/ecmall/mallPosition/getPointAndCredits'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_ecmall_detail(token, sid, spu_id, city_code='', shop_id='1', proxies=None):
    """GET /bff/ecmall/detail/{spuId}?cityCode=&shopId= —— 积分兑换商品详情（场景头 300/1018）"""
    path = f'/bff/ecmall/detail/{spu_id}'
    params = {'cityCode': str(city_code), 'shopId': str(shop_id)}
    headers = build_headers(token, sid=sid, body='', method='GET', path=path, query_params=params)
    url = f'{API_BASE}{path}'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_point_commodity_list(token, sid, city_code, proxies=None):
    """GET /bff/market/pointCommodity/list?cityCode= —— 积分商品列表（无场景头）"""
    params = {'cityCode': str(city_code)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/market/pointCommodity/list', query_params=params)
    url = f'{API_BASE}/bff/market/pointCommodity/list'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_gift_pending_list(token, sid, scene=1, proxies=None):
    """GET /bff/ectrade/gift/pending/list?scene=1 —— 待领取礼品列表（无场景头）"""
    params = {'scene': str(scene)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/ectrade/gift/pending/list', query_params=params)
    url = f'{API_BASE}/bff/ectrade/gift/pending/list'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_ectrade_order_list(token, sid, tab_type=1, proxies=None):
    """GET /bff/ectrade/v2/order/list?tabType=1 —— 电商/权益订单列表（场景头 202/1006）"""
    params = {'tabType': str(tab_type)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/ectrade/v2/order/list', query_params=params)
    url = f'{API_BASE}/bff/ectrade/v2/order/list'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_user_prize_list(token, sid, page_num=1, page_size=20, tab_value='', expired='false',
                        proxies=None):
    """GET /bff/market/user/prize/list —— 用户奖品列表（无场景头）"""
    params = {'pageSize': str(page_size), 'pageNum': str(page_num),
              'tabValue': str(tab_value), 'expired': str(expired)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/market/user/prize/list', query_params=params)
    url = f'{API_BASE}/bff/market/user/prize/list'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_benefit_use_detail(token, sid, benefit_id, store_code='', proxies=None):
    """GET /bff/myrewards/benefit/use/detail/{benefitId}?storeCode= —— 麦金卡单个权益使用详情（无场景头）

    benefitId 取 get_omm_channel 响应 data.benefitIntroduces[].benefitId（如 5元福利金=
    2024102909330100023、9.9元麦咖啡=2024102909301700021、6折早餐=2024102909260900020）。
    响应 data.useDetails[] 为剩余次数（今日可用次数/今日总次数/到店取餐可用次数），
    data.buttons[] 为可用入口（到店取餐/麦乐送/未到使用时间）。
    """
    path = f'/bff/myrewards/benefit/use/detail/{benefit_id}'
    params = {'storeCode': str(store_code)}
    headers = build_headers(token, sid=sid, body='', method='GET', path=path, query_params=params)
    url = f'{API_BASE}{path}'
    return make_request('GET', url, headers, params=params, proxies=proxies)


# ==================== 查询/领券类接口（2026-12-21 抓包 flows_261221-1005 新增） ====================
# 来源：flows_261221-1005.mitm（首页弹窗麦麦省 → H5 活动页查可领券 → 领券 → 加购下单 → 取消）。
# 原生查询接口只返回接口原始 data；领券两个接口走 H5 web 签名（见 build_web_headers）。

# ---- 原生查询（ct=102，native 签名）----

def get_coupon_products(token, sid, store_code, coupon_code, coupon_id='', promotion_id='',
                        daypart_codes=None, channel_code='03', order_type=1, order_mode='0',
                        be_code='', pickup_time_type='', proxies=None):
    """GET /bff/promotion/coupons/products —— 查某张券可兑换的商品与券后价（场景头 101/1012）

    真机样本：daypartCodes=1&storeCode=1450688&channelCode=03&orderType=1&orderMode=0&beCode=
             &couponCode=MCD61R00UF6309F56U600&couponId=264B97DB...&promotionId=112023002&pickupTimeType=
    响应 data.productList[]：productCode/productName/priceInfo.discountPrice(券后价,分)/eatInPrice(原价,分)。
    couponCode / couponId / promotionId 从券包（get_coupon_book / get_available_coupons）里取。
    """
    if daypart_codes is None:
        daypart_codes = get_current_daypart_code()
    params = {
        'daypartCodes': str(daypart_codes),
        'storeCode': str(store_code),
        'channelCode': str(channel_code),
        'orderType': str(order_type),
        'orderMode': str(order_mode),
        'beCode': str(be_code),
        'couponCode': str(coupon_code),
        'couponId': str(coupon_id),
        'promotionId': str(promotion_id),
        'pickupTimeType': str(pickup_time_type),
    }
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/promotion/coupons/products', query_params=params)
    url = f'{API_BASE}/bff/promotion/coupons/products'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_pin_inprogress(token, sid, proxies=None):
    """GET /bff/order/pin/inprogress —— 进行中的拼单（无参数，无场景头）"""
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/order/pin/inprogress')
    url = f'{API_BASE}/bff/order/pin/inprogress'
    return make_request('GET', url, headers, proxies=proxies)


def get_ectrade_exchange_latest(token, sid, scene=1, proxies=None):
    """GET /bff/ectrade/order/exchangeRecord/latest?scene=1 —— 商城最新兑换记录（无场景头）"""
    params = {'scene': str(scene)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/ectrade/order/exchangeRecord/latest', query_params=params)
    url = f'{API_BASE}/bff/ectrade/order/exchangeRecord/latest'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_ecmall_aggregation_spu(token, sid, city_code, proxies=None):
    """GET /bff/ecmall/aggregation/spu/list?cityCode= —— 积分商城聚合推荐商品（无场景头）"""
    params = {'cityCode': str(city_code)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/ecmall/aggregation/spu/list', query_params=params)
    url = f'{API_BASE}/bff/ecmall/aggregation/spu/list'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_ecmall_groupbuy(token, sid, city_code, proxies=None):
    """GET /bff/ecmall/mallPosition/getGroupBuy?cityCode= —— 积分商城拼团/活动楼层（无场景头）"""
    params = {'cityCode': str(city_code)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/ecmall/mallPosition/getGroupBuy', query_params=params)
    url = f'{API_BASE}/bff/ecmall/mallPosition/getGroupBuy'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_ecmall_feeds(token, sid, city_code, proxies=None):
    """GET /bff/ecmall/v2/feeds?cityCode= —— 积分商城商品流（无场景头）"""
    params = {'cityCode': str(city_code)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/ecmall/v2/feeds', query_params=params)
    url = f'{API_BASE}/bff/ecmall/v2/feeds'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_ecmall_welfare(token, sid, city_code, proxies=None):
    """GET /bff/ecmall/mallPosition/getWelfare?cityCode= —— 积分商城福利专区（无场景头）"""
    params = {'cityCode': str(city_code)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/ecmall/mallPosition/getWelfare', query_params=params)
    url = f'{API_BASE}/bff/ecmall/mallPosition/getWelfare'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_nearby_menu_stores(token, sid, latitude, longitude, be_type='2', order_type=2,
                           proxies=None):
    """GET /bff/store/menu/nearby/stores —— 点餐页附近门店（无场景头）

    真机样本：latitude=31.153754&longitude=121.554936&beType=2&orderType=2
    """
    params = {'latitude': str(latitude), 'longitude': str(longitude),
              'beType': str(be_type), 'orderType': str(order_type)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/store/menu/nearby/stores', query_params=params)
    url = f'{API_BASE}/bff/store/menu/nearby/stores'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_lottery_point_carousel(token, sid, activity_code='dtx2', proxies=None):
    """GET /bff/market/lottery/point/slot/carousel/{activityCode}?activityCode= —— 抽奖中奖轮播（无场景头）

    真机样本：activityCode=dtx2 / 269t，路径和 query 都带 activityCode。
    """
    path = f'/bff/market/lottery/point/slot/carousel/{activity_code}'
    params = {'activityCode': str(activity_code)}
    headers = build_headers(token, sid=sid, body='', method='GET', path=path, query_params=params)
    url = f'{API_BASE}{path}'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_ecmall_detail_spec(token, sid, spu_id, shop_id='1', proxies=None):
    """GET /bff/ecmall/detail/spec/{spuId}?shopId= —— 积分商城商品规格/SKU 映射（场景头 300/1019）

    真机样本：/bff/ecmall/detail/spec/18526?shopId=1（早餐卡：月卡 skuId=19304 11.9、双月卡 19.8）
    响应 data.spec[] 规格项、data.mapping[] 各规格组合对应 skuId/price/stock。
    """
    path = f'/bff/ecmall/detail/spec/{spu_id}'
    params = {'shopId': str(shop_id)}
    headers = build_headers(token, sid=sid, body='', method='GET', path=path, query_params=params)
    url = f'{API_BASE}{path}'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def post_ecmall_gift_card_packages(token, sid, spu_ids, proxies=None):
    """POST /bff/ecmall/gift/card/packages —— 礼品卡/礼品券包装（无场景头）

    真机 body：{"spuIds":[18526]}（18526=早餐卡）；响应 data[] 为可选礼品封面/祝福语方案。
    spu_ids 可传单个 int/str 或列表。
    """
    if isinstance(spu_ids, (str, int)):
        spu_ids = [spu_ids]
    body_str = json.dumps({'spuIds': list(spu_ids)}, separators=(',', ':'))
    headers = build_headers(token, sid=sid, body=body_str, method='POST',
                            path='/bff/ecmall/gift/card/packages')
    url = f'{API_BASE}/bff/ecmall/gift/card/packages'
    return make_request('POST', url, headers, data=body_str, proxies=proxies)


def post_ectrade_settle_detail(token, sid, city_code, skus, shop_id='1', scene=1,
                               spu_main_image='', myl_version=2, proxies=None):
    """POST /bff/ectrade/settle/detail —— 积分商城下单前结算（场景头 300/''）

    真机 body：{"cityCode":"310100","scene":1,"shopId":"1",
               "skus":[{"spuId":18526,"skuId":19304,"count":1}],
               "spuMainImage":"https://...","mylVersion":2}
    响应 data.detail 含 preCommitNo（下单用）与 goodsDetail 金额明细。
    skus 传 [{'spuId':..,'skuId':..,'count':1}, ...]。
    """
    body_data = {
        'cityCode': str(city_code),
        'scene': scene,
        'shopId': str(shop_id),
        'skus': skus,
        'spuMainImage': str(spu_main_image),
        'mylVersion': myl_version,
    }
    body_str = json.dumps(body_data, ensure_ascii=False, separators=(',', ':'))
    headers = build_headers(token, sid=sid, body=body_str, method='POST',
                            path='/bff/ectrade/settle/detail')
    url = f'{API_BASE}/bff/ectrade/settle/detail'
    return make_request('POST', url, headers, data=body_str, proxies=proxies)


def get_ectrade_order_detail(token, sid, order_id, proxies=None):
    """GET /bff/ectrade/order/detail?orderId= —— 积分商城订单详情（场景头 300/''）

    真机样本：orderId=ECS1230668066521817088（响应含 orderStatus/leftPaySecond/goods[]）。
    """
    params = {'orderId': str(order_id)}
    headers = build_headers(token, sid=sid, body='', method='GET',
                            path='/bff/ectrade/order/detail', query_params=params)
    url = f'{API_BASE}/bff/ectrade/order/detail'
    return make_request('GET', url, headers, params=params, proxies=proxies)


def get_order_cancellation(token, sid, order_id, proxies=None):
    """GET /bff/order/orders/{id}/cancellation —— 取订单取消原因列表（场景头 202/1003）

    响应 data.applyResult + data.cancelReasonList[]（code/reason/needRemark）。
    """
    path = f'/bff/order/orders/{order_id}/cancellation'
    headers = build_headers(token, sid=sid, body='', method='GET', path=path)
    url = f'{API_BASE}{path}'
    return make_request('GET', url, headers, proxies=proxies)


def cancel_order(token, sid, order_id, cancel_reason_code='2', proxies=None):
    """PUT /bff/order/orders/{id}/cancellation —— 取消订单（场景头 202/1033）

    真机 body：{"cancelReasonCode":"2"}（2=重复下单，原因码见 get_order_cancellation）。
    与同 path 的 GET(202/1003) 场景头不同，这里显式传 202/1033 覆盖 BIZ_MAP。
    """
    path = f'/bff/order/orders/{order_id}/cancellation'
    body_str = json.dumps({'cancelReasonCode': str(cancel_reason_code)}, separators=(',', ':'))
    headers = build_headers(token, sid=sid, body=body_str, method='PUT', path=path,
                            biz_scenario='202', biz_from='1033')
    url = f'{API_BASE}{path}'
    return make_request('PUT', url, headers, data=body_str, proxies=proxies)


# ---- 领券（H5 web 签名，活动页 cdn.mcd.cn/cms/pages/memberdayAPP.html）----

# ---- 数美 SMVdataSDK（H5 web vdata）纯 Python 复刻 ----
# 来源：活动页 cdn.mcd.cn/cms/pages/memberdayAPP.html 内联
#   window.SMVdataSDK.init({publicKey:"MIGf..."})  +  img.mcd.cn/gallery/43238eb2fdb48bee.js（SDK 本体）
# 2026-12-21 逐字节对齐验证：同一 uuid/事件序列下 Python 输出与 Node 执行原 SDK 的 data 完全一致。
#   init: uuid = JS Math.random 版 v4；priId = md5(uuid)[:16]；ep = JSEncrypt.encryptLong(uuid)
#   getVdata: data = hex(AES-128-CBC(ZeroPadding)(btoa(String(pako.gzip(JSON.stringify(events))))))
#             key = priId(utf8)，iv = '0102030405060708'（注意 String(Uint8Array) 是逗号分隔十进制字节串）
WEB_VDATA_PUBLIC_KEY = (
    'MIGfMA0GCSqGSIb3DQEBAQUAA4GNADCBiQKBgQCAlw8ebprQJZ+ZrO7cZ+uoOH6n3sC1ZY2E1vqipxLrOrEGFFWFvymy'
    'hmiD4jlNmI0eZsIxO/NJDhTLn35qHyGAT7VFn+lD2Qnjd3gu8Y0av1trny7DeMEAyyEZPT/JJSN1BLaLGERbYGOwD5'
    'ujqqoB1hWbRuT41FoIl9KXfGAm4wIDAQAB'
)
WEB_VDATA_VERSION = '1.0.0'
WEB_VDATA_AES_IV = b'0102030405060708'


def _js_uuid_v4():
    """复刻 SDK 的 uuid 生成：'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, Math.random)"""
    hex_chars = '0123456789abcdef'
    out = []
    for ch in 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx':
        if ch == 'x':
            out.append(hex_chars[random.randint(0, 15)])
        elif ch == 'y':
            out.append(hex_chars[(random.randint(0, 15) & 0x3) | 0x8])
        else:
            out.append(ch)
    return ''.join(out)


def _rsa_encrypt_long_jsencrypt(text, public_key_b64):
    """复刻 JSEncrypt.encryptLong：RSAES-PKCS1-v1_5，超长分段（每段 key_bytes-11）后各段 base64 拼接。"""
    key = RSA.import_key(base64.b64decode(public_key_b64))
    cipher = PKCS1_v1_5.new(key)
    chunk_size = key.size_in_bytes() - 11
    return ''.join(
        base64.b64encode(cipher.encrypt(text[i:i + chunk_size].encode('utf-8'))).decode('ascii')
        for i in range(0, len(text), chunk_size)
    )


def _web_vdata_touch_event(event_type, timestamp, x, y, url, seq,
                           radius_x=1.0, radius_y=1.0, force=1.0):
    """单条 touch 事件（字段与顺序对齐 SMVdataSDK._0x48ad12 采集的对象）。"""
    return {
        'event': event_type,
        'timestamp': timestamp,
        'url': url,
        'screenX': x,
        'screenY': y,
        'clientX': x,
        'clientY': y,
        'pageX': x,
        'pageY': y,
        'identifier': 0,
        'radiusX': radius_x,
        'radiusY': radius_y,
        'rotationAngle': 0,
        'target': {},
        'force': force,
        'seq': seq,
    }


def _build_web_vdata_events(url=WEB_REFERER, screen=(360, 800), now_ms=None):
    """构造一次移动端 WebView 点击「领取」按钮的 touch 轨迹（touchstart → touchmove×N → touchend）。

    SDK 只监听 touchstart/touchmove/touchend 与 mousedown/mouseup（无 mousemove），
    真实 WebView 点击按钮时 click 回调里 getVdata() 前已产生 touchstart/touchend 记录。
    """
    now = int(time.time() * 1000) if now_ms is None else int(now_ms)
    sw, sh = screen
    x = random.randint(int(sw * 0.35), int(sw * 0.65))
    y = random.randint(int(sh * 0.45), int(sh * 0.65))
    rx = round(random.uniform(2.0, 6.0), 1)
    ry = round(random.uniform(2.0, 6.0), 1)
    force = round(random.uniform(0.6, 1.0), 2)

    ts = now - random.randint(300, 600)
    events = [_web_vdata_touch_event('touchstart', ts, x, y, url, 0, rx, ry, force)]
    seq = 1
    for _ in range(random.randint(1, 3)):
        ts += random.randint(16, 60)
        x += random.randint(-3, 3)
        y += random.randint(-3, 3)
        events.append(_web_vdata_touch_event('touchmove', ts, x, y, url, seq, rx, ry, force))
        seq += 1
    ts += random.randint(30, 120)
    events.append(_web_vdata_touch_event('touchend', ts, x, y, url, seq, rx, ry, force))
    return events


def _encode_web_vdata_data(pri_id, events):
    """复刻 SMVdataSDK._0x275db4：events → JSON → pako.gzip → btoa(String(bytes)) → AES-CBC → hex。"""
    payload = json.dumps(events, ensure_ascii=False, separators=(',', ':'))
    compressor = zlib.compressobj(6, zlib.DEFLATED, 31)
    gz = bytearray(compressor.compress(payload.encode('utf-8')) + compressor.flush())
    # 对齐 pako.gzip 固定头（XFL=0, OS=3），deflate 流本身与 zlib level 6 一致
    gz[8] = 0x00
    gz[9] = 0x03
    # JS 里 String(Uint8Array) 得到逗号分隔的十进制字节串，btoa 对它做 base64
    byte_str = ','.join(str(b) for b in gz)
    b64 = base64.b64encode(byte_str.encode('ascii')).decode('ascii')
    # CryptoJS ZeroPadding：补 0 到 16 字节倍数，恰好对齐时不补整块
    padded = b64 + '\x00' * ((-len(b64)) % 16)
    cipher = AES.new(pri_id.encode('ascii'), AES.MODE_CBC, WEB_VDATA_AES_IV)
    return cipher.encrypt(padded.encode('ascii')).hex()


def get_web_vdata(sid='', token='', d='', proxies=None, events=None):
    """生成 H5 领券接口所需的 web vdata（纯 Python 复刻数美 SMVdataSDK.getVdata()）。

    领券 POST /bff/member/coupon/bind 的 body 必须带 vdata（抓包 flows_261221-1005 #146）：
      {"type": "web", "ep": "<172字符 RSA 密文>", "version": "1.0.0", "data": "<hex>"}
    ep：页面加载时 SMVdataSDK.init({publicKey}) 用 RSA PKCS1v15 加密随机 uuid（每次 init 换新）；
    data：hex(AES-128-CBC(key=md5(uuid)[:16], iv='0102030405060708', ZeroPadding)(
          base64(','.join(十进制字节 of gzip(JSON.stringify(touch_events))))))，
          每次 getVdata() 后事件数组清空，但同一页面会话 ep 不变。

    本实现每次调用生成一套新的 uuid/ep（等价于新开一次活动页），并模拟一次点击领券按钮的
    touch 轨迹；服务端解密 ep 得 uuid → 取 md5 前 16 位作 key 解 data → 拿到事件列表。
    与浏览器原 SDK 的编码链已逐字节验证一致；sid/token/d/proxies 仅为保持调用签名统一，
    SMVdataSDK 本身不依赖登录态与设备 d。注意：本函数返回 dict|None，不是 (success,data,msg)
    三元组，不能直接走 mcd_server 通用路由 /api/mcd/get_web_vdata（由 bind_coupons 内部调用）。

    Args:
        events: 可选，自定义事件列表（如需要复现鼠标 mousedown/mouseup 轨迹）；默认生成 touch 轨迹。
    Returns:
        dict | None: {'type': 'web', 'ep': ..., 'version': '1.0.0', 'data': ...}；失败返回 None
    """
    try:
        pri_uuid = _js_uuid_v4()
        pri_id = hashlib.md5(pri_uuid.encode('utf-8')).hexdigest()[:16]
        ep = _rsa_encrypt_long_jsencrypt(pri_uuid, WEB_VDATA_PUBLIC_KEY)
        if not ep:
            return None
        if events is None:
            events = _build_web_vdata_events()
        data = _encode_web_vdata_data(pri_id, events)
        return {'type': 'web', 'ep': ep, 'version': WEB_VDATA_VERSION, 'data': data}
    except Exception as e:
        log_info(f'[get_web_vdata] 生成 web vdata 失败: {e}')
        return None


def get_claimable_coupons(token, sid, page_id='4R4AQAPr', city_code='310100',
                          put_channel='03', current_channel='03', d='', proxies=None):
    """GET /bff/member/page/coupon/customer/getable —— 查活动页可领券（H5 web 签名，无场景头）

    2026-12-21 抓包 flows_261221-1005 #115：
      query: putChannel=03&pageId=4R4AQAPr&cityCode=310100&sid=...&currentChannel=03
      头：ct=10 / v=1.5.0.1 / language=zh / hct=102 / hv=7.0.45.1 / token 空，
          sid 同时在 query 与 header；d 复用 native 设备 d（未传则取当前请求上下文 d）。
    响应 data.total、data.oneClickActionText（一键领取/已领取）、data.groups[].modules[].coupons[]
    （couponId/couponCode/status/statusCalendarText/label/validateStartTime/validateEndTime 等；
      status=1 可领取，status=2 已领取）。
    token 参数仅为与服务端通用路由统一签名保留，web 请求头里 token 为空。
    """
    params = {
        'putChannel': str(put_channel),
        'pageId': str(page_id),
        'cityCode': str(city_code),
        'sid': sid,
        'currentChannel': str(current_channel),
    }
    headers = build_web_headers(sid=sid, body='', method='GET', d=d,
                                path='/bff/member/page/coupon/customer/getable',
                                query_params=params)
    url = f'{API_BASE}/bff/member/page/coupon/customer/getable'
    return make_request('GET', url, headers, params=params, proxies=proxies)


NEW_RECEIVE_PATH = '/bff/market/app/gift/newReceive'
NEW_RECEIVE_ORIGIN = 'https://api2.mcd.cn'
NEW_RECEIVE_URL = NEW_RECEIVE_ORIGIN + NEW_RECEIVE_PATH
GHEAD_URL = os.environ.get('MCD_GHEAD_URL', 'http://103.107.191.173:8090/ghead')
NEW_RECEIVE_AK = 'V7L8wndqDpesBcUQ6Jaq'
NEW_RECEIVE_SK = 'YQFV2DEw3MRPD2gh9sPj94dMRH3fyoTvQzGee9p6'
NEW_RECEIVE_SIGNED_HEADERS = ['ct', 'language', 'sid', 'sv', 'token', 'v', 'x-mcd-gw-v']


def _build_ghead_headers(body_obj, token, sid, d, sec_verify='', url=NEW_RECEIVE_URL):
    """V44.3 web 版：把 body 交给 ghead:8090 生成整组签名头（含 authorization/x-hmac-digest/d）。
    返回 headers dict；失败返回 None（调用方回退本地 build_web_headers）。
    """
    try:
        payload = {
            'url': url,
            'method': 'post',
            'data': body_obj,
            'header': {
                'language': 'zh', 'ct': '10', 'v': '1.5.0.0',
                'token': token or '', 'sid': sid or '', 'd': d or '', 'sv': 'v4',
            },
        }
        r = requests.post(GHEAD_URL, json=payload, timeout=15)
        r.raise_for_status()
        j = r.json() or {}
        gh = j.get('headers') if isinstance(j, dict) else None
        if str(j.get('status') or '').lower() != 'success' or not isinstance(gh, dict):
            log_info(f'[ghead] 返回异常: {str(j)[:180]}')
            return None
        headers = dict(gh)
        # ghead 返回 authorization/x-hmac-digest/d/x-mcd-gw-v/ct/language/sid/sv/token/v
        headers.update({
            'Host': 'api2.mcd.cn' if 'api2.mcd.cn' in url else 'api.mcd.cn',
            'Content-Type': 'application/json;charset=utf-8',
            'Accept': 'application/json, text/plain, */*',
            'Accept-Language': 'zh-cn',
            'Origin': 'https://cdn.mcd.cn',
            'Referer': 'https://cdn.mcd.cn/cms/pages/newcustomer.html?envH=r1' if 'api2.mcd.cn' in url else WEB_REFERER,
            'User-Agent': CLIENT_PROFILE.user_agent,
        })
        if sec_verify:
            headers['x-mcd-sec-verify'] = sec_verify
        return headers
    except Exception as e:
        log_info(f'[ghead] 调用失败，回退本地签名: {e}')
        return None


def _build_new_receive_headers(sid, token, body_str, d, claim_api='new_receive', sec_verify=''):
    """构造 api2 newReceive 请求头：复用已验证可用的 H5 web 签名（与 getable/coupon bind 同一套）。"""
    headers = build_web_headers(sid=sid, body=body_str, method='POST', d=d,
                                path=NEW_RECEIVE_PATH, sec_verify=sec_verify)
    headers['Host'] = 'api2.mcd.cn'
    headers['Referer'] = 'https://cdn.mcd.cn/cms/pages/newcustomer.html?envH=r1'
    return headers


def _bind_new_receive_impl(token, sid, coupons, page_id='', city_code='',
                           channel_code='03', claim_api='new_receive', vdata=None,
                           sec_verify='', d='', proxies=None, device_token='', mcd_token=''):
    """POST api2 /bff/market/app/gift/newReceive —— 新人券 / 老号新人券。"""
    old = str(claim_api or '').strip().lower() == 'new_receive_old'
    normalized = []
    for c in coupons or []:
        if isinstance(c, dict):
            cid = str(c.get('couponId', ''))
            qty = int(c.get('receiveQuantity', 1))
        else:
            cid, qty = str(c), 1
        if not cid:
            continue
        item = {'couponId': cid, 'receiveQuantity': qty}
        if old:
            item['newUserFlag'] = 0
        normalized.append(item)
    if not normalized:
        return False, None, '没有可领取的券 ID'

    if vdata is None:
        try:
            vdata = get_web_vdata(sid=sid, token=token, d=d, proxies=proxies)
        except Exception:
            vdata = None

    did = str(device_token or '').strip()
    if not did:
        ds = str(d or '').strip()
        did = ds[1:] if (ds.startswith('B') and len(ds) >= 20) else (ds or str(token or ''))
    mtok = str(mcd_token or token or '')
    body_data = {
        'channelCode': str(channel_code or '03'),
        'coupons': normalized,
        'pageId': str(page_id),
        'deviceToken': did,
        'mcdToken': mtok,
        'moduleType': -1 if old else 0,
    }
    if old:
        body_data['cityCode'] = str(city_code)
    if vdata:
        body_data['vdata'] = vdata
    body_str = json.dumps(body_data, ensure_ascii=True, separators=(',', ':'))

    # V44.3：newReceive 优先走 ghead:8090 生成签名头（整组 authorization/digest）；失败回退本地 web 签名
    headers = _build_ghead_headers(body_data, token=token, sid=sid, d=d,
                                   sec_verify=sec_verify, url=NEW_RECEIVE_URL)
    if headers is None:
        headers = _build_new_receive_headers(
            sid=sid, token=token, body_str=body_str, d=d, claim_api=claim_api, sec_verify=sec_verify)
    if headers is None:
        return False, None, 'newReceive 签名失败'
    ok, data, msg = make_request('POST', NEW_RECEIVE_URL, headers, data=body_str,
                                 proxies=proxies, keep_data=True)
    if ok and isinstance(data, dict) and 'flag' in data:
        try:
            flag = int(data.get('flag'))
        except Exception:
            flag = None
        if flag == 0:
            # newReceive 成功只回 {flag:0}，补一份逐券结构供上层统一解析
            out = dict(data)
            if not out.get('coupons'):
                out['coupons'] = [
                    {'couponId': it['couponId'], 'result': '1', 'msg': '',
                     'campaignName': '', 'couponCodes': [1]}
                    for it in normalized
                ]
            return True, out, msg
        return False, data, f'newReceive 未领取成功（flag={data.get("flag")}）'
    return ok, data, msg


def bind_coupons(token, sid, coupons, page_id='4R4AQAPr', city_code='310100',
                 channel_code='03', current_channel='03', vdata=None, sec_verify='',
                 d='', proxies=None, claim_api='', device_token='', mcd_token=''):
    """POST 领券：默认 /bff/member/coupon/bind；claim_api=new_receive/new_receive_old 走 api2 newReceive。"""
    api_kind = str(claim_api or '').strip().lower()
    if api_kind in ('new_receive', 'new_receive_old'):
        return _bind_new_receive_impl(
            token=token, sid=sid, coupons=coupons, page_id=page_id, city_code=city_code,
            channel_code=channel_code, claim_api=api_kind, vdata=vdata,
            sec_verify=sec_verify, d=d, proxies=proxies,
            device_token=device_token, mcd_token=mcd_token)

    normalized = []
    for c in coupons or []:
        if isinstance(c, dict):
            item = {'couponId': str(c.get('couponId', '')), 'bizId': str(c.get('bizId', '')),
                    'receiveQuantity': int(c.get('receiveQuantity', 1)),
                    'newUserFlag': int(c.get('newUserFlag', 0))}
        else:
            item = {'couponId': str(c), 'bizId': '', 'receiveQuantity': 1, 'newUserFlag': 0}
        normalized.append(item)

    if vdata is None:
        try:
            vdata = get_web_vdata(sid=sid, token=token, d=d, proxies=proxies)
        except Exception:
            vdata = None

    body_data = {
        'channelCode': str(channel_code),
        'coupons': normalized,
        'pageId': str(page_id),
        'cityCode': str(city_code),
        'currentChannel': str(current_channel),
    }
    if vdata:
        body_data['vdata'] = vdata
    body_str = json.dumps(body_data, ensure_ascii=False, separators=(',', ':'))

    headers = build_web_headers(sid=sid, body=body_str, method='POST', d=d,
                                path='/bff/member/coupon/bind', sec_verify=sec_verify)
    url = f'{API_BASE}/bff/member/coupon/bind'
    return make_request('POST', url, headers, data=body_str, proxies=proxies, keep_data=True)
