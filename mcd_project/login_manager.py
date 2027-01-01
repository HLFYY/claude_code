#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
麦当劳登录管理类
支持多账号管理、自动状态检查、凭证持久化、网络异常重试
"""

import json
import os
import requests
import time
import tempfile
import shutil
import redis
from datetime import datetime
from typing import Optional, Tuple, Dict
from functools import wraps
from requests.exceptions import ConnectionError, Timeout, RequestException

import config
from config import DATA_DIR, REDIS_SET_URL, PROXY_REQUEST_TIMEOUT, USE_PROXY, make_redis
from mcd_api import (
    generate_token,
    activate_token,
    login_refresh,
    login_session_refresh,
    send_verification_code,
    login,
    build_headers,
    set_active_d,
    set_active_tid,
    set_active_meddy,
    set_active_protocol,
    API2_BASE
)
from exceptions import (
    LoginError,
    NetworkError,
    AuthenticationError,
    ServerError,
    ValidationError
)

# 导入代理管理模块
from proxy_pool import ProxyPool
from account_proxy_binding import AccountProxyBinding
from proxy_failure_handler import ProxyFailureHandler
from utils import log_info


def retry_on_network_error(max_attempts=3, base_delay=1.0, backoff=2.0):
    """
    网络请求重试装饰器

    Args:
        max_attempts: 最大重试次数
        base_delay: 基础延迟（秒）
        backoff: 指数退避系数
    """
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            last_error = None

            for attempt in range(max_attempts):
                try:
                    return func(*args, **kwargs)

                except (ConnectionError, Timeout) as e:
                    # 网络连接问题，可以重试
                    last_error = NetworkError(
                        f"网络连接失败: {str(e)}",
                        original_error=e,
                        retry_after=base_delay * (backoff ** attempt)
                    )

                    if attempt < max_attempts - 1:
                        delay = base_delay * (backoff ** attempt)
                        log_info(f"  ⚠️  网络请求失败，{delay:.1f}秒后重试... ({attempt + 1}/{max_attempts})")
                        time.sleep(delay)

                except requests.HTTPError as e:
                    # HTTP 错误，根据状态码判断
                    status_code = e.response.status_code if e.response else None

                    if status_code in [401, 403]:
                        # 认证失败，不重试
                        raise AuthenticationError(f"认证失败 (HTTP {status_code})")

                    elif status_code in [500, 502, 503, 504]:
                        # 服务器错误，可以重试
                        last_error = ServerError(
                            f"服务器错误 (HTTP {status_code})",
                            status_code=status_code,
                            retry_after=base_delay * (backoff ** attempt)
                        )

                        if attempt < max_attempts - 1:
                            delay = base_delay * (backoff ** attempt)
                            log_info(f"  ⚠️  服务器错误，{delay:.1f}秒后重试... ({attempt + 1}/{max_attempts})")
                            time.sleep(delay)
                    else:
                        # 其他 HTTP 错误，不重试
                        raise LoginError(f"请求失败 (HTTP {status_code}): {e}")

                except RequestException as e:
                    # 其他请求异常
                    last_error = NetworkError(f"请求异常: {str(e)}", original_error=e)

                    if attempt < max_attempts - 1:
                        delay = base_delay * (backoff ** attempt)
                        log_info(f"  ⚠️  请求异常，{delay:.1f}秒后重试... ({attempt + 1}/{max_attempts})")
                        time.sleep(delay)

            # 所有重试都失败
            raise last_error

        return wrapper
    return decorator


def proxy_url_to_ip_port(url: str) -> str:
    """'http://user:pass@host:port' → 'host:port'（解析不出 host+port 时返回 ''）。

    仅供回传响应头 X-Proxy-Used 用。代理必然带端口，故缺端口一律视为无效，避免把脏值写进头里。
    """
    if not url:
        return ''
    try:
        from urllib.parse import urlsplit
        parts = urlsplit(url if '://' in url else f'http://{url}')
        if not parts.hostname or not parts.port:
            return ''
        return f"{parts.hostname}:{parts.port}"
    except Exception:
        return ''


class LoginManager:
    """
    麦当劳登录管理器

    功能：
    - 多账号凭证管理
    - 登录状态验证（带网络重试）
    - 自动登录流程
    - 凭证持久化（原子写入）
    - 智能错误处理（区分网络问题和凭证失效）

    使用示例：
        manager = LoginManager(phone="16752934813")
        token, sid, meddy_id = manager.ensure_login()
    """

    def __init__(self, phone: str, credentials_file: str = None, use_redis: bool = True, city: str = None,
                 proxy_pool=None, binding_manager=None, failure_handler=None,
                 merchant_id: str = None, province: str = None, proxy_source: str = None,
                 autoload: bool = True):
        """
        初始化登录管理器

        Args:
            phone: 账号标识。有手机号的账号传 11 位手机号；无手机号账号传平台内部编号（acc_ 前缀，如 acc_000120）
            credentials_file: 凭证保存文件路径（默认：当前目录下的 credentials.json）
            use_redis: 是否使用 Redis 存储（默认 True）
            city: 指定城市（可选），如果指定则优先分配该城市的代理
            proxy_pool: ProxyPool 实例（可选，不传则自动创建）
            binding_manager: AccountProxyBinding 实例（可选，不传则自动创建）
            failure_handler: ProxyFailureHandler 实例（可选，不传则自动创建）
            autoload: 是否构造时自动 load_credentials（默认 True）。
                ★ 2026-11-30 新增：传 False 可跳过自动加载 —— 保活预热城市上下文时
                  已经从 Redis 读到了凭据，再让 __init__ 自动加载一次会白读一遍 Redis
                  并多打一行「✓ 找到已保存的凭证」，同一个号短时间内出现两次，
                  看着像跑了两次（保活 worker 日志里最常见的一处误解来源）。
        """
        # phone 在这里只是凭证 key(Redis field / 代理绑定 key / 设备池 key),不参与真实登录发码。
        # 平台的无手机号账号用内部编号(如 acc_000120)当 key 传入,不是 11 位手机号 → 放行 acc_ 前缀。
        if len(phone) != 11 and not phone.startswith('acc_'):
            raise ValueError("手机号必须是11位数字")

        self.phone = phone
        self.use_redis = use_redis
        self.city = city
        # 商户/地域/代理源(mcd_server 传入,决定凭证 key、代理源与取代理地域)
        self.merchant_id = merchant_id or config.MERCHANT_ID_DEFAULT
        self.province = province
        self.proxy_source = proxy_source or config.PROXY_SOURCE_DEFAULT
        # 凭证里【已绑定】的省/市(load_credentials 填充);self.province/self.city 是本次【生效】值(apply_location 定)
        self.province_bound: str = ''
        self.city_bound: str = ''
        # 登录态检测:checked_at=最近检测时间(ISO,区别于 cookie 保存时间 saved_at);check_status=valid/invalid/error
        self.checked_at: str = ''
        self.check_status: str = ''
        # 麦金卡状态:vip_time=最近开通下单时间(ISO);vip_status=valid/invalid/error(定义同 check_*,含义是麦金卡)
        self.vip_time: str = ''
        # refreshToken（2026-11-21）：登录响应带回的会话校验凭证；
        # 【11-24 实测】sid 被顶后旧 rt 也救不回，不能免接码恢复登录。
        # 之前完全没有保存，登录只返回一次，丢了就永久拿不回来。
        self.refresh_token: str = ''
        self.vip_status: str = ''
        # 本轮注册钉住的代理（2026-12-14）：造 d / 发码 / 绑定 / 假启动用同一条出口。
        # 有值就优先用（探活通过才算），失效或没有才按省市自取 —— 老调用不受影响。
        self.proxy_url: str = ''
        # 注册任务显式传入的固定代理（2026-12-25）：优先于平台固定代理 Hash，
        # 注册入池前 Hash 里还没这个号，用它把一号一 IP 从注册第一跳锁住。
        self.fixed_proxy_override: str = ''

        # 凭证文件路径
        if credentials_file is None:
            credentials_file = os.path.join(DATA_DIR, 'credentials.json')

        self.credentials_file = credentials_file

        # Redis 客户端（如果使用 Redis）
        if self.use_redis:
            self.redis_client = make_redis()  # 带超时/重试/keepalive
            # 凭证按商户隔离: mkt:prod:<商户ID>:credentials(原 'mcd:credentials')
            self.redis_key = config.CREDENTIALS_KEY_TMPL.format(merchant_id=self.merchant_id)
            # 账号固定代理 Hash（平台 mcd_accounts.fixed_proxy 同步过来；空=默认短效）
            self.fixed_proxy_key = getattr(config, 'FIXED_PROXY_KEY_TMPL',
                                           'mkt:prod:{merchant_id}:account:fixed_proxy').format(
                                               merchant_id=self.merchant_id)

        # 当前账号凭证
        self.token: Optional[str] = None
        self.sid: Optional[str] = None
        self.meddy_id: Optional[str] = None
        self.d: Optional[str] = None  # 数美设备指纹(设备池自动领取/set_device 写入)，请求头 d
        self.device_id: Optional[str] = None  # 设备池中的设备唯一 id(绑定来源,便于失效换设备)
        # cred_source 凭据来源标记：coupon=券号(借来的 sid，无登录历史)
        self.cred_source: str = ""
        self.tid: Optional[str] = None          # Token 激活标识(7天有效,ensure_tid 刷新)
        self.tid_expire: Optional[float] = None  # tid 过期时间戳(秒)

        # 本次实际使用的代理：{'proxy': '43.226.63.205:11074', 'city': '北京'}，None=直连/未取
        # mcd_server 据此给 /api/mcd/* 的响应加 X-Proxy-Used / X-Proxy-City（客户端记录排查用）
        self.last_proxy_meta: Optional[Dict[str, str]] = None

        # ====== 新增：代理管理 ======
        # 使用传入的实例或创建新实例
        if proxy_pool is not None:
            self.proxy_pool = proxy_pool
        else:
            from proxy_pool import ProxyPool
            self.proxy_pool = ProxyPool()

        if binding_manager is not None:
            self.binding_manager = binding_manager
        else:
            from account_proxy_binding import AccountProxyBinding
            self.binding_manager = AccountProxyBinding()

        if failure_handler is not None:
            self.failure_handler = failure_handler
        else:
            from proxy_failure_handler import ProxyFailureHandler
            self.failure_handler = ProxyFailureHandler()

        # 注意：不再"构造即绑定"静态代理。绑定时机改为【登录成功后】(见 get_login_proxy)。
        # 自动加载已保存的凭证（如果存在）；autoload=False 时跳过（调用方自己填）。
        if autoload:
            self.load_credentials()

    def apply_location(self, req_province: Optional[str], req_city: Optional[str]) -> Tuple[str, str]:
        """
        登录/下单接口请求时定【本次生效】省/市,并在账号未绑定时把它写进凭证(绑定)。
          - 省/市都没传 → 取凭证里已绑定的省/市;
          - 传了省【或】市 → 用传入值(不取凭证);
          - 账号未绑定(凭证无省市) → 把生效省市写入凭证绑定;已绑定 → 不动这2字段(换城市需显式调 set_location)。
          - 【仅券号】acc_MEDDY… 前缀（2026-12-28 用户定）：出口代理恒用号绑定的出生省市，
            忽略请求传入的省市——券号池派号不看省份、券单跨省接单时客户端会传
            「全国+订单城市」，旧逻辑直接采用 → 星宇地域参数查无此组合返回空 →
            进店/清车失败无可用代理（且未绑定券号会被写入矛盾省市永久污染凭证）。
            券号换城市仍走显式 set_location。普通账号行为不变。
        返回 (province, city)。
        """
        req_province = (req_province or '').strip()
        req_city = (req_city or '').strip()
        if (self.province_bound or self.city_bound) and self.phone.startswith('acc_MEDDY'):
            eff_p, eff_c = self.province_bound, self.city_bound
        elif not req_province and not req_city:
            eff_p, eff_c = self.province_bound or '', self.city_bound or ''
        else:
            eff_p, eff_c = req_province, req_city
        if not (self.province_bound or self.city_bound) and (eff_p or eff_c):
            self.province_bound, self.city_bound = eff_p, eff_c
            try:
                self._persist_location(eff_p, eff_c)
                log_info(f'📍 账号 {self.phone} 绑定省市 province={eff_p} city={eff_c}')
            except Exception as e:
                log_info(f'⚠️  绑定省市写入失败 {self.phone}: {e}')
        self.province, self.city = eff_p, eff_c
        return eff_p, eff_c

    def set_location(self, province: str, city: str) -> Tuple[str, str]:
        """显式修改绑定省/市(绑定城市修改接口用):覆盖凭证里的 province/city,并作为本次生效值。"""
        self.province_bound = (province or '').strip()
        self.city_bound = (city or '').strip()
        self._persist_location(self.province_bound, self.city_bound)
        self.province, self.city = self.province_bound, self.city_bound
        log_info(f'📍 账号 {self.phone} 修改绑定省市 province={self.province_bound} city={self.city_bound}')
        return self.province_bound, self.city_bound

    def _merge_cred_fields(self, fields: dict) -> None:
        """把 fields 合并进该手机号凭证行(只改这些字段,保留其余;不动 saved_at);无行则新建。"""
        if self.use_redis:
            row = {}
            try:
                raw = self.redis_client.hget(self.redis_key, self.phone)
                if raw:
                    row = json.loads(raw)
            except Exception:
                row = {}
            row.update(fields)
            self.redis_client.hset(self.redis_key, self.phone, json.dumps(row, ensure_ascii=False))
        else:
            all_c = {}
            if os.path.exists(self.credentials_file):
                try:
                    with open(self.credentials_file, 'r', encoding='utf-8') as f:
                        all_c = json.load(f)
                except Exception:
                    all_c = {}
            row = all_c.get(self.phone, {})
            row.update(fields)
            all_c[self.phone] = row
            os.makedirs(os.path.dirname(self.credentials_file), exist_ok=True)
            with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8',
                                             dir=os.path.dirname(self.credentials_file), delete=False) as tf:
                json.dump(all_c, tf, indent=2, ensure_ascii=False)
                tmp = tf.name
            shutil.move(tmp, self.credentials_file)

    def _persist_location(self, province: str, city: str) -> None:
        """只更新凭证里的 province/city 两字段(保留其余)。"""
        self._merge_cred_fields({'province': province, 'city': city})

    def record_check(self, status: str) -> None:
        """
        记录登录态检测的时间+结果到凭证(checked_at/check_status),不动 cookie 保存时间 saved_at。
        登录成功/查状态时调用。status: 'valid'(在线)/'invalid'(掉线/失效)/'error'(检测异常,不确定)。
        """
        self.check_status = status
        self.checked_at = datetime.now().isoformat()
        try:
            self._merge_cred_fields({'checked_at': self.checked_at, 'check_status': status})
        except Exception as e:
            log_info(f'⚠️  写检测状态失败 {self.phone}: {e}')

    def record_vip(self, status: str) -> None:
        """
        记录麦金卡开通的时间+结果到凭证(vip_time/vip_status),不动 saved_at。
        麦金卡下单成功/检测时调用。status 取值同 check_status:'valid'(已开通)/'invalid'/'error'。
        """
        self.vip_status = status
        self.vip_time = datetime.now().isoformat()
        try:
            self._merge_cred_fields({'vip_time': self.vip_time, 'vip_status': status})
        except Exception as e:
            log_info(f'⚠️  写麦金卡状态失败 {self.phone}: {e}')

    def _fixed_proxy_url(self) -> str:
        """固定代理 URL：请求级显式覆盖（注册任务一号一 IP）优先，其次平台固定代理 Hash。
        空串 = 未设置 → 走默认短效代理。Hash 每次直接 HGET，平台修改立即生效。
        """
        override = str(getattr(self, 'fixed_proxy_override', '') or '').strip()
        if override:
            if not override.startswith(('http://', 'https://')):
                override = 'http://' + override
            return override
        if not getattr(self, 'use_redis', False):
            return ''
        key = getattr(self, 'fixed_proxy_key', '')
        if not key:
            return ''
        try:
            raw = self.redis_client.hget(key, self.phone)
        except Exception:
            return ''
        if isinstance(raw, bytes):
            raw = raw.decode('utf-8', 'ignore')
        url = (raw or '').strip()
        if not url:
            return ''
        if not url.startswith(('http://', 'https://')):
            url = 'http://' + url
        return url

    def _fixed_proxy_dict(self) -> Optional[Dict[str, str]]:
        """固定代理的 requests proxies 字典；未设置返回 None。"""
        url = self._fixed_proxy_url()
        if not url:
            return None
        d = {'http': url, 'https': url}
        self._set_proxy_meta(d, self.city)
        return d

    def get_login_proxy(self, is_send_code: bool = False,
                        force_new: bool = False,
                        probe: bool = True) -> Optional[Dict[str, str]]:
        """统一入口 + 代理探活（2026-11-23）。

        取到代理先发一个轻量请求验连通性，坏的立刻换新重取（最多 PROXY_PROBE_MAX 次）。
        起因：神龙短效代理实测约 25% 是坏端口，注册时一撞上就
        「token激活失败:代理连接失败」，直接白烧一个手机号。

        探活判定：**只要能收到 HTTP 响应就算通**——麦当劳对无签名请求返回 403，
        那恰好证明隧道是通的；只有 ProxyError / 连接超时 / 握手失败才算坏。
        换不出新代理（如静态代理）时直接返回，不做无意义重试。

        probe=False 时跳过探活（2026-11-24 保活用）：
          探活打的 URL 就是 /bff/common/normal/config，和保活「模拟启动」的第一个请求
          （拉配置）完全相同 —— 探活纯属把同一个请求发两遍，每号白等 1~7 秒。
          保活场景改成「直接用这个代理发真实请求，失败再换」即可（见 keepalive.py）。
        """
        # 账号固定代理（2026-12-25）：最高优先级，所有请求统一走它；
        # 不探活、不因 force_new/is_send_code/失败而换代理、不回落短效。
        _fixed = self._fixed_proxy_dict()
        if _fixed:
            return _fixed
        attempts = (getattr(config, 'PROXY_PROBE_MAX', 3)
                    if (getattr(config, 'PROXY_PROBE_ENABLED', True) and probe) else 1)
        last = None
        same = 0
        px = None
        # 2026-12-14：本轮注册钉住的代理优先（就是造 d 的那条），探活通过直接复用；
        # 失效才清掉、按省市自取 —— 没有钉代理的老调用行为完全不变。
        if self.proxy_url and not force_new:
            _pin = {'http': self.proxy_url, 'https': self.proxy_url}
            if (not probe) or self._probe_proxy(_pin):
                return _pin
            log_info('钉住的代理已失效，改按省市自取')
            self.proxy_url = ''
        for i in range(max(1, attempts)):
            px = self._get_login_proxy_raw(is_send_code, force_new or i > 0)
            if not px or not probe or not getattr(config, 'PROXY_PROBE_ENABLED', True):
                return px
            # 连续两次都换不出别的代理（静态代理、或池里只剩它）→ 认命返回，
            # 只重复 1 次不直接放弃：短效池偶发重复时仍能走到下一次 force_new
            if px == last:
                same += 1
                if same >= 2:
                    return px
            else:
                same = 0
            if self._probe_proxy(px):
                return px
            last = px
            log_info(f'代理探活失败，换新重试（{i + 1}/{attempts}）')
        return px

    def _probe_proxy(self, proxies: Optional[Dict[str, str]]) -> bool:
        """代理连通性探活：收到任何 HTTP 响应即算可用（403 也算，见 get_login_proxy 说明）。

        2026-11-23 实测：神龙**刚分配出来**的代理，头一两次连接经常失败（curl 第一次 000，
        紧接着连试三次都 403），是代理节点初始化/瞬时抖动，不是死端口也不是白名单。
        所以同一个代理先原地重试 1 次再判死，避免把好代理换掉、又换回另一个同样没热起来的。
        """
        if not proxies:
            return True
        if not getattr(config, 'PROXY_PROBE_ENABLED', True):
            return True
        url = getattr(config, 'PROXY_PROBE_URL',
                      'https://api2.mcd.cn/bff/common/normal/config')
        timeout = getattr(config, 'PROXY_PROBE_TIMEOUT', 4)
        retries = max(1, int(getattr(config, 'PROXY_PROBE_RETRIES', 2)))
        last_err = None
        for i in range(retries):
            try:
                requests.get(url, proxies=proxies, timeout=timeout)
                return True
            except Exception as e:
                last_err = e
                if i < retries - 1:
                    time.sleep(1.0)   # 给刚分配的节点 1 秒热起来
        ip_port = proxy_url_to_ip_port(proxies.get('https') or proxies.get('http') or '')
        log_info(f'  ✗ 代理不可用 {ip_port}（{type(last_err).__name__}，试了 {retries} 次）')
        return False

    def _get_login_proxy_raw(self, is_send_code: bool = False,
                             force_new: bool = False) -> Optional[Dict[str, str]]:
        """
        本次请求应使用的代理(requests proxies 字典)，或 None=直连。【统一入口】

        规则：
          - USE_PROXY=False          → None（静态/短效都不用，直连）
          - 已绑定静态代理           → 静态代理
          - 未绑定 + 已登录(sid 有)  → 登录成功，绑定静态代理后用静态；
                                        无可用静态代理则抛异常(暴露问题，提示补充代理资源)
          - 未绑定 + 未登录(sid 空)  → 短效代理 get_short_proxy(city)；
                                        is_send_code=True 强制新代理(force_new)，否则复用轮巡

        Args:
            is_send_code: 是否发码(login_send_code)场景(每次必须新短效代理)。
            force_new: 调用方要求【换新短效代理】(如上一跳代理挂了重试)，清该城市池重提。
        """
        force_new = bool(force_new or is_send_code)   # 发码场景本来就每次换新
        if not USE_PROXY:
            self.last_proxy_meta = None
            return None
        # 固定代理优先（即使直接调到这里也不走短效/静态绑定）
        _fixed = self._fixed_proxy_dict()
        if _fixed:
            return _fixed

        # 全程短效模式：不绑静态，所有请求走短效代理
        #   send_code(is_send_code=True) 每次换新；其他接口用指定城市(self.city) 复用(短效池轮巡)
        from config import PROXY_MODE
        if PROXY_MODE == 'always_short':
            from utils import get_short_proxy
            _d = get_short_proxy(self.city, province=self.province, source=self.proxy_source,
                                 merchant_id=self.merchant_id, as_dict=True, force_new=force_new,
                                 min_sess=getattr(self, 'same_ip_min_sess', 0))
            self._set_proxy_meta(_d, self.city)
            return _d

        binding = self.binding_manager.get_binding(self.phone)
        if not binding:
            # 仅【未绑定】时才判断登录态：self.sid 有值直接认已登录(不查Redis)；
            # 为空才兜底实时查一次 Redis 凭证的 sid，避免缓存实例 self.sid 陈旧导致误判。
            logged_in = bool(self.sid)
            if not logged_in and self.use_redis:
                try:
                    raw = self.redis_client.hget(self.redis_key, self.phone)
                    logged_in = bool(raw and json.loads(raw).get('sid'))
                except Exception:
                    pass
            if logged_in:
                # 登录成功后才绑定静态代理；无可用代理时 get_or_assign_proxy 抛异常(不兜底，暴露问题)
                self.binding_manager.get_or_assign_proxy(self.phone, city=self.city)
                binding = self.binding_manager.get_binding(self.phone)
            else:
                # 未登录 → 短效代理(白名单 ip:port)
                from utils import get_short_proxy
                _d = get_short_proxy(self.city, province=self.province, source=self.proxy_source,
                                     merchant_id=self.merchant_id, as_dict=True, force_new=force_new,
                                     min_sess=getattr(self, 'same_ip_min_sess', 0))
                self._set_proxy_meta(_d, self.city)
                return _d

        return self._static_proxy_dict(binding)

    def _set_proxy_meta(self, proxy_dict: Optional[Dict[str, str]], city: Optional[str]) -> None:
        """记录本次实际使用的代理(ip:port + 城市)，供 mcd_server 回传响应头。

        proxy_dict: requests 的 proxies 字典（可能含账号密码）；None/{} → 清空（视作直连）。
        city: 代理所属城市；短效代理传生效城市，静态代理由 _static_proxy_dict 用代理记录里的 city。
        """
        if not proxy_dict:
            self.last_proxy_meta = None
            return
        ip_port = proxy_url_to_ip_port(proxy_dict.get('https') or proxy_dict.get('http') or '')
        if not ip_port:
            self.last_proxy_meta = None
            return
        # 真实出口：优先读缓存；长效独享 IP 首次使用时缓存为空，兜一次探测补上
        # exit_city：出口 IP 的归属地（后台线程解析，未就绪为空，客户端日志能带上就带）
        from utils import ensure_proxy_exit, get_proxy_exit, get_proxy_exit_city
        _exit = get_proxy_exit(ip_port) or ensure_proxy_exit(proxy_dict, timeout=3)
        self.last_proxy_meta = {'proxy': ip_port, 'city': city or '',
                                'exit': _exit,
                                # resolve=True：出口是从 Redis 复用别的 worker 的结果时，本进程兜一次解析
                                'exit_city': get_proxy_exit_city(_exit, resolve=True) if _exit else ''}

    def _static_proxy_dict(self, binding: Dict) -> Dict[str, str]:
        """由绑定信息构建静态代理 requests 字典；代理不存在返回 {}。"""
        # 观察期用临时代理，否则主代理
        if binding.get('in_observation') and binding.get('temp_proxy_id'):
            proxy_id = binding['temp_proxy_id']
        else:
            proxy_id = binding['proxy_id']

        proxy = self.proxy_pool.get_proxy(proxy_id)
        if not proxy:
            self.last_proxy_meta = None
            return {}

        if proxy.get('username') and proxy.get('password'):
            proxy_url = f"{proxy['protocol']}://{proxy['username']}:{proxy['password']}@{proxy['host']}:{proxy['port']}"
        else:
            proxy_url = f"{proxy['protocol']}://{proxy['host']}:{proxy['port']}"

        # 城市取代理记录里的（代理池入库时按出口 IP 反查），缺失才退化为账号生效城市
        from utils import get_proxy_exit, get_proxy_exit_city
        _exit = proxy.get('exit') or get_proxy_exit(f"{proxy['host']}:{proxy['port']}")
        self.last_proxy_meta = {'proxy': f"{proxy['host']}:{proxy['port']}",
                                'city': proxy.get('city') or self.city or '',
                                'exit': _exit or '',
                                # 与短效路径对齐（2026-12-13）：静态代理也要带出口城市，
                                # 否则一旦切回静态模式，日志又会是「出口 x.x.x.x@-」
                                'exit_city': get_proxy_exit_city(_exit, resolve=True) if _exit else ''}
        return {'http': proxy_url, 'https': proxy_url}

    def _get_proxy_dict(self) -> Dict[str, str]:
        """兼容旧调用：requests proxies 字典({} 表示直连)。内部走 get_login_proxy(非发码场景)。"""
        return self.get_login_proxy(is_send_code=False) or {}

    def _make_request_with_proxy(
        self,
        method: str,
        url: str,
        max_retries: int = 3,
        **kwargs
    ) -> requests.Response:
        """
        发送请求（集成代理和失败处理）

        Args:
            method: HTTP 方法（GET/POST）
            url: 请求 URL
            max_retries: 最大重试次数
            **kwargs: requests 参数

        Returns:
            Response 对象

        Raises:
            NetworkError: 网络连接问题
        """
        last_error = None
        retry_count = 0

        while retry_count < max_retries:
            _fixed_url = self._fixed_proxy_url()
            try:
                # 获取当前代理
                proxies = self._get_proxy_dict()

                # 设置超时
                if 'timeout' not in kwargs:
                    kwargs['timeout'] = PROXY_REQUEST_TIMEOUT

                # 发送请求
                if method.upper() == 'GET':
                    response = requests.get(url, proxies=proxies, **kwargs)
                elif method.upper() == 'POST':
                    response = requests.post(url, proxies=proxies, **kwargs)
                else:
                    raise ValueError(f"不支持的 HTTP 方法: {method}")

                # 请求成功：仅"已绑定静态代理"时走失败处理器统计(短效代理不纳入观察期/换绑)
                if not _fixed_url:
                    binding = self.binding_manager.get_binding(self.phone)
                    if binding:
                        current_proxy_id = binding['temp_proxy_id'] if binding.get('in_observation') else binding['proxy_id']
                        self.failure_handler.handle_request_success(self.phone, current_proxy_id)

                return response

            except (ConnectionError, Timeout, RequestException) as e:
                last_error = e
                if _fixed_url:
                    # 固定代理失效也不换、不回落短效/直连，直接失败由上层处理
                    raise NetworkError(f"固定代理连接失败: {str(e)}")
                binding = self.binding_manager.get_binding(self.phone)
                if binding:
                    # 已绑定静态代理：走失败处理器(观察期/换绑)
                    current_proxy_id = binding['temp_proxy_id'] if binding.get('in_observation') else binding['proxy_id']
                    should_retry, new_proxy_id, action, msg = self.failure_handler.handle_request_failure(
                        self.phone, current_proxy_id, str(e)
                    )
                    if not should_retry:
                        raise NetworkError(f"网络连接失败: {str(e)}")
                    retry_count += 1
                    # 切换了代理则重置重试计数
                    if action in ["temp_switch", "permanent_switch", "permanent_switch_immediate"]:
                        retry_count = 0
                else:
                    # 短效代理(未绑定/全程短效)：代理有问题就换掉
                    #   1) 先把【这一个】ip:port 记进黑名单，否则池 TTL 内会被反复轮回来（2026-11-07 站大爷降级事故）
                    #   2) 再清该城市池强制提新 IP 重试
                    try:
                        from utils import mark_proxy_bad
                        _cur = (getattr(self, 'last_proxy_meta', None) or {}).get('proxy')
                        mark_proxy_bad(_cur, source=self.proxy_source, merchant_id=self.merchant_id,
                                       reason=str(e))
                    except Exception:
                        pass
                    try:
                        from utils import get_short_proxy
                        get_short_proxy(self.city, province=self.province, source=self.proxy_source,
                                        merchant_id=self.merchant_id, as_dict=True, force_new=True)
                        log_info(f"  代理失败({str(e)[:40]})，已拉黑并换新短效 IP 重试 (city={self.city})")
                    except Exception:
                        pass
                    retry_count += 1

        # 所有重试都失败
        raise NetworkError(f"请求失败（已重试{max_retries}次）: {str(last_error)}")

    def ensure_device(self, force_new: bool = False) -> Optional[str]:
        """确保账号已绑定数美设备指纹 d：没有(或 force_new)就从设备池领一个并写入凭证。
        - 新账号：首次调用即领一个设备
        - 已有账号但无 d：自动补领并更新到登录信息
        - force_new=True：换新设备(旧设备标记失效)，对接 send_code 的 use_new_device
        返回 d；设备池空或不可用时返回当前 self.d(可能为 None)。"""
        if self.d and self.token and not force_new:
            return self.d
        try:
            from device_pool_redis import claim, release
        except Exception as e:
            log_info(f"✗ 设备池不可用，无法为 {self.phone} 分配设备: {e}")
            return self.d
        old_device_id = self.device_id
        dev = claim(self.phone)
        if not dev:
            log_info(f"✗ 设备池无空闲设备，账号 {self.phone} 暂未分配 d（请先 refill 补池）")
            return self.d
        if force_new and old_device_id:          # 换设备：旧的标记失效,不回收
            try:
                release(old_device_id)
            except Exception:
                pass
        self.d = dev['d']
        self.token = dev.get('token') or self.token   # 用设备池固定 token(与 d 成一套)
        self.device_id = dev['id']
        set_active_d(self.d)
        self._persist_device(dev['d'], dev['id'])
        log_info(f"✓ 账号 {self.phone} 绑定设备 {dev['id']} (model={dev.get('model')}) token={str(self.token)[:8]}… d={dev['d'][:16]}…")
        return self.d

    def ensure_token(self, proxies=None):
        """
        凭证【有 sid 但无 token】时:自动生成设备 token + 激活(tid) + 绑定(持久化到凭证)。
        用于别处拿来的"只有 sid/meddyId"的凭证,补齐 token 才能调签名接口。返回 token 或 None。
        注:McD 服务端是否接受"借来的 sid + 新设备 token"需实测;本方法只负责补齐 token。
        """
        if self.token:
            return self.token
        if not self.sid:
            return None   # 没 sid 不是已登录态,不给补 token
        # 券号（source=coupon）是借来的 sid：没有设备指纹 d、token 也是随机生成的，
        # 麦当劳风控会判「账号环境异常」→ 701135，券单提单被拦。
        # 这里改成先从设备池领一套成对的 (d, 固定 token)，与真机登录的号保持一致。
        if self.cred_source == 'coupon' and not self.d:
            try:
                self.ensure_device()
            except Exception as e:
                log_info(f"⚠️ 券号领设备失败({self.phone}): {e}")
        new_token = self.token or generate_token()
        if proxies is None:
            try:
                proxies = self.get_login_proxy(is_send_code=False)
            except Exception:
                proxies = None
        try:
            ok, tid, msg = activate_token(new_token, proxies=proxies)
        except Exception as e:
            ok, tid, msg = False, None, str(e)
        self.token = new_token
        if ok and tid:
            self.tid = tid
            self.tid_expire = time.time() + 7 * 86400
            set_active_tid(self.tid)
        else:
            log_info(f"⚠️  ensure_token: {self.phone} 新 token 激活失败({msg}),仍绑定 token(tid 空)")
        # 绑定:持久化 token(+tid),save_credentials 会保留 sid/meddy/d/省市/检测字段
        self.save_credentials(self.token, self.sid, self.meddy_id)
        log_info(f"✓ ensure_token: {self.phone} 已生成并绑定设备 token(tid={'有' if self.tid else '无'})")
        # 闸门:补完 token/tid 后,用 refresh 校验"这套 sid+新设备头"是否被服务端接受。
        # 通过才返回 token；不通过(sid 失效/换设备被拒)返回 None,让上层按未登录处理→重登。
        try:
            r_ok, r_msg = login_refresh(self.token, self.sid, d=self.d or '', proxies=proxies)
        except Exception as e:
            r_ok, r_msg = False, str(e)
        if not r_ok:
            log_info(f"✗ ensure_token: {self.phone} refresh 校验未通过({r_msg})，"
                     f"sid 可能失效或换设备被拒，按未登录处理(建议重登)")
            return None
        log_info(f"✓ ensure_token: {self.phone} refresh 校验通过，登录态有效")
        return self.token

    def _update_credential(self, fields: dict) -> None:
        """把若干字段合并进凭证(保留其它字段)；token 以当前 self.token 为准(设备池固定 token)。"""
        now = datetime.now().isoformat()
        if self.use_redis:
            try:
                old = self.redis_client.hget(self.redis_key, self.phone)
                cred = json.loads(old) if old else {}
            except Exception:
                cred = {}
            cred.update(fields)
            if self.token:
                cred['token'] = self.token
            cred.setdefault('sid', self.sid)
            cred.setdefault('meddy_id', self.meddy_id)
            cred['saved_at'] = now
            try:
                self.redis_client.hset(self.redis_key, self.phone, json.dumps(cred, ensure_ascii=False))
            except Exception as e:
                log_info(f"✗ 写入凭证失败: {e}")
        else:
            all_c = {}
            if os.path.exists(self.credentials_file):
                try:
                    with open(self.credentials_file, 'r', encoding='utf-8') as f:
                        all_c = json.load(f)
                except Exception:
                    all_c = {}
            cred = all_c.get(self.phone, {})
            cred.update(fields)
            if self.token:
                cred['token'] = self.token
            cred.setdefault('sid', self.sid)
            cred.setdefault('meddy_id', self.meddy_id)
            cred['saved_at'] = now
            all_c[self.phone] = cred
            try:
                os.makedirs(os.path.dirname(self.credentials_file), exist_ok=True)
                with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8',
                                                 dir=os.path.dirname(self.credentials_file), delete=False) as tf:
                    json.dump(all_c, tf, indent=2, ensure_ascii=False)
                    tmp = tf.name
                shutil.move(tmp, self.credentials_file)
            except Exception as e:
                log_info(f"✗ 写入凭证失败: {e}")

    def _persist_device(self, d: str, device_id: str) -> None:
        """把 d/device_id/token(设备池固定 token) 写入凭证。"""
        self._update_credential({'d': d, 'device_id': device_id})

    def _persist_tid(self, tid: str, tid_expire: float) -> None:
        """把 tid/tid_expire 写入凭证。"""
        self._update_credential({'tid': tid, 'tid_expire': tid_expire})

    def ensure_tid(self, force: bool = False) -> Optional[str]:
        """确保 tid 有效(7天)。过期或 force 时用设备 token 重新激活(activate_token /bff/common/proxy/tid)。
        tid 是设备级、7天有效的会话凭证——在账号用设备时激活/刷新,不在造设备时。返回 tid。"""
        import time as _t
        now = _t.time()
        if not force and self.tid and self.tid_expire and now < float(self.tid_expire):
            set_active_tid(self.tid)
            return self.tid                        # 7天内复用
        if not self.token:
            self.ensure_device()                   # 没 token 先领设备(拿固定 token)
        if not self.token:
            log_info(f"✗ 账号 {self.phone} 无 token，无法激活 tid")
            return self.tid
        try:
            proxies = self._get_proxy_dict()
            success, tid, message = activate_token(self.token, proxies=proxies)
        except Exception as e:
            log_info(f"✗ tid 激活异常: {e}")
            return self.tid
        if success and tid:
            self.tid = tid
            self.tid_expire = now + 7 * 86400      # 与真机 TidManager 一致:7天有效
            set_active_tid(self.tid)
            self._persist_tid(self.tid, self.tid_expire)
            log_info(f"✓ 账号 {self.phone} 激活 tid={str(tid)[:12]}… (7天有效)")
        else:
            log_info(f"✗ tid 激活失败: {message}")
        return self.tid

    def save_credentials(self, token: str, sid: str, meddy_id: str,
                         refresh_token: Optional[str] = None) -> None:
        """
        保存登录凭证到文件或 Redis（原子写入，支持多账号）

        Args:
            token: 设备 Token
            sid: 会话 SID
            meddy_id: MeddyId
        """
        if self.use_redis:
            # 读一次旧行,保留 d(数美设备指纹)、province/city(已绑定省市),登录保存时别弄丢
            _old_row = {}
            try:
                _raw = self.redis_client.hget(self.redis_key, self.phone)
                if _raw:
                    _old_row = json.loads(_raw)
            except Exception:
                _old_row = {}
            d_keep = self.d if self.d is not None else _old_row.get('d')
            p_keep = self.province_bound or _old_row.get('province', '') or ''
            c_keep = self.city_bound or _old_row.get('city', '') or ''
            chk_at_keep = self.checked_at or _old_row.get('checked_at', '') or ''
            chk_st_keep = self.check_status or _old_row.get('check_status', '') or ''
            vip_at_keep = self.vip_time or _old_row.get('vip_time', '') or ''
            vip_st_keep = self.vip_status or _old_row.get('vip_status', '') or ''
            # source 也要保留：券号（source=coupon）靠它判断要不要从设备池领设备
            src_keep = self.cred_source or _old_row.get('source', '') or ''
            px_keep = self.proxy_url or _old_row.get('proxy_url', '') or ''
            self.proxy_url = px_keep
            proto_keep = getattr(self, 'protocol', '') or _old_row.get('protocol', '') or ''
            # token/sid/meddy 传入 None/空 = "不改,保留原值"(禁止把已登录凭证的 token/sid 清空)
            token = token if token else _old_row.get('token')
            sid = sid if sid else _old_row.get('sid')
            meddy_id = meddy_id if meddy_id else _old_row.get('meddy_id')
            # refreshToken 同理：传空 = 保留原值（登录只下发一次，任何一次保存都不能把它抹掉）
            refresh_token = refresh_token if refresh_token else (_old_row.get('refresh_token', '') or '')
            self.refresh_token = refresh_token or ''
            self.province_bound, self.city_bound = p_keep, c_keep
            self.checked_at, self.check_status = chk_at_keep, chk_st_keep
            self.vip_time, self.vip_status = vip_at_keep, vip_st_keep
            self.cred_source = src_keep
            # Redis 存储
            credential_data = {
                'token': token,
                'sid': sid,
                'meddy_id': meddy_id,
                'refresh_token': refresh_token,
                'd': d_keep,
                'device_id': self.device_id,
                'tid': self.tid,
                'tid_expire': self.tid_expire,
                'province': p_keep,
                'city': c_keep,
                'checked_at': chk_at_keep,
                'check_status': chk_st_keep,
                'vip_time': vip_at_keep,
                'vip_status': vip_st_keep,
                'source': src_keep,
                'proxy_url': px_keep,
                'protocol': proto_keep,
                'saved_at': datetime.now().isoformat()
            }
            try:
                self.redis_client.hset(
                    self.redis_key,
                    self.phone,
                    json.dumps(credential_data, ensure_ascii=False)
                )
            except Exception as e:
                raise LoginError(f"保存凭证失败: {e}")
        else:
            # 文件存储
            # 读取现有凭证
            all_credentials = {}
            if os.path.exists(self.credentials_file):
                try:
                    with open(self.credentials_file, 'r', encoding='utf-8') as f:
                        all_credentials = json.load(f)
                except Exception as e:
                    log_info(f"⚠️  警告: 读取旧凭证失败: {e}")
                    # 继续执行，使用空字典

            # 更新当前手机号的凭证（保留已存的 d / province / city）
            _old_row = all_credentials.get(self.phone, {})
            d_keep = self.d if self.d is not None else _old_row.get('d')
            p_keep = self.province_bound or _old_row.get('province', '') or ''
            c_keep = self.city_bound or _old_row.get('city', '') or ''
            chk_at_keep = self.checked_at or _old_row.get('checked_at', '') or ''
            chk_st_keep = self.check_status or _old_row.get('check_status', '') or ''
            vip_at_keep = self.vip_time or _old_row.get('vip_time', '') or ''
            vip_st_keep = self.vip_status or _old_row.get('vip_status', '') or ''
            px_keep = self.proxy_url or _old_row.get('proxy_url', '') or ''
            self.proxy_url = px_keep
            proto_keep = getattr(self, 'protocol', '') or _old_row.get('protocol', '') or ''
            # token/sid/meddy 传入 None/空 = "不改,保留原值"(禁止把已登录凭证的 token/sid 清空)
            token = token if token else _old_row.get('token')
            sid = sid if sid else _old_row.get('sid')
            meddy_id = meddy_id if meddy_id else _old_row.get('meddy_id')
            refresh_token = refresh_token if refresh_token else (_old_row.get('refresh_token', '') or '')
            self.refresh_token = refresh_token or ''
            self.province_bound, self.city_bound = p_keep, c_keep
            self.checked_at, self.check_status = chk_at_keep, chk_st_keep
            self.vip_time, self.vip_status = vip_at_keep, vip_st_keep
            all_credentials[self.phone] = {
                'token': token,
                'sid': sid,
                'meddy_id': meddy_id,
                'refresh_token': refresh_token,
                'd': d_keep,
                'device_id': self.device_id,
                'tid': self.tid,
                'tid_expire': self.tid_expire,
                'province': p_keep,
                'city': c_keep,
                'checked_at': chk_at_keep,
                'check_status': chk_st_keep,
                'vip_time': vip_at_keep,
                'vip_status': vip_st_keep,
                'proxy_url': px_keep,
                'protocol': proto_keep,
                'saved_at': datetime.now().isoformat()
            }

            # 原子写入（先写临时文件，再重命名）
            try:
                # 确保目录存在
                os.makedirs(os.path.dirname(self.credentials_file), exist_ok=True)

                # 写入临时文件
                with tempfile.NamedTemporaryFile(
                    mode='w',
                    encoding='utf-8',
                    dir=os.path.dirname(self.credentials_file),
                    delete=False
                ) as tmp_file:
                    json.dump(all_credentials, tmp_file, indent=2, ensure_ascii=False)
                    tmp_path = tmp_file.name

                # 原子重命名（POSIX 系统保证原子性）
                shutil.move(tmp_path, self.credentials_file)

            except Exception as e:
                # 清理临时文件
                if 'tmp_path' in locals() and os.path.exists(tmp_path):
                    os.remove(tmp_path)
                raise LoginError(f"保存凭证失败: {e}")

        # 更新内存中的凭证
        self.token = token
        self.sid = sid
        self.meddy_id = meddy_id
        self.d = d_keep
        set_active_d(self.d)  # 设为当前请求使用的 d

        log_info(f"✓ 凭证已保存 (手机号: {self.phone})")

    def load_credentials(self) -> Tuple[Optional[str], Optional[str], Optional[str]]:
        """
        从文件或 Redis 加载指定手机号的登录凭证

        Returns:
            (token, sid, meddy_id) 或 (None, None, None)
        """
        self.d = None
        self.tid = None
        self.tid_expire = None
        self.province_bound = ''
        self.city_bound = ''
        self.checked_at = ''
        self.check_status = ''
        self.vip_time = ''
        self.vip_status = ''
        self.refresh_token = ''
        self.protocol = ''
        set_active_d('')  # 先重置，避免同 worker 上个账号的 d 残留
        set_active_tid('')
        set_active_protocol('')  # 重置协议档，避免同 worker 上个 iOS 账号的协议残留
        if self.use_redis:
            # Redis 存储
            try:
                credential_json = self.redis_client.hget(self.redis_key, self.phone)
                if not credential_json:
                    return None, None, None

                cred = json.loads(credential_json)
                token = cred.get('token')
                sid = cred.get('sid')
                meddy_id = cred.get('meddy_id')
                saved_at = cred.get('saved_at')

                # 更新内存中的凭证
                self.token = token
                self.sid = sid
                self.meddy_id = meddy_id
                self.d = cred.get('d')
                self.device_id = cred.get('device_id')
                self.cred_source = cred.get('source', '') or ''
                self.tid = cred.get('tid')
                self.tid_expire = cred.get('tid_expire')
                self.refresh_token = cred.get('refresh_token', '') or ''
                self.province_bound = cred.get('province', '') or ''
                self.city_bound = cred.get('city', '') or ''
                self.checked_at = cred.get('checked_at', '') or ''
                self.check_status = cred.get('check_status', '') or ''
                self.vip_time = cred.get('vip_time', '') or ''
                self.vip_status = cred.get('vip_status', '') or ''
                self.proxy_url = cred.get('proxy_url', '') or ''
                self.protocol = (cred.get('protocol', '') or '').strip().lower()
                set_active_protocol(self.protocol)  # 账号协议档：'ios' 走 iOS 签名，空/android 走默认安卓
                set_active_d(self.d)  # 设为当前请求使用的 d
                set_active_tid(self.tid)
                set_active_meddy(meddy_id)   # 真机 80/80 带账号级 meddyid

                log_info(f"✓ 找到已保存的凭证 (手机号: {self.phone}, 保存时间: {saved_at})")
                return token, sid, meddy_id

            except Exception as e:
                log_info(f"✗ 加载凭证失败: {e}")
                return None, None, None
        else:
            # 文件存储
            if not os.path.exists(self.credentials_file):
                return None, None, None

            try:
                with open(self.credentials_file, 'r', encoding='utf-8') as f:
                    all_credentials = json.load(f)

                # 获取当前手机号的凭证
                cred = all_credentials.get(self.phone)
                if not cred:
                    return None, None, None

                token = cred.get('token')
                sid = cred.get('sid')
                meddy_id = cred.get('meddy_id')
                saved_at = cred.get('saved_at')

                # 更新内存中的凭证
                self.token = token
                self.sid = sid
                self.meddy_id = meddy_id
                self.d = cred.get('d')
                self.device_id = cred.get('device_id')
                self.refresh_token = cred.get('refresh_token', '') or ''
                self.tid = cred.get('tid')
                self.tid_expire = cred.get('tid_expire')
                self.province_bound = cred.get('province', '') or ''
                self.city_bound = cred.get('city', '') or ''
                self.checked_at = cred.get('checked_at', '') or ''
                self.check_status = cred.get('check_status', '') or ''
                self.vip_time = cred.get('vip_time', '') or ''
                self.vip_status = cred.get('vip_status', '') or ''
                self.proxy_url = cred.get('proxy_url', '') or ''
                self.protocol = (cred.get('protocol', '') or '').strip().lower()
                set_active_protocol(self.protocol)  # 账号协议档：'ios' 走 iOS 签名，空/android 走默认安卓
                set_active_d(self.d)  # 设为当前请求使用的 d
                set_active_tid(self.tid)
                set_active_meddy(meddy_id)   # 真机 80/80 带账号级 meddyid

                log_info(f"✓ 找到已保存的凭证 (手机号: {self.phone}, 保存时间: {saved_at})")
                return token, sid, meddy_id

            except Exception as e:
                log_info(f"✗ 加载凭证失败: {e}")
                return None, None, None

    def refresh_session(self, province=None, city=None):
        """读取 Redis 会话并刷新，仅在原会话未被替换时合并回写。"""
        if not self.use_redis:
            return False, {}, '自动刷新会话仅支持 Redis 凭证'
        token, sid, _ = self.load_credentials()
        refresh_token = self.refresh_token
        if not token or not sid:
            return False, {}, '账号缺少 token 或 sid，无法刷新会话'
        if not isinstance(refresh_token, str) or not refresh_token.strip():
            return False, {}, '账号凭证缺少 refresh_token，请检查登录响应及凭证保存'
        self.apply_location(province, city)
        proxies = self.get_login_proxy(is_send_code=False) if USE_PROXY else None
        success, data, message = login_session_refresh(
            token, sid, refresh_token, d=self.d or '', proxies=proxies)
        if not success:
            return False, {}, message
        if not isinstance(data, dict):
            return False, {}, '刷新响应格式异常，未更新本地凭证'
        new_sid = data.get('sid')
        new_refresh_token = data.get('refreshToken')
        if not isinstance(new_sid, str) or not new_sid.strip() or not isinstance(new_refresh_token, str) or not new_refresh_token.strip():
            return False, {}, '刷新响应缺少有效 sid 或 refreshToken，未更新本地凭证'
        for attempt in range(3):
            try:
                with self.redis_client.pipeline() as pipeline:
                    pipeline.watch(self.redis_key)
                    raw = pipeline.hget(self.redis_key, self.phone)
                    current = json.loads(raw) if raw else {}
                    if (current.get('token'), current.get('sid'), current.get('refresh_token')) != (token, sid, refresh_token):
                        return False, {}, '账号登录凭证已被其他请求更新，本次刷新结果未回写，请重新读取凭证'
                    current.update(sid=new_sid, refresh_token=new_refresh_token)
                    pipeline.multi()
                    pipeline.hset(self.redis_key, self.phone, json.dumps(current, ensure_ascii=False))
                    pipeline.execute()
                self.sid = new_sid
                self.refresh_token = new_refresh_token
                return True, data, message
            except redis.WatchError:
                continue
        return False, {}, '凭证并发更新频繁，本次刷新结果未回写，请重新读取凭证'

    @retry_on_network_error(max_attempts=3, base_delay=1.0)
    def check_login_status(self) -> Tuple[bool, Optional[Dict]]:
        """
        检查当前登录状态是否有效（带网络重试）

        使用获取账号信息接口测试: GET /bff/member/user/portal/info?scene=1

        Returns:
            (is_valid, user_info)

        Raises:
            NetworkError: 网络连接问题（已重试失败）
            AuthenticationError: 认证失败（凭证失效）
            ServerError: 服务器错误（已重试失败）
        """
        # iOS 账号只有 sid（无 token，签名时 token 以空串入签）；安卓仍要求 token+sid
        if not self.sid or (not self.token and getattr(self, 'protocol', '') != 'ios'):
            return False, None

        path = '/bff/member/user/portal/info'
        params = {'scene': '1'}

        # 构建请求头
        headers = build_headers(
            self.token,
            sid=self.sid,
            body=None,
            method='GET',
            path=path,
            query_params=params
        )
        headers['Host'] = 'api2.mcd.cn'

        # 发送请求（使用代理和失败处理）
        url = API2_BASE + path
        response = self._make_request_with_proxy('GET', url, headers=headers, params=params)
        # 检查 HTTP 状态码
        response.raise_for_status()  # 会抛出 HTTPError

        # 解析响应
        try:
            result = response.json()
        except ValueError as e:
            raise LoginError(f"响应格式错误: {e}")

        # 检查业务状态
        if result.get('success'):
            data = result.get('data', {})
            user_info = {
                'phone': data.get('phoneNumber', ''),
                'name': data.get('fullName', ''),
                'points': data.get('availablePoints', '0'),
                'meddy_id': data.get('meddyId', ''),
                'identity': data.get('identityName', '')
            }
            return True, user_info
        else:
            # 业务失败，判断是否为认证问题
            error_code = str(result.get('code'))
            error_msg = result.get('message', '未知错误')

            # 常见的认证失败错误码（根据实际 API 调整       ）
            auth_error_codes = ['401']

            if error_code in auth_error_codes or '登录失效' in error_msg.lower() or '重新登录' in error_msg.lower:
                raise AuthenticationError(f"认证失败: {error_msg} (code: {error_code})")
            else:
                # 其他业务错误
                raise LoginError(f"业务错误: {error_msg} (code: {error_code})")

    def do_login(self, verify_code: str) -> Tuple[bool, str]:
        """
        执行登录流程（需要先调用 send_verify_code）

        Args:
            verify_code: 6位短信验证码

        Returns:
            (success, message)
        """
        if len(verify_code) != 6:
            return False, "验证码必须是6位数字"

        if not self.token:
            return False, "请先调用 send_verify_code 获取 token"

        log_info(f"\n正在登录 (手机号: {self.phone})...")
        proxies = self._get_proxy_dict()
        success, sid, meddy_id, refresh_token, message = login(
            self.phone, verify_code, self.token, proxies=proxies)

        if success:
            # 保存凭证（含 refreshToken：用于 session/refresh 校验；11-24 实测救不回被顶登录）
            self.refresh_token = refresh_token or self.refresh_token
            self.save_credentials(self.token, sid, meddy_id, refresh_token=refresh_token)
            return True, "登录成功"
        else:
            return False, message

    def send_verify_code(self, force_new_device: bool = False) -> Tuple[bool, str]:
        """
        发送验证码（会自动生成并激活 token）

        Args:
            force_new_device: 是否强制生成新设备（默认 False，优先使用已保存的 token）

        Returns:
            (success, message)
        """
        log_info(f"\n发送验证码到 {self.phone}...")
        if not self.token:
            self.load_credentials()

        # 1. 绑定设备：token/d 来自设备池(一设备一套固定值)。force_new_device=True 换新设备。
        log_info("  [1/3] 绑定设备(设备池固定 token+d)...")
        self.ensure_device(force_new=force_new_device)
        if not self.token:
            return False, "无可用设备(设备池空)，请先 refill 补池"

        # 2. 激活 tid：7天有效,过期/换设备自动刷新(用时激活,不在造设备时)
        log_info("  [2/3] 激活 tid(7天有效,自动复用/刷新)...")
        self.ensure_tid(force=force_new_device)

        # 3. 发送验证码
        log_info("  [3/3] 发送验证码...")
        proxies = self._get_proxy_dict()
        success, message = send_verification_code(self.phone, self.token, proxies=proxies)
        if not success:
            return False, f"发送验证码失败: {message}"

        return True, "验证码已发送"

    def ensure_login(self, auto_relogin: bool = False, force_new_device: bool = False) -> Tuple[Optional[str], Optional[str], Optional[str]]:
        """
        确保已登录状态（智能区分网络问题和凭证失效）

        1. 尝试加载已保存的凭证
        2. 验证凭证是否有效（带网络重试）
        3. 如果无效且 auto_relogin=True，自动重新登录

        Args:
            auto_relogin: 如果凭证失效，是否自动重新登录（需要手动输入验证码）
            force_new_device: 重新登录时是否强制生成新设备（默认 False，使用原设备信息）

        Returns:
            (token, sid, meddy_id) 或 (None, None, None)
        """
        log_info("=" * 80)
        log_info(f"检查登录状态 (手机号: {self.phone})")
        log_info("=" * 80)

        # 1. 尝试加载已保存的凭证
        token, sid, meddy_id = self.load_credentials()

        if token and sid:
            # 2. 验证凭证是否有效
            log_info("\n验证登录状态...")

            try:
                is_valid, user_info = self.check_login_status()

                if is_valid:
                    log_info("\n✅ 登录状态有效")
                    log_info("-" * 80)
                    log_info(f"手机号: {user_info['phone']}")
                    log_info(f"昵称: {user_info['name']}")
                    log_info(f"积分: {user_info['points']}")
                    log_info(f"身份: {user_info['identity']}")
                    log_info(f"MeddyId: {user_info['meddy_id']}")
                    log_info("-" * 80)
                    return self.token, self.sid, self.meddy_id

            except AuthenticationError as e:
                # 凭证确实失效
                log_info(f"\n✗ 登录状态已失效: {e}")
                if not auto_relogin:
                    log_info("提示: 调用 send_verify_code() 和 do_login() 重新登录")
                    return None, None, None

            except (NetworkError, ServerError) as e:
                # 网络问题或服务器错误
                log_info(f"\n⚠️  无法验证登录状态: {e}")
                log_info("提示: 网络连接问题，请检查网络后重试")

                # 网络问题时，不清空凭证，返回现有凭证
                # （后续请求可能会成功）
                return self.token, self.sid, self.meddy_id

            except Exception as e:
                # 未预期的错误
                log_info(f"\n❌ 验证登录状态时发生未知错误: {e}")
                return None, None, None

        else:
            log_info("\n✗ 未找到已保存的凭证")
            if not auto_relogin:
                log_info("提示: 调用 send_verify_code() 和 do_login() 进行登录")
                return None, None, None

        # 3. 自动重新登录
        if auto_relogin:
            log_info("\n" + "=" * 80)
            log_info("开始重新登录流程")
            log_info("=" * 80)

            try:
                # 发送验证码（新账号或强制新设备时生成新token，否则使用原token）
                success, message = self.send_verify_code(force_new_device=force_new_device)
                if not success:
                    log_info(f"\n❌ {message}")
                    return None, None, None

                log_info(f"\n✅ {message}")

                # 等待用户输入验证码
                verify_code = input("\n请输入6位验证码: ").strip()

                # 执行登录
                success, message = self.do_login(verify_code)
                if not success:
                    log_info(f"\n❌ {message}")
                    return None, None, None

                log_info(f"\n✅ {message}")
                return self.token, self.sid, self.meddy_id

            except (NetworkError, ServerError) as e:
                log_info(f"\n❌ 登录失败: {e}")
                log_info("提示: 网络连接问题，请稍后重试")
                return None, None, None

        return None, None, None

    def get_credentials(self) -> Tuple[Optional[str], Optional[str], Optional[str]]:
        """
        获取当前内存中的凭证

        Returns:
            (token, sid, meddy_id)
        """
        return self.token, self.sid, self.meddy_id

    def clear_credentials(self) -> None:
        """
        [已禁用删除] 按业务要求:任何情况下都不删除存储里的登录凭证、也不清空 token/sid。
        本方法保留以兼容旧调用,但【只重置内存引用,不动 Redis/文件里的凭证】。
        如需真正删除,请人工在 Redis 操作,代码里禁止。
        """
        log_info(f"⚠️  clear_credentials 被调用(手机号 {self.phone}) —— 按规则不删除存储凭证,仅重置内存引用")
        # 仅重置内存引用(不写回、不删除存储;避免影响已登录凭证)
        self.token = None
        self.sid = None
        self.meddy_id = None


if __name__ == '__main__':
    LoginManager('16752934813').ensure_login(True)
