#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
重构后的 Flask API
通用接口: /api/mcd/<function_name>
登录接口: /api/login/*
"""
import re
import logging
import subprocess
import sys
import traceback

from flask import Flask, request, jsonify, g
import mcd_api
import json
import os
import redis
from datetime import datetime
import inspect
import time
import requests
from config import (CODE_DIR, LOG_DIR, REDIS_SET_URL, USE_PROXY, CAPTCHA_LOGIN_CONFIG, make_redis,
                    MERCHANT_ID_DEFAULT, PROXY_SOURCE_DEFAULT, CREDENTIALS_KEY_TMPL, GLOBAL_FIXED_IPS)
from login_manager import LoginManager, login_refresh
import utils

app = Flask(__name__)

# 2026-12-14 实验开关：造 d 时是否不带代理（农场用自己出口造）。
# 老板要验证 707053 是不是「d 出生 IP」造成的；默认 0 = 带代理造（正常线上行为）。
D_NO_PROXY = str(os.environ.get('MCD_D_NO_PROXY') or '') == '1'

# ========== 全局单例 ==========
# 全局单例实例（避免每次请求都重新初始化）
_failure_handler = None
_proxy_pool = None
_binding_manager = None

def get_proxy_pool():
    """获取全局 ProxyPool 单例"""
    global _proxy_pool
    if _proxy_pool is None:
        from proxy_pool import ProxyPool
        _proxy_pool = ProxyPool()
    return _proxy_pool

def get_binding_manager():
    """获取全局 AccountProxyBinding 单例"""
    global _binding_manager
    if _binding_manager is None:
        from account_proxy_binding import AccountProxyBinding
        # 传入 ProxyPool 单例，避免重复初始化
        _binding_manager = AccountProxyBinding(proxy_pool=get_proxy_pool())
    return _binding_manager

def get_failure_handler():
    """获取全局 ProxyFailureHandler 单例"""
    global _failure_handler
    if _failure_handler is None:
        from proxy_failure_handler import ProxyFailureHandler
        # 传入 ProxyPool 和 AccountProxyBinding 单例，避免重复初始化
        _failure_handler = ProxyFailureHandler(
            proxy_pool=get_proxy_pool(),
            binding_manager=get_binding_manager()
        )
    return _failure_handler

CONTROL_CHAR_RE = re.compile(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\xff]')

class NoiseFilter(logging.Filter):
    def filter(self, record):
        msg = record.getMessage()
        # 1) 过滤协议层扫描产生的乱码/畸形请求
        if CONTROL_CHAR_RE.search(msg):
            return False
        if 'Bad request version' in msg or 'Invalid HTTP version' in msg:
            return False
        # 2) 过滤 /api/mcd/ 下未知接口产生的 404
        if record.args and len(record.args) >= 2:
            requestline = str(record.args[0])
            code = str(record.args[1])
            if '/api/mcd/' in requestline and code == '404':
                return False
        return True

# 配置日志输出（确保 print 和日志都能输出）
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),  # 输出到标准输出（会被 crontab 重定向）
        # logging.FileHandler(os.path.join(LOG_DIR, 'mcd_server.log'), encoding='utf-8')  # 同时写入文件
    ]
)

# 配置 Flask 和 werkzeug 日志
app.logger.setLevel(logging.INFO)
werkzeug_logger = logging.getLogger('werkzeug')
werkzeug_logger.addFilter(NoiseFilter())
werkzeug_logger.setLevel(logging.INFO)

# 使用 Redis 存储的 LoginManager
login_manager_cache = {}

def get_login_manager(phone, city=None, province=None, merchant_id=None, proxy_source=None):
    """获取或创建指定手机号的 LoginManager 实例（使用 Redis）"""
    merchant_id = merchant_id or MERCHANT_ID_DEFAULT
    proxy_source = proxy_source or PROXY_SOURCE_DEFAULT
    # 缓存 key 含 商户/城市/省份/代理源，避免不同参数共享实例(凭证 key 随商户不同)
    cache_key = f"{phone}:{merchant_id}:{city}:{province}:{proxy_source}"

    if cache_key not in login_manager_cache:
        # 传入全局单例，避免重复初始化
        manager = LoginManager(
            phone,
            use_redis=True,
            city=city,  # 传递城市参数
            merchant_id=merchant_id, province=province, proxy_source=proxy_source,
            proxy_pool=get_proxy_pool(),
            binding_manager=get_binding_manager(),
            failure_handler=get_failure_handler()
        )
        login_manager_cache[cache_key] = manager
    manager = login_manager_cache[cache_key]
    # 请求级固定代理覆盖不跨请求残留；需要固定的调用方取到 manager 后再 set
    manager.fixed_proxy_override = ''
    return manager


def _request_fixed_proxy(data):
    """注册任务传入的固定代理（一条号绑定一条长效 IP）；无则返回空串。"""
    raw = str((data or {}).get('fixed_proxy') or '').strip()
    if not raw:
        return ''
    if not raw.startswith(('http://', 'https://')):
        raw = 'http://' + raw
    return raw


def _get_login_manager_with_fixed(phone, city=None, province=None, merchant_id=None,
                                  proxy_source=None, data=None):
    """取 LoginManager 并注入请求级固定代理。老调用不传 fixed_proxy 时行为不变。"""
    manager = get_login_manager(phone, city, province, merchant_id, proxy_source)
    fixed = _request_fixed_proxy(data)
    if fixed:
        manager.fixed_proxy_override = fixed
    return manager, fixed


def _fixed_proxy_geo(fixed_url, fallback_province='', fallback_city=''):
    """经固定代理探测真实出口并解析归属省市；探测失败也不阻断，返回空让调用方兜底。"""
    if not fixed_url:
        return '', fallback_province or '', fallback_city or ''
    exit_ip = ''
    try:
        exit_ip = utils.probe_exit_ip(fixed_url, timeout=5)
    except Exception:
        exit_ip = ''
    if not exit_ip:
        return '', fallback_province or '', fallback_city or ''
    try:
        utils.remember_proxy_exit(fixed_url.split('//')[-1], exit_ip)
        prov = utils.get_proxy_exit_province(exit_ip, resolve=True) or ''
        city = utils.get_proxy_exit_city(exit_ip, resolve=True) or ''
        if prov in getattr(utils, '_MUNICIPALITIES', set()):
            city = prov
        return exit_ip, prov or fallback_province or '', city or fallback_city or ''
    except Exception:
        return exit_ip, fallback_province or '', fallback_city or ''


def _biz_params(src):
    """从请求参数(dict/args)取 商户/省份/代理源 3 个新参数(缺省走 config 默认)。返回 (province, merchant_id, proxy_source)。"""
    get = src.get
    return (get('province'),
            get('merchant_id') or MERCHANT_ID_DEFAULT,
            get('proxy_source') or PROXY_SOURCE_DEFAULT)

# 配置
CREDENTIALS_FILE = 'data/credentials.json'

# 授权身份 复用（2026-12-06 老板定）：一次取码（0.3 积分）换来的 openid，
# 可以给多个手机号发码/绑定；上限 N 个号后强制换码，避免授权维度风控。
WX_OPENID_KEY = 'mkt:wxopenid:{openid}'
WX_OPENID_REUSE_MAX = 3
# 复用状态有效期（2026-12-07 老板定：20 分钟）：接码平台号池差，经常十几分钟才放一个号，
# 原来 15 分钟不够用，两次取号间隔一超就失效、白花一次取码费。
WX_OPENID_REUSE_TTL = int(os.getenv('WX_OPENID_REUSE_TTL', '1200'))
# 「D与账号一致」现造 D 后必须等老化再发码：实测出生 30 秒内必挂 707053，
# 60 秒起正常，这里按 D 池同一口径留到 90 秒稳一点；提取代理时已把时长提到 10 分钟。
D_SAME_MIN_AGE = int(os.getenv('MCD_D_SAME_MIN_AGE', '90'))


def _wait_d_age(created_at, phone=''):
    """等 D 出生满 D_SAME_MIN_AGE 秒；created_at=0 表示用熟 D，不等。"""
    if not created_at or D_SAME_MIN_AGE <= 0:
        return
    remain = D_SAME_MIN_AGE - (time.time() - created_at)
    if remain > 0:
        app.logger.info(f'[wx_prepare] {phone} 等新造 D 老化 {remain:.1f}s（阈值 {D_SAME_MIN_AGE}s）')
        time.sleep(remain)


def _d_gen_fail_message(last, tries, candidates, city_mismatch, exit_used, province, city):
    """还原「未生成 D」的真实原因，避免误报成『生成 D 失败（已试 3 次）』。"""
    req = city or province or '未指定城市'
    if tries == 0:
        if city_mismatch and not exit_used:
            return f'无可用同城代理：尝试 {candidates} 个代理出口，均城市不符（要求 {req}）'
        if exit_used and not city_mismatch:
            return f'无可用代理：尝试 {candidates} 个代理出口，均已被占用'
        if last:
            return f'无可用代理（要求 {req}）：{last}'
        return f'无可用代理（要求 {req}）'
    return f'生成 D 失败（已试 {tries} 次）：{last or "未知错误"}'

# ========== 验证码(滑块)登录队列/冻结 ==========
_cap_redis = make_redis()  # 带超时/重试/keepalive

# 启动时把代理源默认配置补进 Redis(mkt:prod:<默认商户>:proxy),只补缺失不覆盖已改的。
try:
    utils.seed_proxy_sources(MERCHANT_ID_DEFAULT)
except Exception as _e:
    print(f'⚠️  seed 代理源跳过: {_e}', flush=True)
# 注:自动加白名单放在 start_gunicorn() 启动前只跑一次(避免每个 gunicorn worker 都探测/加一遍)。


def _freeze_key(phone):
    return CAPTCHA_LOGIN_CONFIG['freezing_key'].format(phone=phone)


def _status_key(phone):
    return CAPTCHA_LOGIN_CONFIG['status_key'].format(phone=phone)


def is_frozen(phone):
    """账号是否处于验证码登录冻结期"""
    return _cap_redis.exists(_freeze_key(phone)) == 1


def enqueue_login(phone, city=None, force_new_device=False, province=None, merchant_id=None,
                  proxy_source=None, pinned_proxy=''):
    """冻结账号(兜底TTL) + 入队交给 captcha_login_worker + 置 queued 状态。
    province/merchant_id/proxy_source 一并入队,worker 发码时用同一商户(凭证 key 一致)、同一代理源/地域。"""
    _cap_redis.setex(_freeze_key(phone), CAPTCHA_LOGIN_CONFIG['freeze_ttl'], '1')
    # 入队即置处理心跳：防"刚入队还没被 worker 取走"时被业务接口误判僵尸解冻；worker 取到后会持续刷新
    _cap_redis.setex(_processing_key(phone), CAPTCHA_LOGIN_CONFIG['processing_ttl'], str(int(time.time())))
    _cap_redis.setex(_status_key(phone), CAPTCHA_LOGIN_CONFIG['status_ttl'],
                     json.dumps({'status': 'queued', 'msg': '已入队', 'ts': int(time.time())}, ensure_ascii=False))
    _cap_redis.rpush(CAPTCHA_LOGIN_CONFIG['queue_key'],
                     json.dumps({'phone': phone, 'city': city, 'force_new_device': force_new_device,
                                 'province': province, 'merchant_id': merchant_id or MERCHANT_ID_DEFAULT,
                                 'proxy_source': proxy_source or PROXY_SOURCE_DEFAULT,
                                 # pinned_proxy：现场造设备时钉住的出口（发码必须同 IP）
                                 'pinned_proxy': pinned_proxy or ''}, ensure_ascii=False))


def unfreeze_login(phone):
    _cap_redis.delete(_freeze_key(phone))


def _processing_key(phone):
    return CAPTCHA_LOGIN_CONFIG['processing_key'].format(phone=phone)


def worker_alive():
    """worker 进程是否在跑（全局心跳未过期）"""
    return _cap_redis.exists(CAPTCHA_LOGIN_CONFIG['worker_alive_key']) == 1


def processing_exists(phone):
    """该账号是否正在被 worker 处理/排队（按手机号的处理心跳未过期）"""
    return _cap_redis.exists(_processing_key(phone)) == 1


def _status_of(phone):
    raw = _cap_redis.get(_status_key(phone))
    if not raw:
        return None
    try:
        return json.loads(raw).get('status')
    except Exception:
        return None


# ========== 登录相关接口 ==========

def _device_via_proxy(lm, attempts=3):
    """用短效代理向 173 农场申请数美设备指纹 d（注册任务「D 值过代理」）。

    实现在 d_farm.fetch_d_for_login（放那边是为了能脱离 flask 单测）。
    """
    from d_farm import fetch_d_for_login
    return fetch_d_for_login(lm, attempts=attempts, timeout=15)


# ========== 任务级 d 预热池（2026-11-30） ==========
# 为什么要有它：农场刚造出来的 d 拿去发码，数美判「环境异常」707053。
# 实测门槛（2026-11-30，同一号同一代理）：3s/8s/15s/30s 全 707053，60s 起正常。
# 所以 d 不能等发码时才造 —— 注册任务一开始就异步按「任务 + 省份/城市」预造一批，
# 靠取号/排队的自然耗时完成老化；发码时直接 pop 一个早就够老的。
#
# 与后台 D 值池的区别（用户 2026-11-30 定）：
#   后台池的 d 是在农场自己的出口上造的，出生地与账号属地无关，注册出来的号一天就掉线；
#   这里每个 d 都用**任务省份/城市的一条代理**去造，出生地正确。
# 代理用完即死没关系 —— 实测「d 出生 IP ≠ 发码 IP」不影响发码，所以发码不再 pin 代理。
DPREP_MIN_AGE = int(os.getenv('MCD_DPREP_MIN_AGE', '60'))    # d 至少放多少秒才能用
DPREP_TTL = int(os.getenv('MCD_DPREP_TTL', str(2 * 3600)))   # 任务级列表过期（任务停了就自动丢）


def _dprep_key(merchant_id, task_id):
    return 'mkt:prod:%s:dprep:%s' % (merchant_id, task_id)


def _prep_one_d(lm):
    """造 1 个 d：取该城市一条新代理 → 农场带 ?proxy 生成。返回 dict（含 born_at）。

    is_send_code=True 本身就会强制换新代理，所以同一个 lm 连续调就是「一个 d 一条代理」。
    """
    from d_farm import fetch_d_for_login
    dev, px = fetch_d_for_login(lm, attempts=2, timeout=15)
    dev['born_at'] = time.time()
    dev['proxy'] = px
    return dev


def _prepare_d_worker(merchant_id, task_id, province, city, count, proxy_source, min_age):
    """后台线程：把 count 个 d 造进任务列表（FIFO：LPUSH 入头、RPOP 取尾=最老）。"""
    key = _dprep_key(merchant_id, task_id)
    ok = fail = 0
    # ⚠️ LoginManager 只接受「11 位手机号」或 `acc_` 前缀的内部编号（login_manager.py:177），
    #    这里只是拿它当凭证/代理绑定用的 key，不会真登录，所以用 acc_prep_ 前缀的假编号。
    #    （2026-11-30 线上踩过：写成 'prep_90' 直接抛 ValueError，整个预热池静默失效，
    #      每个号都退回「现场造 + 等 60 秒」。）
    try:
        lm = LoginManager('acc_prep_%s' % task_id, use_redis=True, city=city or None,
                          province=province or None, merchant_id=str(merchant_id),
                          proxy_source=proxy_source)
    except Exception as e:
        app.logger.error(f"[prepare_d] task={task_id} 初始化 LoginManager 失败: {e}")
        return
    for i in range(count):
        try:
            dev = _prep_one_d(lm)
            dev['province'] = province or ''
            dev['city'] = city or ''
            _cap_redis.lpush(key, json.dumps(dev, ensure_ascii=False))
            _cap_redis.expire(key, DPREP_TTL)
            ok += 1
            app.logger.info(f"[prepare_d] task={task_id} [{i + 1}/{count}] ✓ d={dev['d'][:16]}… "
                            f"proxy={dev['proxy']}")
        except Exception as e:
            fail += 1
            app.logger.warning(f"[prepare_d] task={task_id} [{i + 1}/{count}] ✗ {e}")
            # 连续失败说明这个城市取不到代理/农场挂了，别把线程耗死
            if fail >= 3 and ok == 0:
                app.logger.error(f"[prepare_d] task={task_id} 连续 {fail} 次失败，放弃预热"
                                 f"（该号会走现场造 d + 等待 {min_age}s 的兜底）")
                break
    app.logger.info(f"[prepare_d] task={task_id} 结束：成功 {ok} 失败 {fail}（列表={_cap_redis.llen(key)}）")


def _pop_ready_d(merchant_id, task_id, min_age):
    """从任务列表取一个「已经放够 min_age 秒」的 d；没有就返回 None。

    FIFO：列表尾是最早造的。尾部那个都还没够老 → 整批都没够老，直接返回 None。
    坏数据（json 解析失败）直接丢弃，不卡住后面。
    """
    key = _dprep_key(merchant_id, task_id)
    for _ in range(5):      # 最多跳过 5 条坏数据
        raw = _cap_redis.rpop(key)
        if not raw:
            return None
        try:
            item = json.loads(raw)
        except Exception:
            continue
        if not isinstance(item, dict) or not item.get('d'):
            continue
        age = time.time() - float(item.get('born_at') or 0)
        if age >= min_age:
            item['_age'] = int(age)
            return item
        # 太新：放回尾部（下次还是它最先被取），并结束本次查询
        _cap_redis.rpush(key, raw)
        return None
    return None


# ========== 接码平台测试（后台「接码测试」tab） ==========
# 复用注册脚本同款适配层（sms_providers.py / register_worker.LingyunSms），
# 保证后台测到的取号/取码行为 = 注册任务真实行为。配置由平台从库里读好后传过来，
# 不落库、不写 Redis；出网仍走 94（直连，与注册脚本一致）。

SMS_TEST_DIR = '/home/pi/work/mcd_order_client'
if os.path.isdir(SMS_TEST_DIR) and SMS_TEST_DIR not in sys.path:
    sys.path.insert(0, SMS_TEST_DIR)


def _sms_test_provider(body):
    """按平台配置构造接码适配器。返回 (sms, err_msg)。"""
    provider = str(body.get('provider') or 'lingyun').strip().lower()
    plat = {
        'provider': provider,
        'api_key': str(body.get('api_key') or '').strip(),
        'keyword': str(body.get('keyword') or '麦当劳').strip(),
        'extra': str(body.get('extra') or '').strip(),
        'cookie': str(body.get('cookie') or '').strip(),
    }
    try:
        if provider in ('', 'lingyun'):
            from register_worker import LingyunSms
            return LingyunSms(api_key=plat['api_key'], keyword=plat['keyword'],
                              cookie=plat['cookie']), ''
        from sms_providers import make_provider, mask_private
        return make_provider(plat), ''
    except Exception as e:
        try:
            from sms_providers import mask_private
            msg = mask_private(str(e))
        except Exception:
            msg = str(e)
        return None, msg


@app.route('/api/sms/take', methods=['POST'])
def sms_take():
    """后台接码测试：取号。body: {provider, api_key, keyword, extra, cookie}
    返回 {success, data:{order_no, number}, message}。出错文案脱敏。"""
    body = request.get_json(silent=True) or {}
    sms, err = _sms_test_provider(body)
    if err:
        return jsonify({'success': False, 'message': err}), 400
    try:
        order_no, number = sms.create_order()
        return jsonify({'success': True,
                        'data': {'order_no': str(order_no), 'number': str(number)},
                        'message': ''})
    except Exception as e:
        try:
            from sms_providers import mask_private
            msg = mask_private(str(e))
        except Exception:
            msg = str(e)
        app.logger.warning(f'[sms_test] 取号失败 provider={body.get("provider")}: {msg}')
        return jsonify({'success': False, 'message': msg}), 400


@app.route('/api/sms/code', methods=['POST'])
def sms_code():
    """后台接码测试：查验证码。
    body: {provider, api_key, keyword, extra, cookie, order_no, timeout(秒)}
    返回 {success, data:{code}, message}。code 为空 = 等待中/超时（不算失败）。"""
    body = request.get_json(silent=True) or {}
    order_no = str(body.get('order_no') or '').strip()
    if not order_no:
        return jsonify({'success': False, 'message': '缺少订单号'}), 400
    try:
        timeout = max(3, min(int(body.get('timeout') or 60), 80))  # 压在 gunicorn --timeout 100 内
    except Exception:
        timeout = 60
    sms, err = _sms_test_provider(body)
    if err:
        return jsonify({'success': False, 'message': err}), 400
    try:
        code = sms.poll_code(order_no, timeout=timeout)
        return jsonify({'success': True, 'data': {'code': str(code or '')}, 'message': ''})
    except Exception as e:
        try:
            from sms_providers import mask_private
            msg = mask_private(str(e))
        except Exception:
            msg = str(e)
        app.logger.warning(f'[sms_test] 查码失败 provider={body.get("provider")}: {msg}')
        return jsonify({'success': False, 'message': msg}), 400


@app.route('/api/login/prepare_d', methods=['POST'])
def login_prepare_d():
    """注册任务启动时预先造一批 d（异步，立刻返回）。

    body: {task_id, merchant_id, province, city, count, proxy_source}
    每个 d 都用该省份/城市的一条代理去农场造，出生地就是账号属地；造完入任务级列表
    mkt:prod:{merchant}:dprep:{task_id}（FIFO + 2h 过期，任务停了自动丢）。
    发码时 send_code 从这里 pop 一个早就够老的，避免「刚造出来就用」的 707053。
    """
    body = request.get_json(silent=True) or {}
    task_id = str(body.get('task_id') or '').strip()
    city = str(body.get('city') or '').strip()
    province, merchant_id, proxy_source = _biz_params(body)   # province 也从 body 取
    try:
        count = int(body.get('count') or 0)
    except Exception:
        count = 0
    if not task_id or count <= 0:
        return jsonify({'success': False, 'message': '缺少 task_id 或 count'}), 400
    count = min(count, 60)   # 单次上限：一个任务最多预造 60 个，防手滑
    key = _dprep_key(merchant_id, task_id)
    existing = _cap_redis.llen(key)
    # 同一任务重复下单（脚本重连/重启）时不重复造：已有够多就直接返回
    if existing >= count:
        app.logger.info(f"[prepare_d] task={task_id} 已有 {existing} 个，跳过")
        return jsonify({'success': True, 'data': {'queued': False, 'existing': existing,
                                                 'min_age': DPREP_MIN_AGE}})
    import threading
    threading.Thread(target=_prepare_d_worker,
                     args=(merchant_id, task_id, province, city, count - existing,
                           proxy_source, DPREP_MIN_AGE),
                     daemon=True,
                     name='prepare_d_%s' % task_id).start()
    app.logger.info(f"[prepare_d] task={task_id} 开始预造 {count - existing} 个 d "
                    f"（province={province} city={city} merchant={merchant_id}；"
                    f"已有 {existing}）")
    return jsonify({'success': True, 'data': {'queued': True, 'existing': existing,
                                             'to_make': count - existing,
                                             'min_age': DPREP_MIN_AGE}})


@app.route('/api/login/send_code', methods=['POST'])
def login_send_code():
    """发送验证码"""
    data = request.json or {}
    phone = data.get('phone')
    use_new_device = data.get('use_new_device', False)
    # fresh_device（2026-11-17 注册场景）：现场用该城市代理造一台全新设备 ——
    # 造 d 的出口 IP 与发码出口 IP 完全对齐（设备池预造的 d 是批量+随机城市造的，
    # 注册判 706070「设备环境异常」）。发码入队时带 pinned_proxy，worker 用同一代理。
    fresh_device = bool(data.get('fresh_device', False))
    # d_via_proxy（2026-11-30 注册任务「D 值过代理」）：用本次发码的短效代理去 173 农场
    # 现场申请 d，让「造 d 的出口 IP」与「发码的出口 IP」是同一个。
    # 设备池里预造的 d 是在农场自己的住宅出口生成的，与注册代理不同源，
    # 数美按 d+IP 一致性判定 → 706070「设备环境异常」。勾了这个开关就完全绕开池子。
    # 2026-12-14：默认就走「过代理现造 d」（老板定：不再作为可选项，默认都过代理）
    d_via_proxy = bool(data.get('d_via_proxy', True))
    # custom_d（2026-12-01 注册任务「指定 D 值」）：用户手填一个 d，注册单号时直接用它。
    # 优先级最高：不领设备池、不现场造、不 pin 代理。用户自己保证 d 已放够老化时间。
    custom_d = str(data.get('custom_d') or '').strip()
    # pool_d（2026-12-15）：worker 从后台 D 池领来的熟 D（出生 ≥90 秒），服务端直接用它，
    # 不再现造、不领旧设备池。语义等同 custom_d（给了 d 就不生成），只是来源不同。
    pool_d = str(data.get('pool_d') or '').strip()
    if pool_d:
        custom_d = pool_d
    city = data.get('city')  # 新增：获取城市参数
    province, merchant_id, proxy_source = _biz_params(data)  # 省份/商户ID/代理源
    # 注册任务长效代理模式：显式固定代理优先级最高，省市忽略，按代理出口自动识别
    fixed_url = _request_fixed_proxy(data)
    fixed_exit = ''
    if fixed_url:
        fixed_exit, fixed_prov, fixed_city = _fixed_proxy_geo(fixed_url, province, city)
        province = fixed_prov or province
        city = fixed_city or city
        app.logger.info(f"[send_code] {phone} 使用注册固定代理，自动属地 {province or '?'}/{city or '?'} exit={fixed_exit or '?'}")

    app.logger.info(f"[send_code] 请求参数: phone={phone}, use_new_device={use_new_device}, "
                    f"city={city}, province={province}, merchant_id={merchant_id}, proxy_source={proxy_source}")

    if not phone:
        error_msg = '缺少 phone 参数'
        app.logger.error(f"[send_code] ❌ 失败: {error_msg}")
        return jsonify({'success': False, 'message': error_msg}), 400

    # 方案①：服务器不直接发码，统一入队交给 captcha_login_worker（发码+过滑块+重发），客户端轮询 /api/login/captcha_status
    if not worker_alive():
        app.logger.error(f"[send_code] {phone} worker 未运行，拒绝入队")
        return jsonify({'success': False, 'message': '登录服务(captcha worker)未运行，请先启动 captcha_login_worker 再试'}), 503

    # 只有"真正在处理中"(有处理心跳 且 状态是排队/发码中)才不重复入队；
    # 其余情况(上次 code_sent 已发完待验证 / failed / 僵尸冻结 / 全新)都视为用户想重发 → 清旧状态并重新入队
    status = _status_of(phone)
    if is_frozen(phone) and processing_exists(phone) and status in ('queued', 'sending'):
        app.logger.info(f"[send_code] {phone} 正在处理中(status={status})，返回 queued")
        return jsonify({'success': True, 'data': {'status': status}, 'message': '该账号正在登录处理中，请轮询状态'})

    # 确保账号已绑定数美设备指纹 d：新账号自动从设备池领一个;已有但无 d 的也自动补领并写入凭证。
    # use_new_device=True 时换新设备(旧设备标记失效)。失败不阻断发码(worker 侧仍会用现有 d)。
    eff_province, eff_city = province, city
    pinned_proxy = ''
    if custom_d:
        # 外部/指定 D 值：代理仍按任务配置（含固定代理），只替换 D 字符串
        # 指定 D 值：直接用用户给的 d，token 现生成。轻校验长度，避免格式明显不对的 d 白白浪费一次发码。
        if len(custom_d) < 60:
            return jsonify({'success': False,
                            'message': '指定的 D 值格式不对（长度 %d < 60，应为一串 B 开头的设备指纹）' % len(custom_d)}), 400
        try:
            from mcd_api import set_active_d, generate_token
            _lm, _ = _get_login_manager_with_fixed(phone, city, province, merchant_id, proxy_source, data=data)
            eff_province, eff_city = _lm.apply_location(province, city)
            _lm.d = custom_d
            _lm.token = generate_token()
            try:
                set_active_d(_lm.d)
            except Exception:
                pass
            _lm._persist_device(_lm.d, '')
            if fixed_url:
                # 指定/池 D 配固定代理时，发码也必须钉同一条出口，否则 D 与出口 IP 不一致会 707053
                pinned_proxy = fixed_url
                _lm.proxy_url = fixed_url
                try:
                    _lm._update_credential({'proxy_url': fixed_url, 'exit_ip': fixed_exit or ''})
                except Exception:
                    pass
            app.logger.info(f"[send_code] {phone} 指定D值 d={custom_d[:16]}… len={len(custom_d)} "
                            f"province={eff_province} city={eff_city} pinned={pinned_proxy or '-'}")
        except Exception as e:
            app.logger.error(f"[send_code] {phone} 指定D值失败: {e}")
            return jsonify({'success': False, 'message': f'指定D值失败: {e}'}), 502
    elif d_via_proxy:
        # 2026-12-14 新方案（老板定）：每个号注册时现场造 d —— 用本次注册城市的代理去
        # 新农场 /gen 取一只 d，然后把这条代理整程钉住（造 d / 发码 / 绑定 / 假启动同一条出口）。
        # 后台 D 池不再领用；不等待「老化」——实测造出来 0 秒发码也是通的。
        # 农场失败：换代理重试 3 次；3 次都挂才把错误抛给上层。
        try:
            from mcd_api import set_active_d, generate_token
            from d_farm import fetch_d_any as _fetch_d
            _lm, _ = _get_login_manager_with_fixed(phone, city, province, merchant_id, proxy_source, data=data)
            # 「D与账号一致」：取代理时时长参数自动提升至 10 分钟（不改用户保存的配置）
            if bool(data.get('d_account_same')):
                _lm.same_ip_min_sess = 10
            eff_province, eff_city = _lm.apply_location(province, city)
            # 707053 重试（2026-12-14 老板定）：数美判的是「这个出口 IP + 这只 d」，
            # 换 d 不够，必须连出口代理一起换。worker 第二次起带 retry/avoid_proxy 进来：
            # 不再复用钉住的代理，并且跳过刚被判异常的那个出口。
            _retry_n = int(data.get('retry') or 0)
            _avoid = str(data.get('avoid_proxy') or '').strip()
            if _retry_n > 0:
                _lm.proxy_url = ''
            _dev = None
            _last = ''
            _tries = 0
            _candidates = 0
            _city_mismatch = 0
            _exit_used = 0
            _fixed_proxy = bool(_lm._fixed_proxy_url())
            for _i in range(1, 8):
                _pxy = _lm.get_login_proxy(is_send_code=True, force_new=(_i > 1 or _retry_n > 0))
                _u = (_pxy or {}).get('http') or (_pxy or {}).get('https') or ''
                if not _u:
                    _last = '取不到代理（站大爷白名单/余额？）'
                    app.logger.warning(f"[send_code] {phone} 取代理失败（第 {_i} 次）：{_last}")
                    if _i >= 3:
                        break
                    continue
                if not _u.startswith('http'):
                    _u = 'http://' + _u
                _candidates += 1
                if not _fixed_proxy and _avoid and _u == _avoid:
                    _last = '取到刚失败的同一个出口'
                    app.logger.info(f"[send_code] {phone} 取到刚失败的同一个出口 {_u}，换下一个")
                    continue
                # 2026-12-21：一号一出口 IP + 同城锁。出口被占用或城市不符就换代理，不占 D 配额。
                # 固定代理跳过这些校验：固定 IP 不换，城市不符也照用。
                _exit = utils.get_proxy_exit(_u.split('//')[-1]) or utils.probe_exit_ip(_u)
                if _exit and not _fixed_proxy:
                    utils.remember_proxy_exit(_u.split('//')[-1], _exit)
                    if not utils.exit_city_ok(_exit, city, province):
                        _city_mismatch += 1
                        _last = f'出口 {_exit} 城市不符（要求 {city or province}）'
                        app.logger.info(f"[send_code] {phone} 出口 {_exit} 城市不符，换下一个（要求 {city or province}）")
                        continue
                    if not utils.reg_exit_try_use(_exit):
                        _exit_used += 1
                        _last = f'出口 {_exit} 已被占用'
                        app.logger.info(f"[send_code] {phone} 出口 {_exit} 已被占用，换下一个")
                        continue
                _tries += 1
                try:
                    _dev = _fetch_d('' if D_NO_PROXY else _u, retries=1)
                    _dev['proxy'] = _u
                    break
                except Exception as _e:
                    _last = str(_e)[:120]
                    app.logger.warning(f"[send_code] {phone} 造 d 第 {_tries}/3 次失败（proxy={_u}）：{_last}")
                    _dev = None
                    if _tries >= 3:
                        break
            if not _dev:
                _msg = _d_gen_fail_message(_last, _tries, _candidates, _city_mismatch,
                                           _exit_used, eff_province, eff_city)
                app.logger.warning(f"[send_code] {phone} {_msg}")
                return jsonify({'success': False, 'message': _msg}), 502
            _lm.d = _dev['d']
            _lm.token = generate_token()
            _lm.device_id = str(_dev.get('device_id') or '')[:12]
            _lm.proxy_url = _dev['proxy']
            try:
                set_active_d(_lm.d)
            except Exception:
                pass
            _lm._persist_device(_lm.d, _lm.device_id)
            # 钉住的代理 + 真实出口 IP 都落进凭证：注册成功后的假启动 / 明细里的「出口 IP」都靠它
            _exit = fixed_exit or utils.get_proxy_exit(_dev['proxy'].split('//')[-1]) or ''
            try:
                _lm._update_credential({'proxy_url': _dev['proxy'], 'exit_ip': _exit})
            except Exception:
                pass
            pinned_proxy = _dev['proxy']   # 发码必须同一条出口（全程同一条）
            app.logger.info(f"[send_code] {phone} 现造D d={_lm.d[:16]}… len={len(_lm.d)} "
                            f"出生代理={pinned_proxy} city={eff_city}（不老化、直接发码）")
        except Exception as e:
            app.logger.error(f"[send_code] {phone} 现造D失败: {e}")
            return jsonify({'success': False, 'message': f'现造D失败: {e}'}), 502
    elif fresh_device:
        # 现场造设备：用该城市代理调数美 deviceprofile/v4 拿新 d，绑定到本号，
        # 并把该代理钉给 worker（发码必须同 IP，否则 IP 对齐白做）
        try:
            from local_device_gen import register_local
            _lm, _ = _get_login_manager_with_fixed(phone, city, province, merchant_id, proxy_source, data=data)
            eff_province, eff_city = _lm.apply_location(province, city)
            _pxy = _lm.get_login_proxy(is_send_code=True)
            _dev = register_local(use_proxy=False, proxies=_pxy, timeout=25)
            if not _dev:
                return jsonify({'success': False,
                                'message': '现场造设备失败（数美拒绝或代理不可用），请重试'}), 502
            _lm.d = _dev['d']
            _lm.token = _dev.get('token') or _lm.token
            _lm.device_id = str(_dev.get('smid') or '')[:12]
            try:
                from mcd_api import set_active_d
                set_active_d(_lm.d)
            except Exception:
                pass
            _lm._persist_device(_lm.d, _lm.device_id)
            _px = (_pxy or {}).get('http') or (_pxy or {}).get('https') or ''
            pinned_proxy = _px if _px.startswith('http') else (('http://' + _px) if _px else '')
            app.logger.info(f"[send_code] {phone} 现场造设备 新d={_lm.d[:16]}… model={_dev.get('model')} "
                            f"proxy={_px}（发码将钉同一出口）")
        except Exception as e:
            app.logger.error(f"[send_code] {phone} 现场造设备异常: {e}")
            return jsonify({'success': False, 'message': f'现场造设备异常: {e}'}), 502
    else:
        try:
            _lm, _ = _get_login_manager_with_fixed(phone, city, province, merchant_id, proxy_source, data=data)
            # 定本次生效省/市(没传取凭证已绑定;账号未绑定则绑定写入)
            eff_province, eff_city = _lm.apply_location(province, city)
            _d = _lm.ensure_device(force_new=use_new_device)
            app.logger.info(f"[send_code] {phone} 省市 province={eff_province} city={eff_city} "
                            f"设备绑定 d={'有' if _d else '无(池空?)'} device_id={_lm.device_id}")
        except Exception as e:
            app.logger.warning(f"[send_code] {phone} 设备/省市绑定失败(继续入队): {e}")

    _cap_redis.delete(_status_key(phone))  # 清掉上次残留的 code_sent，避免轮询误判"已发送"而实际没重发
    # 入队用【生效】省市,worker 发码按同一省市取代理
    enqueue_login(phone, city=eff_city, force_new_device=use_new_device,
                  province=eff_province, merchant_id=merchant_id, proxy_source=proxy_source,
                  pinned_proxy=pinned_proxy)
    app.logger.info(f"[send_code] {phone} 已(重新)入队验证码登录 (prev status={status})")
    # proxy 回给脚本：重试时脚本把它当 avoid_proxy 传回来，就不会又落到同一个出口
    _resp_data = {'status': 'queued', 'proxy': pinned_proxy}
    if fixed_url:
        _resp_data.update({'fixed_proxy': True, 'exit_ip': fixed_exit or '',
                           'province': eff_province or '', 'city': eff_city or ''})
    return jsonify({'success': True, 'data': _resp_data,
                    'message': '已入队，请轮询 /api/login/captcha_status'})


@app.route('/api/login/verify', methods=['POST'])
def login_verify():
    """验证登录"""
    data = request.json or {}
    phone = data.get('phone')
    verify_code = data.get('verify_code')
    city = data.get('city')  # 新增：获取城市参数
    province, merchant_id, proxy_source = _biz_params(data)

    app.logger.info(f"[login_verify] 请求参数: phone={phone}, verify_code={verify_code}, city={city}, "
                    f"province={province}, merchant_id={merchant_id}, proxy_source={proxy_source}")

    if not phone or not verify_code:
        error_msg = '缺少 phone 或 verify_code 参数'
        app.logger.error(f"[login_verify] ❌ 参数错误: {error_msg}, 收到的数据: {data}")
        return jsonify({'success': False, 'message': error_msg}), 400

    login_manager, _fixed_login = _get_login_manager_with_fixed(phone, city, province, merchant_id, proxy_source, data=data)
    login_manager.load_credentials()
    login_manager.apply_location(province, city)  # 定生效省/市 + 未绑定则绑定
    if bool(data.get('reuse_wx_state')):
        # 801003 绑定失败后不绑定登录：优先沿用 wx_prepare 暂存的同一套 token/d/代理，
        # 避免 ensure_device 从旧设备池另领一只 d 导致环境不一致。
        st_key = CREDENTIALS_KEY_TMPL.format(merchant_id=merchant_id) + ':wxbind:' + phone
        try:
            st = _cap_redis.hgetall(st_key) or {}
        except Exception:
            st = {}
        if st.get('token') and st.get('d'):
            login_manager.token = st.get('token')
            login_manager.d = st.get('d')
            if not _fixed_login and st.get('proxy_url'):
                login_manager.proxy_url = st.get('proxy_url')
            try:
                from mcd_api import set_active_d
                set_active_d(login_manager.d)
            except Exception:
                pass
            app.logger.info(f'[login_verify] {phone} 复用 wx_prepare 暂存状态 token/d/proxy 做不绑定登录')
        else:
            app.logger.warning(f'[login_verify] {phone} 未找到 wx_prepare 暂存状态，回退 ensure_device')
            login_manager.ensure_device()
    else:
        login_manager.ensure_device()  # 确保有设备指纹 d(没有则从设备池补领),否则登录会被判设备异常
    # 调用登录
    success, message = login_manager.do_login(verify_code)

    if success:
        app.logger.info(f"[login_verify] ✓ 登录成功: phone={phone}")
        login_manager.record_check('valid')  # 登录成功即记一次检测时间+状态
        # 登录成功：解冻 + 清理验证码状态
        unfreeze_login(phone)
        _cap_redis.delete(_status_key(phone))
        return jsonify({
            'success': True,
            'data': {
                'token': login_manager.token,
                'sid': login_manager.sid,
                'meddy_id': login_manager.meddy_id,
                # refreshToken：平台/注册脚本要能拿到并持久化（用于 session/refresh 校验；
                # 11-24 实测 sid 被顶后旧 rt 救不回，不能免接码恢复登录）
                'refresh_token': getattr(login_manager, 'refresh_token', '') or ''
            },
            'message': message
        })
    else:
        login_manager.record_check('invalid')  # 登录失败也记一次检测时间+状态(invalid)
        app.logger.error(f"[login_verify] ❌ 登录失败: phone={phone}, 原因: {message}")
        return jsonify({'success': False, 'message': message}), 400

def _wx_prepare_reuse(phone, openid, city, province, merchant_id, proxy_source,
                      retry_n=0, avoid_proxy='', same_ip=False,
                      fixed_proxy='', fixed_exit='', custom_d=''):
    """复用同一个授权身份 给另一个手机号发码（2026-12-06）。

    背景：一次取码花 0.3 积分，换来的 openid 是「这个授权」的身份，与手机号无关。
    号 A 绑定失败（如 801003 号已被别人绑定）时，换号 B 不必重新取码，
    直接用同一个 openid 发码即可，省一次取码费。上限 WX_OPENID_REUSE_MAX 个号。

    复用状态存在 Redis mkt:wxopenid:{openid}（token/d/used），首次 wx_prepare 写入。
    """
    if not phone:
        return jsonify({'success': False, 'message': '缺少 phone'}), 400
    okey = WX_OPENID_KEY.format(openid=openid)
    try:
        st_open = _cap_redis.hgetall(okey) or {}
    except Exception as e:
        return jsonify({'success': False, 'message': '读取复用状态失败: ' + str(e)[:100]}), 500
    token, d = st_open.get('token', ''), st_open.get('d', '')
    used = int(st_open.get('used') or 0)
    if not token:
        return jsonify({'success': False,
                        'message': 'OPENID_REUSE_INVALID:复用状态已失效（20分钟），请重新取码'}), 400
    if used >= WX_OPENID_REUSE_MAX:
        return jsonify({'success': False,
                        'message': 'OPENID_REUSE_INVALID:该授权身份已尝试 %d 个号（上限 %d），请重新取码'
                                   % (used, WX_OPENID_REUSE_MAX)}), 400
    try:
        from mcd_api import set_active_d
        lm, _ = _get_login_manager_with_fixed(
            phone, city, province, merchant_id, proxy_source,
            data={'fixed_proxy': fixed_proxy})
        if same_ip or fixed_proxy:
            lm.same_ip_min_sess = 10
        lm.load_credentials()
        lm.apply_location(province, city)
        lm.d, lm.token = '', token   # 授权链路只临时用 d 发码，凭证不留 d
        if d:
            try:
                set_active_d(d)
            except Exception:
                pass
        # 2026-12-22：「D与账号一致」换号复用时不能沿用上一个号那条代理和 D，
        # 每个号都必须现取新出口、现造新 D；707053 重试也同理。
        _fixed_proxy = lm._fixed_proxy_url()
        # 外部/指定 D：必须原样沿用，绝不因为重试/换号再现造 D，也不做造 D 老化
        if custom_d:
            if len(custom_d) < 60:
                return jsonify({'success': False, 'message': '外部 D 值格式不对（长度 < 60）'}), 400
            d = custom_d
            _device_id = st_open.get('device_id', '') or ''
            try:
                set_active_d(d)
            except Exception:
                pass
            app.logger.info(f'[wx_prepare] {phone} 复用外部D d={d[:14]}…（不造D、不老化）')
        _need_new_d = False if custom_d else bool(same_ip or retry_n > 0 or fixed_proxy)
        _pin = (st_open.get('proxy_url') or '').strip()
        if _fixed_proxy:
            _pin = _fixed_proxy
        elif _need_new_d or (avoid_proxy and _pin == avoid_proxy):
            _pin = ''
            lm.proxy_url = ''
        proxies = {}
        if _fixed_proxy:
            proxies = {'http': _fixed_proxy, 'https': _fixed_proxy}
        elif not _need_new_d:
            if _pin:
                proxies = {'http': _pin, 'https': _pin}
            else:
                _pxy = lm.get_login_proxy(is_send_code=True, force_new=(retry_n > 0))
                _u = (_pxy or {}).get('http') or (_pxy or {}).get('https') or ''
                if _u and not _u.startswith('http'):
                    _u = 'http://' + _u
                _pin = _u
                proxies = {'http': _u, 'https': _u} if _u else lm._get_proxy_dict()
        _device_id = st_open.get('device_id', '') or ''
        _d_created_at = 0.0
        if _need_new_d:
            # 新出口 + 新 D；出口造不出来/城市不符/已被占用就再换，最多 3 条。
            from d_farm import fetch_d_any as _fetch_d
            _ok_d = False
            _last = ''
            for _k in range(1, 4):
                _pxy2 = lm.get_login_proxy(is_send_code=True, force_new=True)
                _u2 = (_pxy2 or {}).get('http') or (_pxy2 or {}).get('https') or ''
                if _u2 and not _u2.startswith('http'):
                    _u2 = 'http://' + _u2
                _pin = _u2
                proxies = {'http': _pin, 'https': _pin} if _pin else lm._get_proxy_dict()
                if not _pin:
                    _last = '取不到代理'
                    continue
                if not _fixed_proxy and avoid_proxy and _pin == avoid_proxy:
                    app.logger.info(f'[wx_prepare] {phone} 复用发码取到刚失败的同一个出口 {_pin}，换下一个')
                    continue
                _exit = utils.get_proxy_exit(_pin.split('//')[-1]) or utils.probe_exit_ip(_pin)
                if _exit and not _fixed_proxy:
                    utils.remember_proxy_exit(_pin.split('//')[-1], _exit)
                    if not utils.exit_city_ok(_exit, city, province):
                        app.logger.info(f'[wx_prepare] {phone} 复用发码出口 {_exit} 城市不符，换下一个')
                        continue
                    if not utils.reg_exit_try_use(_exit):
                        app.logger.info(f'[wx_prepare] {phone} 复用发码出口 {_exit} 已被占用，换下一个')
                        continue
                try:
                    _dev = _fetch_d('' if D_NO_PROXY else _pin, retries=1)
                    d = _dev['d']
                    _device_id = str(_dev.get('device_id') or '')
                    _d_created_at = time.time()
                    try:
                        set_active_d(d)
                    except Exception:
                        pass
                    _tag = '换号新造' if same_ip else '重试造新'
                    app.logger.info(f'[wx_prepare] {phone} 复用发码，{_tag} d={d[:14]}… proxy={_pin}（{_k}/3）')
                    _ok_d = True
                    break
                except Exception as e:
                    _last = str(e)[:120]
                    app.logger.warning(f'[wx_prepare] {phone} 复用造 D 第 {_k}/3 次失败（{_pin}）：{_last}')
            if not _ok_d:
                return jsonify({'success': False, 'message': '复用造 D 失败（已换 3 条出口）：' + _last,
                                'data': {'proxy': _pin}}), 502
        _wait_d_age(_d_created_at, phone)
        ok, msg = mcd_api.send_verification_code(phone, token, proxies=proxies, d=d)
        if not ok:
            app.logger.error(f'[wx_prepare] {phone} 复用发码失败: {msg}')
            try:
                utils.reg_exit_release(utils.get_proxy_exit((_pin or '').split('//')[-1]))
            except Exception:
                pass
            return jsonify({'success': False, 'message': '发码失败: ' + str(msg)[:150],
                            'data': {'openid_full': openid, 'proxy': _pin}}), 400
        _exit_ip = fixed_exit or utils.get_proxy_exit((_pin or '').split('//')[-1]) or ''
        st_key = CREDENTIALS_KEY_TMPL.format(merchant_id=merchant_id) + ':wxbind:' + phone
        _cap_redis.hset(st_key, mapping={
            'openid': openid, 'token': token, 'd': d,
            'device_id': _device_id,
            'proxy_url': _pin,
            'exit_ip': _exit_ip,
            'province': province or '', 'city': city or ''})
        _cap_redis.expire(st_key, 900)
        # 把本次新代理/新 D 回写授权身份，避免下一个号复用旧 combos。
        try:
            _cap_redis.hset(okey, mapping={
                'token': token, 'd': d, 'device_id': _device_id or '',
                'proxy_url': _pin or '', 'province': province or '', 'city': city or ''})
        except Exception as e:
            app.logger.warning(f'[wx_prepare] {phone} 复用后回写 openid 状态失败(忽略): {e}')
        _cap_redis.hincrby(okey, 'used', 1)
        _cap_redis.expire(okey, WX_OPENID_REUSE_TTL)
        app.logger.info(f'[wx_prepare] {phone} 复用 openid used={used + 1} OK d={"有" if d else "无"}')
        return jsonify({'success': True, 'data': {
            'openid': openid[:24] + '…', 'openid_full': openid,
            'd': 'yes' if d else 'no', 'reused': True, 'proxy_url': _pin, 'proxy': _pin,
            'exit_ip': _exit_ip, 'province': province or '', 'city': city or ''},
            'message': '复用授权身份，验证码已发送'})
    except Exception as e:
        app.logger.error(f'[wx_prepare] {phone} 复用异常: {e}')
        return jsonify({'success': False, 'message': '复用发码异常: ' + str(e)[:150]}), 500


@app.route('/api/login/wx_prepare', methods=['POST'])
def login_wx_prepare():
    """授权绑定-阶段1：wxCode → openid + 发短信。

    时序（2026-12-06 抓包）：login/wx 拿 openid → sms/send 发码。
    这里的「取号」由 register_worker 用接码平台完成（和普通注册一样），
    wxCode 由 worker 从加强授权供应商取好后传进来。

    入参：phone, wx_code, city, province, merchant_id, with_d(bool), custom_d(可选)
    暂存：openid/token/d 写 Redis Hash（TTL 15 分钟），供 wx_bind 阶段读取。
    返回：success, message（openid 已暂存，不必回传）
    """
    data = request.json or {}
    phone = data.get('phone')
    wx_code = str(data.get('wx_code') or '').strip()
    with_d = bool(data.get('with_d', False))
    custom_d = str(data.get('custom_d') or '').strip()
    # pool_d（2026-12-15）：池里领来的熟 D，优先级与 custom_d 相同（见 send_code 注释）
    _pool_d = str(data.get('pool_d') or '').strip()
    if _pool_d:
        custom_d = _pool_d
    city = data.get('city')
    province, merchant_id, proxy_source = _biz_params(data)
    fixed_url = _request_fixed_proxy(data)
    fixed_exit = ''
    if fixed_url:
        fixed_exit, fixed_prov, fixed_city = _fixed_proxy_geo(fixed_url, province, city)
        province = fixed_prov or province
        city = fixed_city or city
        app.logger.info(f'[wx_prepare] {phone} 使用注册固定代理，自动属地 {province or "?"}/{city or "?"} exit={fixed_exit or "?"}')

    reuse_openid = str(data.get('openid') or '').strip()
    app.logger.info(f'[wx_prepare] phone={phone} with_d={with_d} reuse={"yes" if reuse_openid else "no"} city={city} province={province} merchant={merchant_id}')
    # 复用同一 openid 换号发码（不重新取码，省 0.3 积分/次）；状态在 wxopenid:{openid}
    if reuse_openid:
        return _wx_prepare_reuse(phone, reuse_openid, city, province, merchant_id, proxy_source,
                                 retry_n=int(data.get('retry') or 0),
                                 avoid_proxy=str(data.get('avoid_proxy') or '').strip(),
                                 same_ip=bool(data.get('d_account_same')),
                                 fixed_proxy=fixed_url, fixed_exit=fixed_exit,
                                 custom_d=custom_d)
    if not phone or not wx_code:
        return jsonify({'success': False, 'message': '缺少 phone 或 wx_code'}), 400
    try:
        from mcd_api import generate_token, set_active_d
        lm, _ = _get_login_manager_with_fixed(phone, city, province, merchant_id, proxy_source, data=data)
        # 「D与账号一致」：取代理时时长参数自动提升至 10 分钟（不改用户保存的配置）
        if bool(data.get('d_account_same')) or fixed_url:
            lm.same_ip_min_sess = 10
        lm.load_credentials()
        lm.apply_location(province, city)

        # 设备指纹 D 策略：custom_d（指定）> with_d（逐个号从池领一套，只用于本次发码）> 不带
        # 2026-12-07 老板定：授权注册的号在「凭证 / 账号池」里都不留 d，
        # 所以这里领到的 d 只临时用于 login/wx + sms/send，**不调 ensure_device/_persist_device**。
        d = ''
        token = ''
        dev_id = ''        # 农场现造时带回来的 deviceId（只作流水/排查用，不进设备池）
        pinned_proxy = ''  # 本次钉住的出口代理（造 d / 发码 / 绑定 / 假启动同一条）
        _d_created_at = 0.0
        if custom_d:
            # 兼容老任务：手填 D 仍然直接用（不再有新入口）
            if len(custom_d) < 60:
                return jsonify({'success': False, 'message': '指定 D 值格式不对（长度 < 60）'}), 400
            d = custom_d
            try:
                set_active_d(d)
            except Exception:
                pass
        elif with_d:
            # 2026-12-14 新方案：每号现造 d，用发码同一条代理去农场 /gen
            # （后台 D 池不再领用；不等待老化——实测造完立刻发码即可）。
            from d_farm import fetch_d_any as _fetch_d
            # 707053 重试：worker 带 retry/avoid_proxy 回来时，换出口代理（d 也一起换）
            _retry_n = int(data.get('retry') or 0)
            _avoid = str(data.get('avoid_proxy') or '').strip()
            if _retry_n > 0:
                lm.proxy_url = ''
            _last = ''
            _tries = 0
            _candidates = 0
            _city_mismatch = 0
            _exit_used = 0
            _fixed_proxy = bool(lm._fixed_proxy_url())
            for _i in range(1, 8):
                try:
                    _pxy = lm.get_login_proxy(is_send_code=True, force_new=(_i > 1 or _retry_n > 0))
                    _u = (_pxy or {}).get('http') or (_pxy or {}).get('https') or ''
                    if not _u:
                        _last = '取不到代理（站大爷白名单/余额？）'
                        if _i >= 3:
                            break
                        continue
                    if not _u.startswith('http'):
                        _u = 'http://' + _u
                    _candidates += 1
                    if not _fixed_proxy and _avoid and _u == _avoid:
                        _last = '取到刚失败的同一个出口'
                        app.logger.info(f'[wx_prepare] {phone} 取到刚失败的同一个出口 {_u}，换下一个')
                        continue
                    # 2026-12-21：一号一出口 IP + 同城锁。出口被占用或城市不符就换代理。
                    _exit = utils.get_proxy_exit(_u.split('//')[-1]) or utils.probe_exit_ip(_u)
                    if _exit and not _fixed_proxy:
                        utils.remember_proxy_exit(_u.split('//')[-1], _exit)
                        if not utils.exit_city_ok(_exit, city, province):
                            _city_mismatch += 1
                            _last = f'出口 {_exit} 城市不符（要求 {city or province}）'
                            app.logger.info(f'[wx_prepare] {phone} 出口 {_exit} 城市不符，换下一个（要求 {city or province}）')
                            continue
                        if not utils.reg_exit_try_use(_exit):
                            _exit_used += 1
                            _last = f'出口 {_exit} 已被占用'
                            app.logger.info(f'[wx_prepare] {phone} 出口 {_exit} 已被占用，换下一个')
                            continue
                    _tries += 1
                    _dev = _fetch_d('' if D_NO_PROXY else _u, retries=1)
                    d = _dev['d']
                    dev_id = str(_dev.get('device_id') or '')
                    _d_created_at = time.time()
                    pinned_proxy = _u
                    lm.proxy_url = _u
                    app.logger.info(f'[wx_prepare] {phone} 现造 d ok={d[:14]}… device_id={dev_id[:10]} '
                                    f'proxy={_u}（第 {_tries}/3 次）')
                    break
                except Exception as _e:
                    _last = str(_e)[:120]
                    app.logger.warning(f'[wx_prepare] {phone} 造 d 第 {_tries}/3 次失败：{_last}')
                    if _tries >= 3:
                        break
                    continue
            if not d:
                _msg = _d_gen_fail_message(_last, _tries, _candidates, _city_mismatch,
                                           _exit_used, province, city)
                app.logger.warning(f'[wx_prepare] {phone} {_msg}')
                return jsonify({'success': False, 'message': _msg}), 502
            try:
                set_active_d(d)
            except Exception:
                pass
        if not token:
            token = generate_token()
        lm.token = token
        lm.d = ''   # 授权链路不在凭证里留 d（发码用请求头 d 即可）
        if not token:
            return jsonify({'success': False, 'message': '无法生成 deviceInfoId'}), 500

        # 有钉住的代理就用它（造 d 的那条），没有才按省市自取
        if not pinned_proxy and fixed_url:
            pinned_proxy = fixed_url
            lm.proxy_url = fixed_url
        if pinned_proxy:
            proxies = {'http': pinned_proxy, 'https': pinned_proxy}
        else:
            proxies = lm._get_proxy_dict()

        # 阶段1a：login/wx → openid（未绑号时 sid/rt 为 null；已绑号则直接下发会话）
        ok, openid, wx_sid, wx_rt, msg = mcd_api.login_wx(wx_code, token, proxies=proxies, d=d)
        if not ok:
            app.logger.error(f'[wx_prepare] {phone} login/wx 失败: {msg}')
            return jsonify({'success': False, 'message': '加强授权失败: ' + str(msg)[:150]}), 400
        if wx_sid:
            # 该授权账号已经绑过号：无需走绑定，直接把会话存下来当注册完成返回
            lm.refresh_token = wx_rt or ''
            lm.d = ''   # 授权注册号凭证里不留 d
            lm.save_credentials(token, wx_sid, lm.meddy_id or '', refresh_token=wx_rt)
            lm.record_check('valid')
            app.logger.info(f'[wx_prepare] {phone} 授权账号已绑号，直接下发会话 sid={wx_sid[:12]}…')
            return jsonify({'success': True, 'data': {
                'already_bound': True, 'sid': wx_sid, 'token': token,
                'meddy_id': lm.meddy_id or '', 'refresh_token': wx_rt or ''}, 'message': '授权账号已绑号'})
        if not openid:
            return jsonify({'success': False, 'message': 'login/wx 未返回 openid（该授权账号可能已绑号但无会话）'}), 400

        # ★ 2026-12-14：openid 一拿到就先落盘（used=0），万一发码 707053，
        #   重试可以直接用这个 openid 重发，不用重新取码（不重复扣积分）。
        try:
            _cap_redis.hset(WX_OPENID_KEY.format(openid=openid), mapping={
                'openid': openid, 'token': token, 'd': d,
                'device_id': dev_id or '', 'proxy_url': pinned_proxy or '',
                'province': province or '', 'city': city or '', 'used': 0})
            _cap_redis.expire(WX_OPENID_KEY.format(openid=openid), WX_OPENID_REUSE_TTL)
        except Exception as e:
            app.logger.warning(f'[wx_prepare] {phone} 提前暂存 openid 失败(忽略): {e}')

        # 新造的 D 必须老化满 D_SAME_MIN_AGE 秒再发码，否则数美 707053（见常量注释）。
        _wait_d_age(_d_created_at, phone)

        # 阶段1b：sms/send 发码（tel 加密），与授权登录同一个 token/d
        ok, msg = mcd_api.send_verification_code(phone, token, proxies=proxies, d=d)
        # 2026-12-14：设备池已废弃，这里不再回写 mcd:device:*（dev_id 是农场 deviceId，
        # 不在池里）；D 流水由 worker 注册成功后调平台 /client/dpool/record 记账。
        if not ok:
            app.logger.error(f'[wx_prepare] {phone} sms/send 失败: {msg}')
            # 2026-12-21：发码失败释放出口，让给别的号
            try:
                utils.reg_exit_release(utils.get_proxy_exit((pinned_proxy or '').split('//')[-1]))
            except Exception:
                pass
            # 失败也把 openid / 本次出口带回去：worker 换 d + 换代理重试时直接复用 openid
            return jsonify({'success': False,
                            'message': '发码失败: ' + str(msg)[:150],
                            'data': {'openid_full': openid, 'proxy': pinned_proxy,
                                     'device_id': dev_id, 'exit_ip': fixed_exit or '',
                                     'province': province or '', 'city': city or ''}}), 400

        # 2026-12-21：把真实出口 IP 随暂存一起落盘（明细/平台账号 exit_ip 来源）
        _exit_ip = fixed_exit or utils.get_proxy_exit((pinned_proxy or '').split('//')[-1]) or ''
        # 暂存 openid/token/d 供 wx_bind 阶段用（15 分钟 TTL，覆盖等短信时长）
        st_key = CREDENTIALS_KEY_TMPL.format(merchant_id=merchant_id) + ':wxbind:' + phone
        try:
            _cap_redis.hset(st_key, mapping={
                'openid': openid, 'token': token, 'd': d,
                'device_id': dev_id or '', 'proxy_url': pinned_proxy or '',
                'exit_ip': _exit_ip,
                'province': province or '', 'city': city or '',
            })
            _cap_redis.expire(st_key, 900)
        except Exception as e:
            app.logger.error(f'[wx_prepare] {phone} 暂存 wxbind 状态失败: {e}')
            return jsonify({'success': False, 'message': '暂存授权状态失败'}), 500

        # 记下 openid 状态，供换号时复用（2026-12-06）：一次取码可服务最多 3 个号
        try:
            _cap_redis.hset(WX_OPENID_KEY.format(openid=openid), mapping={
                'token': token, 'd': d, 'device_id': dev_id or '', 'proxy_url': pinned_proxy or '',
                'province': province or '', 'city': city or '', 'used': 1})
            _cap_redis.expire(WX_OPENID_KEY.format(openid=openid), WX_OPENID_REUSE_TTL)
        except Exception as e:
            app.logger.error(f'[wx_prepare] {phone} 暂存 openid 状态失败: {e}')

        app.logger.info(f'[wx_prepare] {phone} OK openid={openid[:20]}… d={"有" if d else "无"}')
        return jsonify({'success': True, 'data': {
            'openid': openid[:24] + '…', 'openid_full': openid,
            'd': 'yes' if d else 'no', 'reused': False,
            'device_id': dev_id, 'proxy_url': pinned_proxy, 'proxy': pinned_proxy,
            'exit_ip': _exit_ip, 'province': province or '', 'city': city or ''},
            'message': '加强授权成功，验证码已发送'})
    except Exception as e:
        app.logger.error(f'[wx_prepare] {phone} 异常: {e}')
        return jsonify({'success': False, 'message': '加强授权异常: ' + str(e)[:150]}), 500


@app.route('/api/login/wx_bind', methods=['POST'])
def login_wx_bind():
    """授权绑定-阶段2：用验证码 + 暂存的 openid 调 login/bind，落凭证。

    入参：phone, verify_code, city, province, merchant_id
    返回：success, data{sid, token, meddy_id, refresh_token}, message
    """
    data = request.json or {}
    phone = data.get('phone')
    verify_code = str(data.get('verify_code') or '').strip()
    city = data.get('city')
    province, merchant_id, proxy_source = _biz_params(data)

    if not phone or not verify_code:
        return jsonify({'success': False, 'message': '缺少 phone 或 verify_code'}), 400

    st_key = CREDENTIALS_KEY_TMPL.format(merchant_id=merchant_id) + ':wxbind:' + phone
    try:
        st = _cap_redis.hgetall(st_key) or {}
    except Exception as e:
        return jsonify({'success': False, 'message': '读取授权状态失败: ' + str(e)[:100]}), 500
    openid, token, d = st.get('openid', ''), st.get('token', ''), st.get('d', '')
    if not openid or not token:
        return jsonify({'success': False, 'message': '授权状态不存在或已过期（15分钟），请重新发码'}), 400
    # 2026-12-06 老板定：发码（login/wx + sms/send）带 d，绑定这一步不带 d。
    # 依据 12-01 21:00 真机抓包 flows_replaced：不带 d 时 login/bind 同样 200 成功，
    # 且 d 不在 HMAC 签名头里（build_headers 空则不带）。
    # 注意：bind 不带 d 只是本次请求的事，凭证里仍保留发码时那只 d（账号设备指纹）。
    # 想回退：调用方传 bind_with_d=true 即可，不用改代码。
    bind_d = d if bool(data.get('bind_with_d', False)) else ''
    app.logger.info(f'[wx_bind] {phone} d={"(bind带)" if bind_d else "(bind不带，发码带)"}')

    try:
        lm, _fixed_bind = _get_login_manager_with_fixed(
            phone, city, province, merchant_id, proxy_source, data=data)
        lm.load_credentials()
        lm.apply_location(province, city)
        # 绑定也走造 d 的那条代理（全程同一条出口）；请求级固定代理优先，其次暂存，没有就自取
        _pin = (_fixed_bind or (st.get('proxy_url') or '')).strip()
        if _pin:
            lm.proxy_url = _pin
            proxies = {'http': _pin, 'https': _pin}
        else:
            proxies = lm._get_proxy_dict()

        ok, sid, meddy_id, rt, new_user, msg = mcd_api.bind_phone(
            phone, verify_code, openid, token, proxies=proxies, d=bind_d)
        if not ok:
            app.logger.error(f'[wx_bind] {phone} 绑定失败: {msg}')
            lm.record_check('invalid')
            return jsonify({'success': False, 'message': '绑定失败: ' + str(msg)[:150]}), 400
        if not sid:
            return jsonify({'success': False, 'message': '绑定成功但无 SID'}), 400

        # 落凭证（复用 LoginManager 原子写，保留 d/province/city）
        lm.token = token
        lm.d = ''   # 授权注册号凭证里不留 d（2026-12-07 老板定）
        lm.refresh_token = rt or ''
        lm.save_credentials(token, sid, meddy_id, refresh_token=rt)
        lm.record_check('valid')
        unfreeze_login(phone)
        _cap_redis.delete(_status_key(phone))
        # 2026-12-21：真实出口 IP 写进凭据（worker 成功上报明细时读它），再清暂存
        try:
            lm._update_credential({'exit_ip': (st.get('exit_ip') or '')})
        except Exception:
            pass
        _cap_redis.delete(st_key)   # 绑定完成，清暂存
        app.logger.info(f'[wx_bind] {phone} OK meddy={meddy_id} newUser={new_user} sid={sid[:12]}…')
        return jsonify({'success': True, 'data': {
            'sid': sid, 'token': token, 'meddy_id': meddy_id,
            'refresh_token': rt or '', 'new_user': new_user, 'openid': openid,
            # 2026-12-14：把本次这只 d / 设备号 / 钉住的代理带回去，worker 好记 D 流水
            # 和「注册成功后假启动也走同一条代理」。
            'd': d, 'device_id': (st.get('device_id') or ''), 'proxy_url': (st.get('proxy_url') or '')},
            'message': '授权绑定注册成功'})
    except Exception as e:
        app.logger.error(f'[wx_bind] {phone} 异常: {e}')
        return jsonify({'success': False, 'message': '绑定异常: ' + str(e)[:150]}), 500


@app.route('/api/login/captcha_status', methods=['GET'])
def login_captcha_status():
    """查询验证码(滑块)登录处理状态：queued/sending/code_sent/failed/none"""
    phone = request.args.get('phone')
    if not phone:
        return jsonify({'success': False, 'message': '缺少 phone 参数'}), 400
    raw = _cap_redis.get(_status_key(phone))
    if not raw:
        return jsonify({'success': True, 'data': {'status': 'none'}, 'message': '无状态(未入队或已过期)'})
    return jsonify({'success': True, 'data': json.loads(raw)})


@app.route('/api/maintenance/keepalive', methods=['POST'])
def maintenance_keepalive():
    """账号保活：会话校验 + 模拟启动（打开 APP）。

    2026-11-24 重写。原来只调空体 /bff/passport/login/refresh 做校验；
    现在改成：
      1) 校验优先走 **session/refresh + refreshToken**（真机链路，11-23 抓包实测真机在用这条；
         11-28 实测只校验、不换 sid、不续命；alive 不代表会话被续期）
      2) 校验通过后按该号属地做一次「模拟启动」：拉配置/主页/会员/通知/设备上报/附近门店，
         并发发，整段 ≤ 2~3 秒（真机启动日志 16:42:01~16:42:10 的启动段）
      3) 只处理有 refreshToken 的号（没 rt 的号 session/refresh 调不了）
    结果写 Redis mkt:prod:{商户}:keepalive:last（24h 过期），后台「保活设置」弹窗读它。

    入参（均可选）：merchant_id / limit(0=不限) / min_interval_hours(默认6) /
                   do_launch(默认 true，是否做模拟启动) / only_with_rt(默认 true) /
                   only_phone(只保活这一个号) / account_nos({手机号→平台account_no})
    返回：stats + details
    """
    import keepalive as ka
    body = request.get_json(silent=True) or {}
    only_merchant = str(body.get('merchant_id') or '').strip()
    only_phone = str(body.get('only_phone') or '').strip()
    account_nos = body.get('account_nos')
    if not isinstance(account_nos, dict) or not account_nos:
        account_nos = None
    try:
        limit = int(body.get('limit') or 0)
    except Exception:
        limit = 0
    # ⚠️ 不能用 `body.get(...) or 20`：显式传 0（=不去重，本次全跑）会被当成「没传」变成 20，
    #    导致「立即执行一次」看起来跑了、实际把号全 skip 掉（2026-11-24 实测踩到）。
    # ⚠️ 默认 20 → 6（2026-11-30）：20h 去重会让每天固定点的定时保活整批跳过，
    #    而 sid 在那之前就作废了（11-30 实测 skipped=5 total=0）。
    if body.get('min_interval_hours') is None:
        min_hours = 6.0
    else:
        try:
            min_hours = float(body.get('min_interval_hours'))
        except Exception:
            min_hours = 6.0
    do_launch = body.get('do_launch')
    do_launch = True if do_launch is None else bool(do_launch)
    only_with_rt = body.get('only_with_rt')
    only_with_rt = True if only_with_rt is None else bool(only_with_rt)

    t0 = time.time()
    try:
        payload = ka.run_keepalive(merchant_id=only_merchant, limit=limit, only_phone=only_phone,
                                   min_interval_hours=min_hours, do_launch=do_launch,
                                   only_with_rt=only_with_rt, account_nos=account_nos)
    except Exception as e:
        app.logger.error('[keepalive] 执行失败: %s' % e)
        return jsonify({'success': False, 'message': '保活执行失败: %s' % e}), 500

    st = payload.get('stats') or {}
    app.logger.info(
        '[keepalive] 完成 total=%d alive=%d dead=%d unknown=%d skipped=%d '
        '模拟启动 %d/%d 用时 %dms'
        % (st.get('total', 0), st.get('alive', 0), st.get('dead', 0), st.get('unknown', 0),
           st.get('skipped', 0), st.get('launch_ok', 0), st.get('launch_total', 0),
           int((time.time() - t0) * 1000)))
    payload['elapsed_ms'] = int((time.time() - t0) * 1000)
    return jsonify({'success': True, 'data': payload})


@app.route('/api/maintenance/keepalive/last', methods=['GET'])
def maintenance_keepalive_last():
    """读上一次保活结果（后台弹窗展示用）。

    GET /api/maintenance/keepalive/last?merchant_id=100014
    """
    import keepalive as ka
    mid = str(request.args.get('merchant_id') or '').strip()
    data = ka.read_last_result(mid)
    if not data:
        return jsonify({'success': True, 'data': None, 'message': '暂无保活记录'})
    return jsonify({'success': True, 'data': data})


@app.route('/api/maintenance/launch', methods=['POST'])
def maintenance_launch():
    """单号假启动（新号注册成功后养号，2026-11-24 用户定）。

    入参极简：{"phone":"17375788810","merchant_id":"100014"}
    city/province 可选，不传则从 Redis 凭据读；token/sid/d/rt 全部服务端读凭据。
    只做「打开 APP」5 个动作（拉配置/主页/会员/通知/设备），不做续期
    —— 注册流程已调过 session/refresh，避免二次刷新。

    单号测试：curl -X POST http://127.0.0.1:5001/api/maintenance/launch \
      -H 'Content-Type: application/json' -d '{"phone":"17375788810","merchant_id":"100014"}'
    """
    import keepalive as ka
    body = request.get_json(silent=True) or {}
    phone = str(body.get('phone') or '').strip()
    merchant_id = str(body.get('merchant_id') or '').strip()
    city = str(body.get('city') or '').strip()
    province = str(body.get('province') or '').strip()
    if not phone or not merchant_id:
        return jsonify({'success': False, 'message': '缺少 phone 或 merchant_id'}), 400
    # 2026-12-14：假启动也用注册时钉住的那条代理（有就用）——全程同一个出口 IP。
    # 调用方也可直接传 proxies=["http://ip:port", ...]（worker 注册成功后传）；
    # 都没传就从凭证里的 proxy_url 读。全都没有就按老逻辑自取，不影响之前调用。
    proxies = body.get('proxies')
    if isinstance(proxies, str) and proxies.strip():
        proxies = [proxies.strip()]
    if not (isinstance(proxies, list) and proxies):
        proxies = None
        try:
            _lm0 = get_login_manager(phone, city, province, merchant_id, '')
            _lm0.load_credentials()
            if _lm0.proxy_url:
                proxies = [_lm0.proxy_url]
        except Exception as e:
            app.logger.warning('[launch] %s 读钉代理失败(忽略): %s' % (phone, e))
    try:
        res = ka.launch_account(phone, merchant_id, city=city, province=province, proxies=proxies)
    except Exception as e:
        app.logger.error('[launch] 执行失败 phone=%s: %s' % (phone, e))
        return jsonify({'success': False, 'message': '假启动失败: %s' % e}), 500
    app.logger.info('[launch] phone=%s ok=%s/%s 用时 %ss' % (
        phone, res.get('ok'), res.get('total'), res.get('elapsed')))
    return jsonify({'success': True, 'data': res})


@app.route('/api/login/status', methods=['GET'])
def login_status():
    """检测登录状态"""
    phone = request.args.get('phone')
    city = request.args.get('city')  # 带上 city：首次会据此分配指定城市代理并建绑定
    province, merchant_id, proxy_source = _biz_params(request.args)

    app.logger.info(f"[login_status] 请求参数: phone={phone}, city={city}, "
                    f"province={province}, merchant_id={merchant_id}, proxy_source={proxy_source}")

    if not phone:
        error_msg = '缺少 phone 参数'
        app.logger.error(f"[login_status] ❌ 参数错误: {error_msg}")
        return jsonify({'success': False, 'message': error_msg}), 400

    login_manager = get_login_manager(phone, city, province, merchant_id, proxy_source)

    # 加载凭证
    token, sid, meddy_id = login_manager.load_credentials()
    login_manager.apply_location(province, city)  # 定生效省/市 + 未绑定则绑定
    # iOS 账号：只有 sid（无 token，签名时 token 以空串入签），跳过安卓的 ensure_token 激活
    _is_ios = getattr(login_manager, 'protocol', '') == 'ios'
    if sid and not token and not _is_ios:
        token = login_manager.ensure_token()  # 只有 sid 无 token → 自动生成+激活+绑定

    if not (sid and (token or _is_ios)):
        app.logger.info(f"[login_status] 未找到登录凭证: phone={phone}")
        return jsonify({
            'success': True,
            'data': {'is_logged_in': False},
            'message': '未登录'
        })

    # 检查登录状态
    try:
        is_valid, user_info = login_manager.check_login_status()
        # 记录本次检测时间+结果到凭证(有sid也可能掉线)
        login_manager.record_check('valid' if is_valid else 'invalid')

        if is_valid:
            app.logger.info(f"[login_status] ✓ 已登录: phone={phone}")
            return jsonify({
                'success': True,
                'data': {
                    'is_logged_in': True,
                    'token': login_manager.token,
                    'sid': login_manager.sid,
                    'meddy_id': login_manager.meddy_id,
                    'user_info': user_info,
                    'checked_at': login_manager.checked_at,
                    'check_status': login_manager.check_status
                },
                'message': '已登录'
            })
        else:
            app.logger.info(f"[login_status] 登录凭证已失效: phone={phone}")
            return jsonify({
                'success': True,
                'data': {'is_logged_in': False,
                         'checked_at': login_manager.checked_at,
                         'check_status': login_manager.check_status},
                'message': '登录已失效'
            })
    except Exception as e:
        # 检测异常(网络等) → 记 error(不确定在线/掉线),不误判
        login_manager.record_check('error')
        app.logger.error(f"[login_status] ❌ 检查登录状态失败: phone={phone}, 错误: {str(e)}")
        return jsonify({
            'success': True,
            'data': {'is_logged_in': False,
                     'checked_at': login_manager.checked_at,
                     'check_status': login_manager.check_status},
            'message': f'检查登录状态失败: {str(e)}'
        })


@app.route('/api/login/session_refresh', methods=['GET', 'POST'])
def login_session_refresh():
    """按账号标识读取刷新凭证，刷新成功后自动保存会话。"""
    data = request.args.to_dict() if request.method == 'GET' else request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({'success': False, 'data': {}, 'message': '请求体必须是 JSON 对象'}), 400
    phone = data.get('phone')
    if not isinstance(phone, str) or not phone.strip():
        return jsonify({'success': False, 'data': {}, 'message': 'phone 必须是非空字符串账号标识'}), 400
    if is_frozen(phone):
        return jsonify({'success': False, 'data': {}, 'message': '账号正在登录处理中，请稍后刷新'}), 423
    province, merchant_id, proxy_source = _biz_params(data)
    try:
        manager, _ = _get_login_manager_with_fixed(
            phone, data.get('city'), province, merchant_id, proxy_source, data=data)
        success, result, message = manager.refresh_session(province=province, city=data.get('city'))
        return jsonify({'success': success, 'data': result, 'message': message})
    except Exception:
        app.logger.error('[session_refresh] 会话刷新或凭证保存异常')
        return jsonify({'success': False, 'data': {}, 'message': '会话刷新或凭证保存异常，请检查服务端存储及代理配置'}), 500


@app.route('/api/login/bind_city', methods=['POST'])
def login_bind_city():
    """绑定/修改账号省市(显式覆盖凭证里的 province/city)。
    body: {phone, province, city, merchant_id?}。已绑定账号换城市须调本接口。"""
    data = request.json or {}
    phone = data.get('phone')
    province = (data.get('province') or '').strip()
    city = (data.get('city') or '').strip()
    _, merchant_id, proxy_source = _biz_params(data)

    if not phone or not (province or city):
        return jsonify({'success': False, 'message': '缺少 phone 或 province/city 参数'}), 400

    app.logger.info(f"[bind_city] phone={phone} province={province} city={city} merchant_id={merchant_id}")
    try:
        manager = get_login_manager(phone, city, province, merchant_id, proxy_source)
        p, c = manager.set_location(province, city)
        return jsonify({'success': True, 'data': {'phone': phone, 'province': p, 'city': c},
                        'message': '省市已绑定/修改'})
    except Exception as e:
        app.logger.error(f"[bind_city] ❌ {phone} 失败: {e}")
        return jsonify({'success': False, 'message': f'绑定省市失败: {str(e)}'}), 500


@app.route('/api/accounts', methods=['GET'])
def accounts_query():
    """
    查询账号凭证数据。?phone= 查单个;不传查全部。?merchant_id= 可选(默认100001)。
    返回 list,每项 = 凭证 value(含 token/sid/d/province/city/checked_at/check_status/saved_at…) + phone。
    """
    phone = request.args.get('phone')
    merchant_id = request.args.get('merchant_id') or MERCHANT_ID_DEFAULT
    key = CREDENTIALS_KEY_TMPL.format(merchant_id=merchant_id)
    out = []
    try:
        if phone:
            raw = _cap_redis.hget(key, phone)
            if raw:
                try:
                    d = json.loads(raw)
                except Exception:
                    d = {'_raw': raw}
                d['phone'] = phone
                out.append(d)
        else:
            for ph, raw in (_cap_redis.hgetall(key) or {}).items():
                try:
                    d = json.loads(raw)
                except Exception:
                    continue
                if not d.get('sid'):   # 不传手机号时,只返回有 sid(已登录)的账号
                    continue
                d['phone'] = ph
                out.append(d)
    except Exception as e:
        return jsonify({'success': False, 'message': f'查询账号失败: {str(e)}'}), 500
    return jsonify({'success': True, 'data': out, 'total': len(out)})


def _mcgold_status_key(phone):
    return CAPTCHA_LOGIN_CONFIG['mcgold_status_key'].format(phone=phone)


def enqueue_mcgold(phone, sku_id, shop_id=1, city_code='310100', city=None,
                   province=None, merchant_id=None, proxy_source=None):
    """麦金卡开通入队(与登录同一队列,type=mcgold,同一 worker 串行处理) + 置 queued 状态 + 处理心跳。"""
    _cap_redis.setex(_processing_key(phone), CAPTCHA_LOGIN_CONFIG['processing_ttl'], str(int(time.time())))
    _cap_redis.setex(_mcgold_status_key(phone), CAPTCHA_LOGIN_CONFIG['mcgold_status_ttl'],
                     json.dumps({'status': 'queued', 'msg': '已入队', 'ts': int(time.time())}, ensure_ascii=False))
    _cap_redis.rpush(CAPTCHA_LOGIN_CONFIG['queue_key'], json.dumps({
        'type': 'mcgold', 'phone': phone, 'sku_id': sku_id, 'shop_id': shop_id, 'city_code': city_code,
        'city': city, 'province': province,
        'merchant_id': merchant_id or MERCHANT_ID_DEFAULT, 'proxy_source': proxy_source or PROXY_SOURCE_DEFAULT,
    }, ensure_ascii=False))


@app.route('/api/member/open', methods=['POST'])
def member_open_order():
    """
    开通麦金卡 / 电商下单(【异步】,自动过滑块) —— 入队交给 captcha_login_worker(与发码同一 worker)。
    body: {phone, sku_id, shop_id?=1, city_code?=310100, city?/province?/merchant_id?/proxy_source?}
    返回 queued；之后轮询 GET /api/member/open_status(done 时含 orderId/payId),再走支付拿支付宝数据。
    """
    data = request.json or {}
    phone = data.get('phone')
    sku_id = data.get('sku_id')
    city = data.get('city')
    province, merchant_id, proxy_source = _biz_params(data)
    shop_id = data.get('shop_id', 1)
    city_code = data.get('city_code', '310100')

    if not phone or not sku_id:
        return jsonify({'success': False, 'message': '缺少 phone 或 sku_id 参数'}), 400
    if not worker_alive():
        return jsonify({'success': False, 'message': '开通服务(captcha worker)未运行，请先启动 captcha_login_worker 再试'}), 503

    # 确保有设备 d(与发码链路一致);失败不阻断入队
    try:
        _lm, _ = _get_login_manager_with_fixed(phone, city, province, merchant_id, proxy_source, data=data)
        _lm.apply_location(province, city)
        _lm.ensure_device()
    except Exception as e:
        app.logger.warning(f"[member_open] {phone} 设备绑定失败(继续入队): {e}")

    enqueue_mcgold(phone, sku_id, shop_id=shop_id, city_code=city_code, city=city,
                   province=province, merchant_id=merchant_id, proxy_source=proxy_source)
    app.logger.info(f"[member_open] {phone} sku_id={sku_id} 已入队，轮询 /api/member/open_status")
    return jsonify({'success': True, 'data': {'status': 'queued'}, 'message': '已入队，请轮询 /api/member/open_status'})


@app.route('/api/member/open_status', methods=['GET'])
def member_open_status():
    """查询麦金卡开通状态：queued/processing/done(含 orderId/payId)/failed/none。"""
    phone = request.args.get('phone')
    if not phone:
        return jsonify({'success': False, 'message': '缺少 phone 参数'}), 400
    raw = _cap_redis.get(_mcgold_status_key(phone))
    if not raw:
        return jsonify({'success': True, 'data': {'status': 'none'}, 'message': '无状态(未入队或已过期)'})
    return jsonify({'success': True, 'data': json.loads(raw)})


# ========== 通用 mcd_api 接口 ==========

# ---------- 提单 420 过滑块（2026-11-16）----------
# 架构：mcd_server(94) 收到提单 420 → 返回 securityContext + 本次代理(X-Proxy-Used)
#  → 客户端调 /api/captcha/submit_solve 派任务（win 机器 worker 过滑块，必须同出口 IP）
#  → 客户端轮询 /api/captcha/submit_status 拿 PASS rid
#  → 客户端拼 sec_verify + pin_proxy(同一代理) 重提 submit_order

@app.route('/api/captcha/submit_solve', methods=['POST'])
def api_captcha_submit_solve():
    """派发提单滑块任务到 win 机器 worker（mcd:captcha:login_queue, type=submit）。

    body: {phone, order_id, punish_id, verify_sdk, proxy}
    立即返回，不阻塞（过滑块要 10~60s，客户端轮询 submit_status）。
    """
    p = request.get_json(silent=True) or {}
    phone = str(p.get('phone') or '').strip()
    punish_id = str(p.get('punish_id') or '').strip()
    if not phone or not punish_id:
        return jsonify({'success': False, 'message': '缺少 phone / punish_id'}), 400
    payload = {
        'type': 'submit', 'phone': phone,
        'punish_id': punish_id,
        'verify_sdk': p.get('verify_sdk') or 1,
        'order_id': p.get('order_id') or '',
        'proxy': str(p.get('proxy') or '').strip(),
        'merchant_id': p.get('merchant_id') or '',
    }
    try:
        rds = make_redis()
        rds.lpush(CAPTCHA_LOGIN_CONFIG['queue_key'], json.dumps(payload, ensure_ascii=False))
        st_key = f'mcd:captcha:submit_status:{phone}'
        rds.delete(st_key)   # 清旧状态，避免客户端轮询拿到上一次的结果
        rds.setex(f'mcd:captcha:submit_pending:{phone}', 300, punish_id)
    except Exception as e:
        return jsonify({'success': False, 'message': f'派发失败: {e}'}), 503
    return jsonify({'success': True, 'message': '滑块任务已派发', 'status_key': f'mcd:captcha:submit_status:{phone}'})


@app.route('/api/captcha/submit_status', methods=['GET'])
def api_captcha_submit_status():
    """轮询提单滑块结果：?phone=acc_xxx → {status: processing/done/failed, rid}"""
    phone = request.args.get('phone', '').strip()
    if not phone:
        return jsonify({'success': False, 'message': '缺少 phone'}), 400
    try:
        rds = make_redis()
        raw = rds.get(f'mcd:captcha:submit_status:{phone}')
    except Exception as e:
        return jsonify({'success': False, 'message': f'Redis 读取失败: {e}'}), 503
    if not raw:
        return jsonify({'success': True, 'status': 'pending'})
    try:
        st = json.loads(raw)
    except Exception:
        st = {'status': 'failed', 'msg': '状态解析失败'}
    return jsonify({'success': True, **st})


# 提单失败原始响应留档（排查 420 是否带 data.securityContext 用）
SUBMIT_RAW_LOG = os.path.join(LOG_DIR, 'submit_order_raw.log')


def _log_submit_order_raw(phone, data, message):
    """提单失败时把本次原始 data 落一行到 ~/logs/submit_order_raw.log。

    为什么单独落文件：提单 420 极低频（100002 两天才 2 次），混在 access log 里翻不到。
    这里单行 JSON（时间/账号/失败消息/是否带 securityContext/原始 data 全量），
    `grep securityContext` 就能确认到底带不带滑块凭证。

    不落 token/sid（data 里只有业务字段），phone 本身是脱敏号或 acc_ 编号。
    纯网络层失败（代理/超时，无麦当劳响应）不写，避免噪音。
    """
    try:
        code_like = bool(re.match(r'^\d{3,6},', str(message or '')))
        if not data and not code_like:
            return                      # 代理/超时类失败，没有原始响应可留
        rec = {
            'ts': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'phone': phone,
            'message': str(message or '')[:200],
            'has_security_context': bool((data or {}).get('securityContext')),
            'data': data if data else None,
        }
        line = json.dumps(rec, ensure_ascii=False)
        if len(line) > 6000:
            line = line[:6000] + '...(截断)'
        with open(SUBMIT_RAW_LOG, 'a', encoding='utf-8') as f:
            f.write(line + '\n')
    except Exception as e:
        app.logger.warning(f'写 submit_order 原始响应日志失败: {e}')


@app.route('/api/mcd/<function_name>', methods=['GET', 'POST'])
def universal_mcd_api(function_name):
    """
    通用接口，调用 mcd_api 中的函数

    路径: /api/mcd/<function_name>
    参数:
        - phone (从 Redis 读取 token+sid) 或
        - token + sid (直接使用)
        - 其他参数根据具体函数而定
    """
    # 1. 获取所有参数
    if request.method == 'POST':
        params = request.json or {}
    else:
        params = request.args.to_dict()

    # 5. 检查函数是否存在
    if not hasattr(mcd_api, function_name):
        return '', 404  # 不返回具体的错误信息，避免让扫描者知道你的路由结构

    # 2. 提取登录信息
    phone = params.pop('phone', None)
    city = params.pop('city', None)  # 新增：提取城市参数
    # 弹出商户/省份/代理源(不透传给 mcd_api 业务函数)
    province = params.pop('province', None)
    merchant_id = params.pop('merchant_id', None) or MERCHANT_ID_DEFAULT
    proxy_source = params.pop('proxy_source', None) or PROXY_SOURCE_DEFAULT
    # 调用方要求换新短效代理（如清车失败后重试）：不落业务函数，只影响本次取代理
    force_new_proxy = bool(params.pop('force_new_proxy', False))
    # pin_proxy：客户端指定的出口代理（420 滑块重提必须同出口）；对所有支持 proxies 的函数生效
    pin_proxy_arg = str(params.pop('pin_proxy', '') or '').strip()

    if not phone:
        return jsonify({'success': False, 'message': '缺少登录信息: 需要 phone 或 (token+sid)'}), 400

    # 账号在验证码登录冻结期 → 按手机号的处理心跳判断是真在处理还是僵尸冻结
    if is_frozen(phone):
        status = _status_of(phone)
        if status == 'code_sent':
            return jsonify({'success': False, 'data': {'status': 'code_sent'}, 'message': '验证码已发送，待完成登录(verify)'}), 423
        if processing_exists(phone) and worker_alive():
            return jsonify({'success': False, 'data': {'status': 'logging_in'}, 'message': '账号登录处理中，请稍后重试'}), 423
        # 僵尸冻结（该账号没在处理 / worker 没在跑）→ 自动解冻后继续本次请求
        unfreeze_login(phone)
        _cap_redis.delete(_processing_key(phone))
        app.logger.warning(f"[{function_name}] {phone} 僵尸冻结(status={status}, worker_alive={worker_alive()})，已自动解冻并继续")

    login_manager = get_login_manager(phone, city, province, merchant_id, proxy_source)
    token, sid, meddy_id_from_redis = login_manager.load_credentials()
    # 真机 80/80 请求都带账号级 meddyid；不参与签名，从凭证注入到当前请求上下文
    mcd_api.set_active_meddy(meddy_id_from_redis)
    login_manager.apply_location(province, city)  # 定生效省/市 + 未绑定则绑定(取代理按此省市)
    _is_ios = getattr(login_manager, 'protocol', '') == 'ios'
    if sid and not token and not _is_ios:
        token = login_manager.ensure_token()  # 只有 sid 无 token → 自动生成+激活+绑定（iOS 允许空 token）

    if not (sid and (token or _is_ios)):
        return jsonify({'success': False, 'message': f'手机号 {phone} 未登录'}), 401

    # 确保 token/sid 在参数中（iOS 允许空 token）
    params['token'] = token or ''
    params['sid'] = sid
    # 检查目标函数是否支持 proxies 和 mcd_id参数
    func = getattr(mcd_api, function_name)
    sig = inspect.signature(func)
    if 'mcd_id' in sig.parameters:
        params['mcd_id'] = meddy_id_from_redis
    # refresh_token 自动注入（2026-11-26）：login_session_refresh 需要凭据里的 rt，
    # 客户端不持有凭据 → 签名含 refresh_token 且调用方未传时自动从凭据补。
    # rt 不轮换（11-24 实测），返回 sid/rt 与现值相同，纯「会话活跃度」画像信号。
    if 'refresh_token' in sig.parameters and not str(params.get('refresh_token') or '').strip():
        if getattr(login_manager, 'refresh_token', ''):
            params['refresh_token'] = login_manager.refresh_token
    # 5. 自动获取代理（如果有 phone 参数且函数支持 proxies）
    proxy_used = None
    # pin_proxy 也要先过黑名单：已判定失效的代理不能再被 pin 住继续用（否则后面的活动会全部死在同一条代理上）
    _pin_bad = False
    if pin_proxy_arg and 'proxies' in sig.parameters:
        _pin_addr = pin_proxy_arg.replace('http://', '').replace('https://', '').strip().strip('/')
        try:
            _pin_bad = utils.is_proxy_bad(_pin_addr, source=proxy_source, merchant_id=merchant_id)
        except Exception:
            _pin_bad = False
        if _pin_bad:
            app.logger.warning(f"[{function_name}] {phone} pin_proxy 已进黑名单，丢弃旧 D/旧代理改走自动选出口: {_pin_addr}")
            params.pop('d', None)
            pin_proxy_arg = ''
            force_new_proxy = True
    # 2026-12-25：账号固定代理优先级最高，pin_proxy / 自动短效都让位
    _fixed_url = getattr(login_manager, '_fixed_proxy_url', lambda: '')()
    # 2026-12-28：领券无 D 需现造并老化 90s，若沿用查券时的短效出口，老化期间代理可能过期（18318828263 实测复用 93s 后失效）。
    # 无固定代理时，造 D 这一步丢弃 pin_proxy，强制取一条全新出口（D、造D、领券仍同一出口）。
    if function_name == 'bind_coupons' and not str(params.get('d') or '').strip() and not _fixed_url:
        if pin_proxy_arg:
            app.logger.info(f"[bind_coupons] {phone} 无D需现造，丢弃旧 pin_proxy={pin_proxy_arg}，强制取新出口")
        pin_proxy_arg = ''
        force_new_proxy = True
    if _fixed_url and 'proxies' in sig.parameters:
        params['proxies'] = {'http': _fixed_url, 'https': _fixed_url}
        login_manager._set_proxy_meta(params['proxies'], getattr(login_manager, 'city', '') or '')
        proxy_used = params['proxies']
    # pin_proxy（2026-11-16）：客户端指定的代理（提单过滑块重提必须与第一次同出口 IP，
    # 否则 punishId 校验失效再次 420）。优先于自动代理。
    elif pin_proxy_arg and 'proxies' in sig.parameters:
        pp = pin_proxy_arg if pin_proxy_arg.startswith('http') else 'http://' + pin_proxy_arg
        params['proxies'] = {'http': pp, 'https': pp}
        proxy_used = params['proxies']
        if 'pin_proxy' in sig.parameters:
            params['pin_proxy'] = pin_proxy_arg
    elif USE_PROXY and phone and 'proxies' not in params and 'proxies' in sig.parameters:
        # 统一入口：已绑定→静态；未绑定+已登录→绑定静态(无可用代理会抛错)；未绑定+未登录→短效复用
        try:
            proxy_dict = login_manager.get_login_proxy(is_send_code=False,
                                                      force_new=force_new_proxy)
        except Exception as e:
            # 登录成功后无可用静态代理 → 报错暴露，提示补充代理资源(不降级直连)
            app.logger.error(f"[{function_name}] {phone} 代理分配失败: {str(e)}")
            return jsonify({'success': False, 'message': f'代理分配失败(请补充代理资源): {str(e)}'}), 503
        if proxy_dict:
            params['proxies'] = proxy_dict
            proxy_used = proxy_dict
        else:
            # 代理提取失败（该城市短效池空 / 神龙 206 暂无可用IP）→ 明确报错，**绝不静默直连**。
            # 直连走的是本机（94）机房出口 IP，与真机住宅 IP 差异极大，是明显的风控特征；
            # 静默直连还会让「代理分配失败」在订单轨迹里看不出来（轨迹只显示「使用当前代理 - -」）。
            # 用户 2026-11-24 定：池空时直接报错，让本次请求失败（换号/换城市重试），不要偷偷直连。
            app.logger.error(f"[{function_name}] {phone} 无可用代理（城市={city}），已中止本次请求（不直连）")
            return jsonify({'success': False,
                            'message': f'无可用代理（{city or "未知城市"} 代理池为空），本次请求已中止，请稍后重试'}), 503

    # 记录本次实际用的代理，供响应头回传（见 _inject_proxy_headers）
    g.proxy_meta = getattr(login_manager, 'last_proxy_meta', None)
    if pin_proxy_arg and proxy_used:
        g.proxy_meta = {'proxy': str(proxy_used.get('http') or '').replace('http://', '').replace('https://', '')}

    # 领券专用：没有 d 时，用本次实际出口代理去农场现造同出口 d。
    # 农场也可能用不了当前代理（例如 407 未加白/代理失效）：必须换新出口再重造 D，
    # 不能把同一条不可用代理反复重试（文档硬约束：换 IP 必须重取 D）。
    if function_name == 'bind_coupons' and not str(params.get('d') or '').strip():
        from d_farm import fetch_d as _fetch_d
        from d_farm import fetch_ishumei_via_proxy as _fetch_ishumei
        from d_farm import fetch_d_5185_via_proxy as _fetch_d5185
        _d_ok = False
        _last_d_err = ''
        for _d_try in range(1, 4):
            _px = params.get('proxies')
            proxy_addr = ''
            if isinstance(_px, dict):
                proxy_addr = str(_px.get('http') or _px.get('https') or '')
            if not proxy_addr:
                _last_d_err = '本次请求没有可用出口代理'
                break
            try:
                # V44.3 前置链：ishumei:6677（D + ep + data vdata）→ d:5185（仅 D）→ gen:8088（旧主链）
                dev = None
                _d_src = ''
                try:
                    dev = _fetch_ishumei(proxy_addr, retries=1, timeout=28)
                    _d_src = 'ishumei'
                except Exception as _e_ish:
                    app.logger.warning(f"[bind_coupons] {phone} ishumei:6677 失败，转 d:5185: {_e_ish}")
                    try:
                        dev = _fetch_d5185(proxy_addr, retries=1, timeout=22)
                        _d_src = 'd5185'
                    except Exception as _e_5185:
                        app.logger.warning(f"[bind_coupons] {phone} d:5185 失败，转 gen:8088: {_e_5185}")
                        dev = _fetch_d(proxy_addr, retries=1, timeout=15)
                        _d_src = 'gen'
                _d_val = str((dev or {}).get('d') or '').strip()
                if not _d_val:
                    raise RuntimeError(f'{_d_src} 返回空 d')
                params['d'] = _d_val
                # newReceive 需要 deviceToken：用返回的 deviceId（d 的首位 B 后即为 deviceId）
                _dev_id = str((dev or {}).get('device_id') or '').strip()
                if not _dev_id:
                    _dev_id = _d_val[1:] if _d_val.startswith('B') else _d_val
                params['device_token'] = _dev_id
                # ishumei 同时带回 web vdata(ep/data)，供 newReceive/bind 直接使用，不再本地伪造 vdata
                if _d_src == 'ishumei' and (dev or {}).get('ep') and (dev or {}).get('data'):
                    params['vdata'] = {
                        'type': 'web',
                        'ep': str(dev.get('ep') or ''),
                        'version': '1.0.0',
                        'data': str(dev.get('data') or ''),
                    }
                    app.logger.info(f"[bind_coupons] {phone} ishumei 同时取得 vdata ep_len={len(params['vdata']['ep'])} data_len={len(params['vdata']['data'])}")
                else:
                    params.pop('vdata', None)
                app.logger.info(f"[bind_coupons] {phone} 造D来源={_d_src} d_len={len(_d_val)} proxy={proxy_addr}")
                mcd_api.set_active_d(_d_val)
                _d_ok = True
                break
            except Exception as _de:
                _last_d_err = str(_de)
                app.logger.warning(f"[bind_coupons] {phone} 第{_d_try}次造D失败 proxy={proxy_addr}: {_de}")
                if _d_try >= 3 or _fixed_url:
                    break
                # 拉黑这条代理，换一条可用新出口，再用新出口造 D
                try:
                    _ip_port = proxy_addr.replace('http://', '').replace('https://', '').strip().strip('/')
                    utils.mark_proxy_bad(_ip_port, source=proxy_source, merchant_id=merchant_id,
                                         reason='领券造D失败')
                except Exception:
                    pass
                try:
                    _npx = login_manager.get_login_proxy(is_send_code=False, force_new=True)
                except Exception as _pe:
                    _last_d_err = f'{_last_d_err}; 换代理失败: {_pe}'
                    break
                if not _npx:
                    _last_d_err = f'{_last_d_err}; 无可用新代理'
                    break
                params['proxies'] = _npx
                proxy_used = _npx
                try:
                    login_manager._set_proxy_meta(_npx, getattr(login_manager, 'city', '') or '')
                    g.proxy_meta = getattr(login_manager, 'last_proxy_meta', None) or g.proxy_meta
                except Exception:
                    g.proxy_meta = {'proxy': proxy_addr.replace('http://', '').replace('https://', '')}
        if not _d_ok:
            app.logger.error(f"[bind_coupons] {phone} 领券造D失败: {_last_d_err}")
            return jsonify({'success': False, 'message': f'领券造D失败: {_last_d_err}'}), 503
        # 领券链路按《领券动作_原始分析》/ V44.3 流程：拿到 D/vdata 后直接发领券请求，
        # 没有“新造 D 老化”步骤（注册发码也是不老化直接发码）。
        # 仅保留 MCD_D_AGE_SECONDS 环境变量作为人工调试开关，默认 0 不等待。
        try:
            _env_age = os.getenv("MCD_D_AGE_SECONDS")
            d_age = float(_env_age) if _env_age else 0.0
        except Exception:
            d_age = 0.0
        if d_age > 0:
            time.sleep(d_age)
        _px_used = ''
        if isinstance(params.get('proxies'), dict):
            _px_used = str(params['proxies'].get('http') or params['proxies'].get('https') or '')
        app.logger.info(f"[bind_coupons] {phone} 凭证无d，已用本次出口代理现造D len={len(params['d'])} 老化{d_age:.1f}s proxy={_px_used}")
    if function_name == 'bind_coupons':
        # 把本次实际使用的 d 回传给调用方（账号系统会落表，后续领券复用同一只 D，避免 706226）
        g.mcd_d_used = str(params.get('d') or '')

    # 打印请求参数（包括自动获得的代理）
    log_params = params.copy()
    # 隐藏敏感信息
    if 'token' in log_params:
        log_params['token'] = f"{log_params['token'][:10]}..." if log_params['token'] else None
    if 'sid' in log_params:
        log_params['sid'] = f"{log_params['sid'][:10]}..." if log_params['sid'] else None
    if 'refresh_token' in log_params:
        log_params['refresh_token'] = '***'
    if 'd' in log_params and log_params['d']:
        log_params['d'] = str(log_params['d'])[:8] + '...'

    app.logger.info(f"[{function_name}] 账号({'有代理' if proxy_used else '无代理'}):{phone}, 请求参数: {log_params}")

    # 6. 调用 mcd_api 函数
    try:
        func = getattr(mcd_api, function_name)
        success, data, message = func(**params)
        # 代理/网络层失败 → 把【这一个】ip:port 拉黑，下次轮巡不再用它（mcd_api 里把异常吞成了
        # 字符串，不在这里记账的话，坏端口会在池 TTL 内被反复复用，每个请求白等 15s 超时）
        if not success and proxy_used and utils.is_proxy_error(message):
            # 固定代理失效也不拉黑换代理（由人工处理）
            _is_fixed = bool(getattr(login_manager, '_fixed_proxy_url', lambda: '')())
            if not _is_fixed:
                utils.mark_proxy_bad((g.get('proxy_meta') or {}).get('proxy'),
                                     source=proxy_source, merchant_id=merchant_id,
                                     reason=str(message))
        if not success and function_name == 'submit_order':
            _log_submit_order_raw(phone, data, message)
        return jsonify({'success': success, 'data': data, 'message': message})
    except TypeError as e:
        app.logger.error(f'[{function_name}] 请求参数错误: {traceback.format_exc()}')
        return jsonify({'success': False, 'message': f'参数错误: {str(e)}'}), 400
    except Exception as e:
        app.logger.error(f'[{function_name}] 请求异常: {traceback.format_exc()}')
        return jsonify({'success': False, 'message': f'请求异常: {str(e)}'}), 500


@app.after_request
def _inject_proxy_headers(response):
    """给 /api/mcd/* 的响应回传本次【实际使用】的代理，供客户端记录到订单里排查。

    只覆盖 /api/mcd/ 前缀（登录/开卡/代理管理等其它接口不加）。
    直连（未取到代理）时两个头都不出，客户端以"头缺失"表示直连。

    X-Proxy-Used: 43.226.63.205:11074   —— 出口代理 ip:port（不含账号密码）
    X-Proxy-City: 北京                  —— 代理所属城市
    X-Proxy-Exit: 183.15.45.36          —— 真实出口 IP（目标站看到的；与 Used 不同时才出）
    X-Proxy-Exit-City: 佛山             —— 出口 IP 的归属城市（同 UTF-8 桥接）

    注意：城市是中文，HTTP 头按 UTF-8 字节直出（curl/浏览器直接可读）。
      Python requests 取到的会是 latin-1 解码后的乱码，需还原：
        resp.headers['X-Proxy-City'].encode('latin-1').decode('utf-8')
    """
    if not request.path.startswith('/api/mcd/'):
        return response

    d_used = g.get('mcd_d_used') if hasattr(g, 'get') else getattr(g, 'mcd_d_used', None)
    if d_used:
        response.headers['X-Mcd-D-Used'] = str(d_used)

    meta = g.get('proxy_meta') if hasattr(g, 'get') else getattr(g, 'proxy_meta', None)
    if not meta:
        return response

    ip_port = (meta.get('proxy') or '').strip()
    if ip_port:
        response.headers['X-Proxy-Used'] = ip_port

    city = (meta.get('city') or '').strip()
    if city:
        # utf-8 → latin-1 桥接：写入的是 UTF-8 原始字节，绕开 Werkzeug 的 latin-1 限制
        response.headers['X-Proxy-City'] = city.encode('utf-8').decode('latin-1')

    # X-Proxy-Exit: 真实出口 IP（目标站看到的那个）。X-Proxy-Used 是代理地址，
    # 星宇这类"网关+隧道"渠道两者不同（网关固定南京 218.93.x），排查以出口为准。
    exit_ip = (meta.get('exit') or '').strip()
    if exit_ip:
        response.headers['X-Proxy-Exit'] = exit_ip
        # 出口 IP 的归属城市（后台解析好才有；客户端日志用它标"实际从哪出"）
        exit_city = (meta.get('exit_city') or '').strip()
        if exit_city:
            response.headers['X-Proxy-Exit-City'] = exit_city.encode('utf-8').decode('latin-1')

    return response


# ========== 代理管理接口 ==========

@app.route('/api/proxy/pool/status', methods=['GET'])
def proxy_pool_status():
    """查看代理池状态"""
    try:
        pool = get_proxy_pool()
        binding_mgr = get_binding_manager()

        # 获取代理池统计
        all_proxies = pool.get_all_proxies()
        active_count = len([p for p in all_proxies if p['status'] == 'active'])
        failed_count = len([p for p in all_proxies if p['status'] == 'failed'])
        observation_count = len([p for p in all_proxies if p['status'] == 'observation'])

        # 获取绑定统计
        all_bindings = binding_mgr.get_all_bindings()
        bound_accounts = len(all_bindings)

        status = {
            'total_proxies': len(all_proxies),
            'active_proxies': active_count,
            'failed_proxies': failed_count,
            'observation_proxies': observation_count,
            'bound_accounts': bound_accounts
        }

        return jsonify({'success': True, 'data': status})
    except Exception as e:
        return jsonify({'success': False, 'message': f'获取代理池状态失败: {str(e)}'}), 500


@app.route('/api/proxy/pool/list', methods=['GET'])
def proxy_pool_list():
    """获取所有代理列表"""
    try:
        pool = get_proxy_pool()
        proxies = pool.get_all_proxies()

        return jsonify({'success': True, 'data': proxies})
    except Exception as e:
        return jsonify({'success': False, 'message': f'获取代理列表失败: {str(e)}'}), 500


@app.route('/api/proxy/pool/add', methods=['POST'])
def proxy_pool_add():
    """添加代理到代理池"""
    data = request.json or {}
    host = data.get('host')
    port = data.get('port')
    username = data.get('username', '')
    password = data.get('password', '')
    protocol = data.get('protocol', 'http')
    city = data.get('city')

    if not host or not port:
        return jsonify({'success': False, 'message': '缺少 host 或 port 参数'}), 400

    try:
        pool = get_proxy_pool()
        proxy_info = pool.add_proxy(
            host=host,
            port=int(port),
            username=username,
            password=password,
            protocol=protocol,
            city=city
        )

        return jsonify({'success': True, 'data': proxy_info, 'message': '代理添加成功'})
    except Exception as e:
        return jsonify({'success': False, 'message': f'添加代理失败: {str(e)}'}), 500


@app.route('/api/proxy/pool/remove', methods=['POST'])
def proxy_pool_remove():
    """从代理池移除代理"""
    data = request.json or {}
    proxy_id = data.get('proxy_id')

    if not proxy_id:
        return jsonify({'success': False, 'message': '缺少 proxy_id 参数'}), 400

    try:
        pool = get_proxy_pool()
        proxy = pool.get_proxy(proxy_id)

        if not proxy:
            return jsonify({'success': False, 'message': '代理不存在'}), 404

        # 标记为 disabled
        pool.update_proxy(proxy_id, {'status': 'disabled'})

        return jsonify({'success': True, 'message': '代理已禁用'})
    except Exception as e:
        return jsonify({'success': False, 'message': f'移除代理失败: {str(e)}'}), 500


@app.route('/api/proxy/account/binding', methods=['GET'])
def proxy_account_binding():
    """查看账号代理绑定关系"""
    try:
        binding_mgr = get_binding_manager()
        bindings = binding_mgr.get_all_bindings()

        return jsonify({'success': True, 'data': bindings})
    except Exception as e:
        return jsonify({'success': False, 'message': f'获取绑定关系失败: {str(e)}'}), 500


@app.route('/api/proxy/account/switch', methods=['POST'])
def proxy_account_switch():
    """手动切换账号代理"""
    data = request.json or {}
    phone = data.get('phone')

    if not phone:
        return jsonify({'success': False, 'message': '缺少 phone 参数'}), 400

    try:
        binding_mgr = get_binding_manager()
        pool = get_proxy_pool()

        # 获取当前绑定
        binding = binding_mgr.get_binding(phone)
        if not binding:
            return jsonify({'success': False, 'message': '账号未绑定代理'}), 404

        current_proxy_id = binding['proxy_id']

        # 获取新代理（排除当前代理）
        new_proxy = pool.get_available_proxy(exclude=[current_proxy_id])
        if not new_proxy:
            return jsonify({'success': False, 'message': '没有可用的代理'}), 400

        # 永久切换
        binding_mgr.permanent_switch(phone, new_proxy['id'])

        return jsonify({
            'success': True,
            'data': {'new_proxy_id': new_proxy['id']},
            'message': f'代理切换成功: {new_proxy["id"]}'
        })
    except Exception as e:
        return jsonify({'success': False, 'message': f'切换代理失败: {str(e)}'}), 500


@app.route('/api/proxy/statistics', methods=['GET'])
def proxy_statistics():
    """获取代理池统计数据"""
    try:
        pool = get_proxy_pool()
        binding_mgr = get_binding_manager()

        # 代理统计
        all_proxies = pool.get_all_proxies()
        stats = {
            'total_proxies': len(all_proxies),
            'by_status': {},
            'by_city': {},
            'total_bound_accounts': 0,
            'total_requests': 0,
            'total_success': 0,
            'total_fail': 0
        }

        # 从绑定关系中实时统计账号数（修复缓存计数不准确的问题）
        all_bindings = binding_mgr.get_all_bindings()

        # 按代理ID统计实际绑定的账号数
        proxy_binding_count = {}
        for binding in all_bindings:
            proxy_id = binding.get('proxy_id')
            if proxy_id:
                proxy_binding_count[proxy_id] = proxy_binding_count.get(proxy_id, 0) + 1

        # 按状态统计
        for proxy in all_proxies:
            status = proxy['status']
            stats['by_status'][status] = stats['by_status'].get(status, 0) + 1

            # 获取实际绑定账号数（从绑定关系统计，而非代理缓存）
            proxy_id = proxy['id']
            actual_bound_count = proxy_binding_count.get(proxy_id, 0)

            # 按城市统计
            city = proxy.get('city', '未知')
            if city not in stats['by_city']:
                stats['by_city'][city] = {
                    'count': 0,
                    'bound_accounts': 0
                }
            stats['by_city'][city]['count'] += 1
            stats['by_city'][city]['bound_accounts'] += actual_bound_count

            # 累计统计（使用实际绑定数）
            stats['total_bound_accounts'] += actual_bound_count
            stats['total_success'] += proxy.get('success_count', 0)
            stats['total_fail'] += proxy.get('fail_count', 0)

        # 总请求数
        stats['total_requests'] = stats['total_success'] + stats['total_fail']

        # 成功率
        if stats['total_requests'] > 0:
            stats['success_rate'] = f"{stats['total_success'] / stats['total_requests'] * 100:.2f}%"
        else:
            stats['success_rate'] = "0.00%"

        return jsonify({'success': True, 'data': stats})
    except Exception as e:
        return jsonify({'success': False, 'message': f'获取统计数据失败: {str(e)}'}), 500


@app.route('/api/proxy/health/check', methods=['POST'])
def proxy_health_check():
    """手动触发健康检查"""
    data = request.json or {}
    proxy_id = data.get('proxy_id')

    if not proxy_id:
        return jsonify({'success': False, 'message': '缺少 proxy_id 参数'}), 400

    try:
        pool = get_proxy_pool()

        # 执行健康检查
        result = pool.check_proxy_health(proxy_id)

        return jsonify({'success': True, 'data': result})
    except Exception as e:
        return jsonify({'success': False, 'message': f'健康检查失败: {str(e)}'}), 500


# ========== 站大爷(zdtps)代理白名单管理 ==========

@app.route('/api/proxy/resolve', methods=['POST'])
def proxy_resolve():
    """解析一条代理（通常是注册固定代理）的真实出口 IP 与归属省市。"""
    data = request.json or {}
    fixed = _request_fixed_proxy({'fixed_proxy': data.get('proxy') or data.get('fixed_proxy') or ''})
    if not fixed:
        return jsonify({'success': False, 'message': '缺少 proxy'}), 400
    exit_ip, prov, city = _fixed_proxy_geo(
        fixed, str(data.get('province') or ''), str(data.get('city') or ''))
    return jsonify({'success': True, 'data': {
        'exit_ip': exit_ip, 'province': prov, 'city': city}})


@app.route('/api/proxy/egress_ip', methods=['GET'])
def proxy_egress_ip():
    """查本机(运行本服务的机器)公网出口 IP(直连探测,多出口全列)。用于确认要加哪些 IP 进白名单。"""
    try:
        ips = utils.get_egress_ip(want_all=True)
        return jsonify({'success': True, 'data': {'egress_ips': ips}})
    except Exception as e:
        return jsonify({'success': False, 'message': f'探测出口IP失败: {str(e)}'}), 500


@app.route('/api/proxy/whitelist', methods=['GET'])
def proxy_whitelist_get():
    """查站大爷当前白名单 IP 列表。可选 ?merchant_id=。"""
    merchant_id = request.args.get('merchant_id') or MERCHANT_ID_DEFAULT
    lst = utils.zdtps_whitelist_list(merchant_id)
    if lst is None:
        return jsonify({'success': False, 'message': '查询白名单失败(见日志)'}), 502
    return jsonify({'success': True, 'data': {'whitelist': lst}})


@app.route('/api/proxy/whitelist/add', methods=['POST'])
def proxy_whitelist_add():
    """加白名单。body: {ip?(不传=加本机当前出口IP; 传则 str/逗号分隔多个), merchant_id?}。

    被「在其他实例/其他用户有绑定」拒绝时，会自动从 config.ZDTPS_LEGACY_INSTANCES 的旧实例解绑后重试。
    """
    data = request.json or {}
    merchant_id = data.get('merchant_id') or MERCHANT_ID_DEFAULT
    ok, msg, released = utils.zdtps_whitelist_add_smart(ip=data.get('ip'), merchant_id=merchant_id)
    return jsonify({'success': ok, 'message': msg,
                    'data': {'released_from': released,
                             'whitelist': utils.zdtps_whitelist_list(merchant_id)}}), (200 if ok else 502)


@app.route('/api/proxy/whitelist/auto', methods=['POST'])
def proxy_whitelist_auto():
    """出口 IP 自愈(定时任务 / 人工排查用)：探测本机出口IP → 查白名单 → 缺的补上。

    和 ProxyError 后的后台刷新走同一个 utils.ensure_egress_whitelisted：
    涵盖「新 IP 不在白名单」和「新 IP 被历史实例占着(AddWhiteIp 被拒)」两种情况。
    """
    data = request.json or {}
    merchant_id = data.get('merchant_id') or MERCHANT_ID_DEFAULT
    try:
        egress = utils.ensure_egress_whitelisted(merchant_id)
        lst = utils.zdtps_whitelist_list(merchant_id)
        ok = bool(egress) and lst is not None and all(ip in lst for ip in egress)
        return jsonify({'success': ok,
                        'data': {'egress': egress, 'whitelist': lst}}), (200 if ok else 502)
    except Exception as e:
        return jsonify({'success': False, 'message': f'自愈失败: {e}'}), 500


@app.route('/api/proxy/whitelist/del', methods=['POST'])
def proxy_whitelist_del():
    """删白名单 IP。body: {ip(必填, str/逗号分隔多个), merchant_id?}。"""
    data = request.json or {}
    ip = data.get('ip')
    if not ip:
        return jsonify({'success': False, 'message': '缺少 ip 参数'}), 400
    merchant_id = data.get('merchant_id') or MERCHANT_ID_DEFAULT
    ok, msg = utils.zdtps_whitelist_del(ip, merchant_id=merchant_id)
    return jsonify({'success': ok, 'message': msg,
                    'data': {'whitelist': utils.zdtps_whitelist_list(merchant_id)}}), (200 if ok else 502)


# 白名单同步节流窗口（秒）：外部每分钟调一次，接口内按商户 30 分钟一次
WHITELIST_SYNC_INTERVAL = 1800


def _whitelist_call(url: str, timeout: int = 15):
    """调一次 URL 模板型白名单接口（神龙/站大爷）。

    不同代理商成功表达不同（神龙 {"code":200}、站大爷 {"code":"10001"}），
    判定放宽为：HTTP 200 且 body 里 code=200 / code=1007 / code=10001 / success=true。
    1007=已存在（幂等成功，重复同步必然遇到），不能当失败，否则 last_ip 永远更新不了。
    """
    try:
        r = requests.get(url, timeout=timeout)
        body = (r.text or '')[:200]
        good = r.status_code == 200 and (
            '"code":200' in body or '"code": 200' in body
            or '"code":1007' in body or '"code": 1007' in body
            or '"code":"10001"' in body or '"code": "10001"' in body
            or '"success":true' in body or '"success": true' in body
        )
        return good, 'HTTP %s %s' % (r.status_code, body)
    except Exception as e:
        return False, '%s: %s' % (type(e).__name__, str(e)[:120])


# ---------- 星宇通道白名单（2026-11-25）----------
# 官方开放 API：https://open.xingyuip.com ，通道级鉴权 sign=md5("{channel_id}-{channel_secret}")
# 与提取接口 api.xingyuip.com:6002 不是同一个地址。增删都是 POST + JSON body {ips:[...]}。
import hashlib as _hashlib


def _xingyu_sign(channel_id: str, secret: str) -> str:
    return _hashlib.md5(('%s-%s' % (channel_id, secret)).encode('utf-8')).hexdigest()


def _xingyu_call(base: str, path: str, payload: dict, timeout: int = 20):
    """调一次星宇开放 API（增删白名单）。返回 (ok, msg, ips)。成功判据 code==0。"""
    url = base.rstrip('/') + path
    try:
        r = requests.post(url, json=payload, timeout=timeout)
        body = (r.text or '')[:400]
        try:
            data = r.json()
        except Exception:
            data = {}
        code = data.get('code')
        ok = r.status_code == 200 and (code == 0 or code == '0')
        ips = (data.get('data') or {}).get('ips') or []
        return ok, 'HTTP %s %s' % (r.status_code, body), ips
    except Exception as e:
        return False, '%s: %s' % (type(e).__name__, str(e)[:120]), []


def _xingyu_get_ips(base: str, payload: dict, timeout: int = 20):
    """查星宇通道白名单列表。返回 (ok, ips, msg)。"""
    url = base.rstrip('/') + '/api/channel/whitelist'
    try:
        r = requests.get(url, params={'channel_id': payload['channel_id'], 'sign': payload['sign']}, timeout=timeout)
        try:
            data = r.json()
        except Exception:
            data = {}
        code = data.get('code')
        ok = r.status_code == 200 and (code == 0 or code == '0')
        ips = (data.get('data') or {}).get('ips') or []
        return ok, ips, 'HTTP %s' % r.status_code
    except Exception as e:
        return False, [], '%s: %s' % (type(e).__name__, str(e)[:120])


def _sync_xingyu(cfg, cur, last_ip, fixed, ip_key):
    """星宇一家配置的加白同步。返回 (ok_all, steps)。

    逻辑：算 sign → GET 查名单 → 出口 IP 不在则 POST add（加完等几秒复查，容忍缓存延迟）
    → 换 IP 则 POST delete 旧 IP（当前 IP 绝不删）→ 固定 IP 每次 ensure。
    """
    steps, ok_all = [], True
    base = str(cfg.get('open_api_base') or 'https://open.xingyuip.com').strip()
    cid = str(cfg.get('channel_id') or '').strip()
    secret = str(cfg.get('channel_secret') or '').strip()
    if not cid or not secret:
        return False, [{'action': 'skip', 'msg': '星宇配置缺 channel_id/channel_secret'}]
    payload = {'channel_id': int(cid) if cid.isdigit() else cid,
               'sign': _xingyu_sign(cid, secret)}

    ok_q, ips, msg_q = _xingyu_get_ips(base, payload)
    steps.append({'action': 'query', 'ok': ok_q, 'count': len(ips), 'msg': msg_q})
    if not ok_q:
        return False, steps

    # 1) 固定 IP：不在名单就加（幂等）
    for ip in fixed:
        if ip in ips:
            steps.append({'action': 'add_fixed', 'ip': ip, 'ok': True, 'msg': '已在名单'})
            continue
        ok, msg, new_ips = _xingyu_call(base, '/api/channel/whitelist/add',
                                        dict(payload, ips=[ip]))
        steps.append({'action': 'add_fixed', 'ip': ip, 'ok': ok, 'msg': msg})
        ok_all = ok_all and ok
        if ok:
            ips = new_ips if new_ips else ips + [ip]

    # 2) 动态出口：不在名单就加；加完等几秒复查（星宇加白到提取节点有缓存延迟，约 8s）
    if cur:
        if cur in ips:
            steps.append({'action': 'ensure_cur', 'ip': cur, 'ok': True, 'msg': '已在名单'})
        else:
            ok, msg, new_ips = _xingyu_call(base, '/api/channel/whitelist/add',
                                            dict(payload, ips=[cur]))
            steps.append({'action': 'add_new', 'ip': cur, 'ok': ok, 'msg': msg})
            if not ok:
                ok_all = False
            else:
                ips = new_ips if new_ips else ips + [cur]
                # 容忍缓存延迟：等 6 秒后查一次，若仍未生效按成功处理（add 接口已返回 code=0）
                try:
                    time.sleep(6)
                    ok2, ips2, _ = _xingyu_get_ips(base, payload)
                    if ok2:
                        ips = ips2
                        steps.append({'action': 'recheck', 'ok': True, 'in_list': cur in ips})
                except Exception:
                    pass
        # 换 IP 才删旧的（当前 IP 绝不删）——用户明确要求保留此逻辑
        if last_ip and cur != last_ip and last_ip in ips:
            ok_del, msg_del, _ = _xingyu_call(base, '/api/channel/whitelist/delete',
                                              dict(payload, ips=[last_ip]))
            steps.append({'action': 'del_old', 'ip': last_ip, 'ok': ok_del, 'msg': msg_del})
        try:
            _cap_redis.set(ip_key, cur)  # 仅 add 成功后更新（ok_all 为真或当前 IP 已在名单）
        except Exception:
            pass
    else:
        steps.append({'action': 'skip', 'ip': '', 'ok': False, 'msg': '取不到出口 IP'})
        ok_all = False
    return ok_all, steps


# ---------- 烈马通道白名单（2026-12-27）----------
# 开放平台：https://openapi.liemaip.com/external_api/ppy/user-white-list/{page|add|del}
# Bearer token 属于【具体商户】（Redis Hash mkt:prod:{商户}:whitelist:liemai 的 token 字段），
# 不在 94 配置文件、不跨商户共享。查询 body.list[].whiteListIp；增删 body {"ip": "..."}。
def _liemai_call(base: str, path: str, token: str, payload: dict, timeout: int = 20):
    """调一次烈马开放平台白名单接口。返回 (ok, msg, ips)。成功判据 code==0。"""
    url = base.rstrip('/') + path
    try:
        r = requests.post(url, json=payload,
                          headers={'Authorization': 'Bearer ' + token,
                                   'Content-Type': 'application/json'},
                          timeout=timeout)
        body = (r.text or '')[:400]
        try:
            data = r.json()
        except Exception:
            data = {}
        code = data.get('code')
        ok = r.status_code == 200 and (code == 0 or code == '0')
        b = data.get('body')
        if not isinstance(b, dict):
            b = {}
        ips = [str(x.get('whiteListIp') or '').strip()
               for x in (b.get('list') or []) if isinstance(x, dict) and x.get('whiteListIp')]
        return ok, ('HTTP %s' % r.status_code if ok else 'HTTP %s %s' % (r.status_code, body)), ips
    except Exception as e:
        return False, '%s: %s' % (type(e).__name__, str(e)[:120]), []


def _sync_liemai(cfg, cur, last_ip, fixed, ip_key):
    """烈马一家配置的加白同步。返回 (ok_all, steps)。"""
    steps, ok_all = [], True
    base = str(cfg.get('open_api_base') or 'https://openapi.liemaip.com/external_api').strip()
    api_path = str(cfg.get('api_path') or '/ppy/user-white-list').strip()
    token = str(cfg.get('token') or '').strip()
    if not token:
        return False, [{'action': 'skip', 'msg': '烈马白名单配置缺该商户的 token'}]

    ok_q, msg_q, ips = _liemai_call(base, api_path + '/page', token,
                                    {'pageNo': 1, 'pageSize': 100, 'ip': None})
    steps.append({'action': 'query', 'ok': ok_q, 'count': len(ips), 'msg': msg_q})
    if not ok_q:
        return False, steps

    for ip in fixed:
        if ip in ips:
            steps.append({'action': 'add_fixed', 'ip': ip, 'ok': True, 'msg': '已在名单'})
            continue
        ok, msg, _ = _liemai_call(base, api_path + '/add', token, {'ip': ip})
        steps.append({'action': 'add_fixed', 'ip': ip, 'ok': ok, 'msg': msg})
        ok_all = ok_all and ok
        if ok:
            ips = ips + [ip]
            time.sleep(2)

    if cur:
        if cur in ips:
            steps.append({'action': 'ensure_cur', 'ip': cur, 'ok': True, 'msg': '已在名单'})
        else:
            ok, msg, _ = _liemai_call(base, api_path + '/add', token, {'ip': cur})
            steps.append({'action': 'add_new', 'ip': cur, 'ok': ok, 'msg': msg})
            if not ok:
                ok_all = False
            else:
                ips = ips + [cur]
        # 换 IP 才删旧的（当前 IP 绝不删）
        if last_ip and cur != last_ip and last_ip in ips:
            ok_del, msg_del, _ = _liemai_call(base, api_path + '/del', token, {'ip': last_ip})
            steps.append({'action': 'del_old', 'ip': last_ip, 'ok': ok_del, 'msg': msg_del})
        try:
            _cap_redis.set(ip_key, cur)
        except Exception:
            pass
    else:
        steps.append({'action': 'skip', 'ip': '', 'ok': False, 'msg': '取不到出口 IP'})
        ok_all = False
    return ok_all, steps


# ---------- 品赞（ipzan）白名单（2026-12-27）----------
# 接口都在 https://service.ipzan.com：
#   查询 whiteList-get?no=&userId=        data 为白名单列表（元素 id 即 IP）
#   加白 whiteList-add {no, ip, sign, replace=1}
#   删除 whiteList-del?no=&userId=&ip=
# sign = hex(AES-128-ECB/PKCS7("登录密码:套餐提取密匙:unix秒"))，key=签名密匙。
# userId/登录密码/签名密匙属于【具体商户】（Redis Hash mkt:prod:{商户}:whitelist:ipzan），
# 不进 94 配置文件、不跨商户共享；no/secret 从 extract_url 解析。
def _ipzan_sign(login_password: str, extract_secret: str, sign_secret: str) -> str:
    from Crypto.Cipher import AES
    key = (sign_secret or '').encode('utf-8')
    if len(key) not in (16, 24, 32):
        raise ValueError('签名密匙长度须为 16/24/32 字节（当前 %d）' % len(key))
    raw = ('%s:%s:%d' % (login_password, extract_secret, int(time.time()))).encode('utf-8')
    pad = AES.block_size - (len(raw) % AES.block_size)
    raw = raw + bytes([pad]) * pad
    return AES.new(key, AES.MODE_ECB).encrypt(raw).hex()


def _ipzan_call(base: str, path: str, params: dict = None, json_body: dict = None,
                timeout: int = 20):
    """调一次品赞接口。返回 (ok, msg, data)。成功判据 code==0（数字或字符串）。"""
    url = base.rstrip('/') + path
    try:
        if json_body is not None:
            r = requests.post(url, json=json_body, timeout=timeout)
        else:
            r = requests.get(url, params=params or {}, timeout=timeout)
        body = (r.text or '')[:400]
        try:
            data = r.json()
        except Exception:
            data = {}
        code = data.get('code') if isinstance(data, dict) else None
        ok = r.status_code == 200 and str(code) == '0'
        msg = (data.get('message') or data.get('msg') or '') if isinstance(data, dict) else ''
        if not ok and not msg:
            msg = 'HTTP %s %s' % (r.status_code, body)
        return ok, msg, (data.get('data') if isinstance(data, dict) else None)
    except Exception as e:
        return False, '%s: %s' % (type(e).__name__, str(e)[:120]), None


def _ipzan_list_ips(data) -> list:
    """品赞白名单列表：data 可能是数组或含 list/records 的对象；元素 id 即 IP。"""
    rows = data
    if isinstance(rows, dict):
        rows = rows.get('list') or rows.get('records') or rows.get('rows') or []
    out = []
    if isinstance(rows, list):
        for it in rows:
            if isinstance(it, dict):
                ip = str(it.get('id') or it.get('ip') or '').strip()
            else:
                ip = str(it or '').strip()
            if ip and ip not in out:
                out.append(ip)
    return out


def _sync_ipzan(cfg, cur, last_ip, fixed, ip_key):
    """品赞一家配置的加白同步。返回 (ok_all, steps)。"""
    from urllib.parse import urlparse, parse_qs
    steps, ok_all = [], True
    base = str(cfg.get('open_api_base') or 'https://service.ipzan.com').strip()
    extract_url = str(cfg.get('extract_url') or '')
    q = {k: v[0] for k, v in parse_qs(urlparse(extract_url).query).items()} if extract_url else {}
    no = str(cfg.get('no') or q.get('no') or '').strip()
    secret = str(cfg.get('secret') or q.get('secret') or '').strip()
    user_id = str(cfg.get('user_id') or '').strip()
    password = str(cfg.get('password') or '')
    sign_secret = str(cfg.get('sign_secret') or '')
    if not no or not secret:
        return False, [{'action': 'skip', 'msg': '品赞配置缺套餐 no / secret（请重新粘贴提取链接）'}]
    if not user_id or not password or not sign_secret:
        return False, [{'action': 'skip', 'msg': '品赞白名单配置缺该商户的 userId / 登录密码 / 签名密匙'}]

    ok_q, msg_q, data = _ipzan_call(base, '/whiteList-get', params={'no': no, 'userId': user_id})
    ips = _ipzan_list_ips(data) if ok_q else []
    steps.append({'action': 'query', 'ok': ok_q, 'count': len(ips), 'msg': msg_q})
    if not ok_q:
        return False, steps

    def _sign():
        return _ipzan_sign(password, secret, sign_secret)

    # 1) 固定 IP：不在名单就加（幂等）
    for ip in fixed:
        if ip in ips:
            steps.append({'action': 'add_fixed', 'ip': ip, 'ok': True, 'msg': '已在名单'})
            continue
        try:
            sign = _sign()
        except Exception as e:
            steps.append({'action': 'add_fixed', 'ip': ip, 'ok': False, 'msg': str(e)[:120]})
            ok_all = False
            break
        ok, msg, _ = _ipzan_call(base, '/whiteList-add',
                                 json_body={'no': no, 'ip': ip, 'sign': sign, 'replace': 1})
        steps.append({'action': 'add_fixed', 'ip': ip, 'ok': ok, 'msg': msg})
        ok_all = ok_all and ok
        if ok:
            ips = ips + [ip]
            time.sleep(1)

    # 2) 动态出口
    if cur:
        added_cur = False
        if cur in ips:
            steps.append({'action': 'ensure_cur', 'ip': cur, 'ok': True, 'msg': '已在名单'})
            added_cur = True
        else:
            # 品赞白名单仅支持 1 秒 1 次请求；新增失败时重试并回滚旧 IP，避免出现白名单空窗
            def _add_with_retry(ip, tries=3):
                last = ''
                for i in range(tries):
                    if i > 0:
                        time.sleep(1.5 * i)
                    try:
                        sgn = _sign()
                    except Exception as e:
                        return False, str(e)[:120]
                    ok_add, msg_add, _ = _ipzan_call(
                        base, '/whiteList-add',
                        json_body={'no': no, 'ip': ip, 'sign': sgn, 'replace': 1})
                    last = msg_add
                    if ok_add:
                        return True, msg_add
                return False, last

            removed_old = False
            # 换 IP 且旧 IP 还在名单：先删旧释放白名单位（品赞名单容量有限，
            # 满员时 replace=1 会挤掉最早那条，可能是固定 IP）
            if last_ip and cur != last_ip and last_ip in ips:
                ok_del, msg_del, _ = _ipzan_call(base, '/whiteList-del',
                                                 params={'no': no, 'userId': user_id, 'ip': last_ip})
                steps.append({'action': 'del_old', 'ip': last_ip, 'ok': ok_del, 'msg': msg_del})
                if ok_del:
                    ips = [x for x in ips if x != last_ip]
                    removed_old = True
                    time.sleep(1.2)  # 品赞白名单接口 1 秒限 1 次
            ok, msg = _add_with_retry(cur)
            steps.append({'action': 'add_new', 'ip': cur, 'ok': ok, 'msg': msg})
            if ok:
                ips = ips + [cur]
                added_cur = True
            else:
                ok_all = False
                # 新增新 IP 失败时把旧 IP 加回去，避免白名单里一个都没有
                if removed_old:
                    time.sleep(1.2)
                    ok_rb, msg_rb = _add_with_retry(last_ip)
                    steps.append({'action': 'rollback_old', 'ip': last_ip, 'ok': ok_rb, 'msg': msg_rb})
                    if ok_rb:
                        ips = ips + [last_ip]
        # 只有当前 IP 真在白名单里才更新 last_ip；否则保留旧值，下次同步继续修复
        if added_cur:
            try:
                _cap_redis.set(ip_key, cur)
            except Exception:
                pass
    else:
        steps.append({'action': 'skip', 'ip': '', 'ok': False, 'msg': '取不到出口 IP'})
        ok_all = False
    return ok_all, steps


@app.route('/api/proxy/whitelist/sync', methods=['POST'])
def proxy_whitelist_sync():
    """商户代理白名单同步（商户 × 代理商多配置，2026-11-25）。

    配置来源：Redis Hash `mkt:prod:{商户}:whitelist:{provider}`（平台保存时写入，94 不连平台 DB）
      mode=url_template：add_url 必填含 {ip}、del_url 选填（神龙/站大爷，原逻辑）
      mode=xingyu：channel_id/channel_secret/open_api_base（星宇专用 JSON API）
      mode=liemai：token（商户自己的开放平台 token）/open_api_base/api_path（烈马专用）
      mode=ipzan：user_id/password/sign_secret（商户自己的品赞凭据）+ extract_url 里的 no/secret（品赞专用）
      fixed_ips 常驻 IP（只加不删）、enabled='1' 才同步

    body：{merchant_id?(不传=扫全部), force?(忽略节流)}
    动态出口变化时：仅当 last_ip 存在且 cur != last_ip 才删旧 IP，当前 IP 绝不删。
    """
    data = request.get_json(silent=True) or {}
    only = str(data.get('merchant_id') or '').strip()
    force = bool(data.get('force'))

    targets = []
    try:
        # 新格式（按 provider 分 key）：mkt:prod:{商户}:whitelist:{provider}
        # 排除运行态后缀 key（:last_ip / :last_sync / :sync_requested）
        skip_suffix = (':last_ip', ':last_sync', ':sync_requested', ':last_sync_msg')
        for key in _cap_redis.scan_iter(match='mkt:prod:*:whitelist:*', count=200):
            s = str(key)
            if s.endswith(skip_suffix):
                continue
            parts = s.split(':')
            if len(parts) < 5:
                continue
            if only and parts[2] != only:
                continue
            targets.append((parts[2], parts[4], s))
        # 兼容旧格式（单 Hash，无 provider）：按 url_template 处理
        for key in _cap_redis.scan_iter(match='mkt:prod:*:whitelist', count=200):
            s = str(key)
            parts = s.split(':')
            if len(parts) < 4:
                continue
            if only and parts[2] != only:
                continue
            targets.append((parts[2], 'legacy', s))
    except Exception as e:
        return jsonify({'success': False, 'message': '扫描白名单配置失败: %s' % e}), 500

    if only and not targets:
        return jsonify({'success': False, 'message': '该商户没有启用的白名单配置'}), 400

    results = []
    for m, provider, key in targets:
        try:
            cfg = _cap_redis.hgetall(key)
        except Exception as e:
            results.append({'merchant_id': m, 'provider': provider, 'ok': False, 'msg': '读配置失败: %s' % e})
            continue
        if str(cfg.get('enabled') or '') != '1':
            continue
        mode = str(cfg.get('mode') or ('xingyu' if provider == 'xingyu' else 'url_template'))

        req_key, sync_key, ip_key = key + ':sync_requested', key + ':last_sync', key + ':last_ip'
        try:
            requested = _cap_redis.exists(req_key) == 1
            last_ts = float(_cap_redis.get(sync_key) or 0)
        except Exception:
            requested, last_ts = False, 0
        if not force and not requested and (time.time() - last_ts) < WHITELIST_SYNC_INTERVAL:
            continue

        del_url = str(cfg.get('del_url') or '').strip()
        # 商户自定义固定 IP + 全局常驻 IP（config.GLOBAL_FIXED_IPS），去重且顺序稳定。
        # 常驻 IP 无条件加白（只加不删），商户不用在后台手填。
        # 烈马/品赞的白名单有名额上限且加新会自动挤掉最旧；不叠加全局常驻 IP，
        # 只保商户自己填的固定 IP + 当前出口，避免互挤把当前出口顶掉。
        global_ips = [] if mode in ('liemai', 'ipzan') else list(GLOBAL_FIXED_IPS)
        fixed = []
        for ip in [x.strip() for x in str(cfg.get('fixed_ips') or '').split(',') if x.strip()] + global_ips:
            if ip not in fixed:
                fixed.append(ip)
        cur = utils.get_egress_ip()
        try:
            last_ip = _cap_redis.get(ip_key) or ''
        except Exception:
            last_ip = ''

        if mode == 'xingyu':
            ok_all, steps = _sync_xingyu(cfg, cur, last_ip, fixed, ip_key)
        elif mode == 'liemai':
            ok_all, steps = _sync_liemai(cfg, cur, last_ip, fixed, ip_key)
        elif mode == 'ipzan':
            ok_all, steps = _sync_ipzan(cfg, cur, last_ip, fixed, ip_key)
        else:
            add_url = str(cfg.get('add_url') or '').strip()
            if not add_url or '{ip}' not in add_url:
                results.append({'merchant_id': m, 'provider': provider, 'ok': False,
                                'msg': 'add_url 缺失或不含 {ip}'})
                continue
            steps, ok_all = [], True
            # 固定 IP：每次 ensure（幂等，防止被别人删掉）
            for ip in fixed:
                ok, msg = _whitelist_call(add_url.replace('{ip}', ip))
                steps.append({'action': 'add_fixed', 'ip': ip, 'ok': ok, 'msg': msg})
                ok_all = ok_all and ok
            # 动态出口：每次 ensure（神龙对已存在 IP 返回 1007，幂等安全）
            if cur:
                ok, msg = _whitelist_call(add_url.replace('{ip}', cur))
                action = 'add_new' if (cur != last_ip) else 'ensure_cur'
                steps.append({'action': action, 'ip': cur, 'ok': ok, 'msg': msg})
                if ok:
                    try:
                        _cap_redis.set(ip_key, cur)
                    except Exception:
                        pass
                else:
                    ok_all = False
                # 仅真换过 IP 才删旧（当前 IP 绝不删）
                if last_ip and cur != last_ip and del_url:
                    ok_del, msg_del = _whitelist_call(del_url.replace('{ip}', last_ip))
                    steps.append({'action': 'del_old', 'ip': last_ip, 'ok': ok_del, 'msg': msg_del})
            else:
                steps.append({'action': 'skip', 'ip': '', 'ok': False, 'msg': '取不到出口 IP'})
                ok_all = False

        try:
            _cap_redis.set(sync_key, str(int(time.time())))
            if requested:
                _cap_redis.delete(req_key)
            _cap_redis.hset(key, 'last_sync_msg',
                            ('OK ' if ok_all else 'FAIL ') + time.strftime('%Y-%m-%d %H:%M:%S'))
        except Exception:
            pass
        results.append({'merchant_id': m, 'provider': provider, 'ok': ok_all,
                        'egress': cur, 'last_ip': last_ip, 'steps': steps[:8]})

    # 品赞等限流失败后自动补一次（隔 2 秒）：避免一次同步失败留下空窗
    if any(r.get('provider') == 'ipzan' and not r.get('ok') for r in results):
        time.sleep(2)
        for r in results:
            if r.get('provider') != 'ipzan' or r.get('ok'):
                continue
            try:
                m = r['merchant_id']
                key = 'mkt:prod:%s:whitelist:ipzan' % m
                cfg = _cap_redis.hgetall(key)
                if not cfg or str(cfg.get('enabled') or '') != '1':
                    continue
                cur = utils.get_egress_ip()
                last_ip = _cap_redis.get(key + ':last_ip') or ''
                fixed = [x.strip() for x in str(cfg.get('fixed_ips') or '').split(',') if x.strip()]
                ok_all, steps = _sync_ipzan(cfg, cur, last_ip, fixed, key + ':last_ip')
                r['ok'] = ok_all
                r['egress'] = cur
                r['last_ip'] = last_ip
                r['steps'] = steps[:8]
                r['retried'] = True
                _cap_redis.set(key + ':last_sync', str(int(time.time())))
                _cap_redis.hset(key, 'last_sync_msg',
                                ('OK ' if ok_all else 'FAIL ') + time.strftime('%Y-%m-%d %H:%M:%S'))
            except Exception as e:
                app.logger.warning('[whitelist-sync] 品赞自动重试失败 merchant=%s err=%s' % (r.get('merchant_id'), e))

    app.logger.info('[whitelist-sync] 同步配置数=%d' % len(results))
    return jsonify({'success': True, 'data': {'synced': len(results), 'details': results}})


@app.route('/api/proxy/stats', methods=['GET'])
def proxy_stats_query():
    """
    查短效代理用量(按 源+省+市+日期)。默认近7天;?days=N 近N天;?date=YYYY-MM-DD 只查某天。
    可选过滤 ?source= ?province= ?city= ?merchant_id=。
    返回 {tree:{源:{省:{市:{日期:{req,proxy}}}}}, totals:{req,proxy}, dates:[...]}。
    req=请求(使用)次数, proxy=消耗(新提取)的短效代理数。
    """
    args = request.args
    merchant_id = args.get('merchant_id') or MERCHANT_ID_DEFAULT
    try:
        days = int(args.get('days', 7))
    except (TypeError, ValueError):
        days = 7
    res = utils.query_proxy_stats(
        merchant_id=merchant_id, days=days, date=args.get('date'),
        source=args.get('source'), province=args.get('province'), city=args.get('city'))
    return jsonify({'success': True, 'data': res})


# ========== 健康检查 ==========

@app.route('/health', methods=['GET'])
def health():
    """健康检查"""
    return jsonify({
        'status': 'ok',
        'service': 'mcd-api-refactored',
        'app_version': mcd_api.CLIENT_PROFILE.version,
        # 账号级 iOS 协议档版本（下单客户端日志按账号协议取对应版本号，避免写死）
        'ios_version': mcd_api.IOS_PROFILE.version,
        'upstream_api_base': mcd_api.API_BASE,
    })


def start_gunicorn():
    bind_address = '0.0.0.0:5001'
    worker_count = 5

    # 启动 server 前只加一次白名单(多 worker 不重复探测/添加)
    try:
        utils.ensure_egress_whitelisted(MERCHANT_ID_DEFAULT)
    except Exception as _e:
        print(f'⚠️  自动加白名单跳过: {_e}', flush=True)

    cmd = [
        sys.executable, '-m', 'gunicorn',
        '-w', str(worker_count),
        '-b', bind_address,
        '--access-logfile', os.path.join(LOG_DIR, 'mcd_server.log'),
        '--timeout', '100',
        'mcd_server:app'   # 改成实际文件名
    ]
    os.system("kill -9 $(ps -ef|grep mcd_server:app|grep -v grep|awk '{print $2}')")
    process = subprocess.Popen(cmd, cwd=CODE_DIR)
    return process

if __name__ == '__main__':
    # app.run(host='0.0.0.0', port=5001, debug=False)
    start_gunicorn()
