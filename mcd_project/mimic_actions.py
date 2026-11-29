# -*- coding: utf-8 -*-
"""模仿真机打开 APP 的启动动作序列（单一事实源）。

2026-11-29 用户要求：把散落在 keepalive.fake_launch / 下单 warmup / mcd_api
三处的「启动痕迹」动作封装成一类/一个文件，并按真机节奏发出——
整体目标是「更像真人，别一下就被看出是假的」。

真机依据：cap_20261128_2030_ADB 后台对照包（三轮一致）启动段 25 类接口，
精确相对时间轴（第 0 轮 20:32:57.309 起，秒）：
    t=0.000  config / newcomer-guide / UserWidget / tabBar / splash / account-base
    t=2.834  version-mdl / ab-experiments / version-upgrade
    t=5.436  remind-login-submit（≈同时 WS ws.mcd.cn/bff/pulse/ws 建连）
    t=8.174  city×2 / bias-grills
    t=8.807  device-collect / vicinity / home-index-user / app-exclusive /
             richpop / home-index / portal-v2 / vicinity / share / orderinfo /
             hotActivity / app-exclusive / home-index-user
    t=12.79  config(第2次) / portal-v3 / journey-calendar / msg-box-unread
→ 全程约 13 秒、6 批；每批内毫秒级并发，批与批之间是人看屏幕的停顿。
关键：**所有请求共用一个出口 IP**（真机一次打开不会中途换代理）；
      **批间有停顿、批内有并发**——这是「像真人」的核心，不是一次性 25 个并发轰出去。

本模块只描述「动作表 + 节奏调度」，不含 HTTP 细节：
  - 调用方注入 executor(label, func_name, kwargs) -> (ok: bool, msg: str)，
    由 executor 决定是进程内直调 mcd_api（保活）还是走 HTTP（下单不需要，下单仍走服务端）。
  - ctx 提供 city_code / store_code / lat / lng / um_token / be_code；
    带前置条件的动作缺条件则自动跳过，绝不发空参数请求。

公开入口：
  run_mimic(executor, ctx, profile='live' | 'order') -> dict
    profile='live'  完整 6 批、时间轴 ×1.0  ≈ 15s（保活，无人等待）
    profile='order' 6 批、时间轴 ×0.4 ≈ 6s（下单预算内，节奏仍在，只是压缩）
"""
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from concurrent.futures import TimeoutError as FuturesTimeout

# 真机 6 批的相对目标时刻（秒），来自 11-28 后台包第 0 轮实测
# 批 0..5 分别对应 0 / 2.834 / 5.436 / 8.174 / 8.807 / 12.79
BATCH_AT = (0.0, 2.834, 5.436, 8.174, 8.807, 12.79)

# 时间轴缩放：保活全量，下单压进 6s 预算（12.79 × 0.4 ≈ 5.1s + 末批响应）
PROFILE_SCALE = {'live': 1.0, 'order': 0.4}

# 单请求最长等待（秒）：真机接口 1~8ms，走代理 1.4~3s，留足余量
REQ_TIMEOUT = 6.0

# 动作表：(label, 目标批, mcd_api 函数名, 需要的 ctx 字段元组, 额外固定 kwargs 构造)
# 需要字段为空元组 = 无条件发；city_code/store_code/lat_lng 缺失则跳过该动作。
# 构造 kwargs 的函数签名 f(ctx) -> dict；None 表示无额外参数。
ACTIONS = [
    # ---- 批 0：t=0.000 冷启动 6 连（毫秒级）----
    ('拉配置',        0, 'get_normal_config',       (), None),
    ('新人引导',      0, 'get_newcomer_guide',     ('city_code',),
     lambda c: {'city_code': c['city_code']}),
    ('用户组件',      0, 'get_user_widget',        (), None),
    ('首页tab',       0, 'get_home_tabbar',        (), None),
    ('闪屏',          0, 'get_home_splash',        (), None),
    ('账户中心',      0, 'get_account_center_base', (), None),

    # ---- 批 1：t=2.834 版本与实验 ----
    ('模块上报1',     1, 'post_version_mdl',       (), None),
    ('模块上报2',     1, 'post_version_mdl',       (), None),
    ('实验分组',      1, 'get_ab_experiments',     (), None),
    ('版本升级',      1, 'get_version_upgrade',    (), None),

    # ---- 批 2：t=5.436 登录提醒（≈WS 建连时机，WS 由客户端侧单独管）----
    ('通知上报',      2, 'post_remind_login_submit', (), None),

    # ---- 批 3：t=8.174 城市与烤炉推荐 ----
    ('城市列表',      3, 'get_all_cities',         (), None),
    ('城市列表2',     3, 'get_all_cities',         (), None),
    ('烤炉推荐',      3, 'get_bias_grills_collection', (), None),

    # ---- 批 4：t=8.807 设备 + 附近 + 首页/会员 + 弹窗/专属 + 进店浏览 ----
    ('设备上报',      4, 'post_device_collect',
     ('city_code', 'lat', 'lng'),
     lambda c: {'city_code': c['city_code'], 'latitude': c['lat'],
                'longitude': c['lng'], 'um_token': c.get('um_token', '')}),
    ('附近门店',      4, 'get_nearby_stores',
     ('lat', 'lng'),
     lambda c: {'latitude': c['lat'], 'longitude': c['lng'], 'show_type': '4'}),
    ('首页用户态',    4, 'get_home_index_user',
     ('store_code',), lambda c: {'store_code': c['store_code']}),
    ('弹窗配置',      4, 'post_richpop_v2',
     ('store_code',),
     lambda c: {'city_code': c.get('city_code', ''), 'store_code': c['store_code']}),
    ('专属活动',      4, 'post_app_exclusive',
     ('store_code',),
     lambda c: {'city_code': c.get('city_code', ''), 'store_code': c['store_code']}),
    ('首页',          4, 'get_home_index',
     ('city_code', 'store_code'),
     lambda c: {'city_code': c['city_code'], 'store_code': c['store_code']}),
    ('会员',          4, 'get_member_portal',
     ('city_code',), lambda c: {'city_code': c['city_code']}),
    ('附近门店2',     4, 'get_nearby_stores',
     ('lat', 'lng'),
     lambda c: {'latitude': c['lat'], 'longitude': c['lng'], 'show_type': '4'}),
    ('分享配置',      4, 'get_normal_share',       (), None),
    ('订单摘要',      4, 'get_home_orderinfo',     (), None),
    ('热门活动',      4, 'get_hot_activity',       (), None),

    # ---- 批 5：t=12.79 收尾：config 第2次 + 会员v3 + 旅程 + 消息 ----
    ('配置2',         5, 'get_normal_config',      (), None),
    ('会员v3',        5, 'get_member_portal_v3',   (), None),
    ('旅程日历',      5, 'get_journey_calendar',   (), None),
    ('消息未读',      5, 'get_msg_box_unread',     (), None),

    # ---- 进店浏览补强（6 批之后单独一拍，真机是进店后才有）----
    # 这批不属于「启动 25 类」，但保活/下单原来都发了，收拢到这里保持行为不变。
    ('门店',          6, 'get_store_info',         ('store_code',),
     lambda c: {'store_code': c['store_code']}),
    ('菜单',          6, 'get_store_menu',         ('store_code',),
     lambda c: {'store_code': c['store_code']}),
    ('购物车',        6, 'get_cart',               ('store_code',),
     lambda c: {'store_code': c['store_code']}),
    ('券卡',          6, 'get_coupons_card',       ('store_code',),
     lambda c: {'store_code': c['store_code'], 'city_code': c.get('city_code', '')}),
    ('店内活动',      6, 'post_campaign_materials', ('store_code',),
     lambda c: {'store_code': c['store_code']}),
    ('常点的餐',      6, 'get_spc_frequent',       ('store_code',),
     lambda c: {'store_code': c['store_code']}),
    ('菜单活动',      6, 'get_menu_campaign',      ('store_code',),
     lambda c: {'store_code': c['store_code']}),
    ('定位城市',      6, 'get_city_by_location',   ('lat', 'lng'),
     lambda c: {'latitude': c['lat'], 'longitude': c['lng']}),
    ('门店标签',      6, 'get_store_hottags',      (), None),
]

# 进店补强批的目标时刻（批 6）：紧接批 5 之后
BATCH_AT_STORE = 13.6


def _build_plan(ctx):
    """按 ACTIONS + ctx 生成计划 [(target_s, label, func_name, kwargs), ...]。
    缺前置条件的动作跳过；同一批内保持 ACTIONS 声明顺序（贴近真机时序）。"""
    plan = []
    scale = PROFILE_SCALE.get(ctx.get('profile', 'live'), 1.0)
    for label, batch, fn, needs, kw_fn in ACTIONS:
        if any(not ctx.get(k) for k in needs):
            continue
        base = BATCH_AT_STORE if batch == 6 else BATCH_AT[batch]
        kwargs = kw_fn(ctx) if kw_fn else {}
        plan.append((base * scale, label, fn, kwargs or {}))
    plan.sort(key=lambda x: (x[0],))  # 稳定排序：同刻保持声明顺序
    return plan


def run_mimic(executor, ctx, profile='live', logger=None):
    """按真机节奏执行启动动作序列。

    executor(label, func_name, kwargs) -> (ok: bool, msg: str)
        由调用方注入，封装具体 HTTP/直调；本模块不关心传输。
    ctx: dict(city_code, store_code, lat, lng, um_token, be_code)
    profile: 'live'(≈15s) / 'order'(≈6s)

    返回 {'ok', 'total', 'elapsed', 'skipped', 'detail',
          'boot_ok', 'boot_total', 'store_ok', 'store_total'}
    """
    t0 = time.time()
    ctx = dict(ctx or {})
    ctx.setdefault('profile', profile)

    def _log(msg):
        if logger:
            try:
                logger(msg)
            except Exception:
                pass

    plan = _build_plan(ctx)
    total_defined = len(ACTIONS)
    skipped = total_defined - len(plan)
    if not plan:
        return {'ok': 0, 'total': 0, 'elapsed': round(time.time() - t0, 2),
                'skipped': skipped, 'detail': '',
                'boot_ok': 0, 'boot_total': 0, 'store_ok': 0, 'store_total': 0}

    # 错峰调度：主线程按目标时刻 submit，不等待单个请求 → 批内自然并发、批间有停顿。
    results = []
    with ThreadPoolExecutor(max_workers=max(len(plan), 1)) as ex:
        futs = {}
        for target, label, fn, kwargs in plan:
            wait = target - (time.time() - t0)
            if wait > 0:
                time.sleep(wait)
            futs[ex.submit(executor, label, fn, kwargs)] = (label, batch_of(label))

        # 统一收结果：as_completed 超时兜底 + 补收未完成（沿用已验证的收口写法）
        try:
            for fut in as_completed(futs, timeout=REQ_TIMEOUT + 6):
                label, grp = futs[fut]
                try:
                    ok, msg = fut.result(timeout=REQ_TIMEOUT)
                except Exception as e:
                    ok, msg = False, type(e).__name__ + ':' + str(e)[:40]
                results.append((label, bool(ok), msg, grp))
        except FuturesTimeout:
            pass
        for fut, (label, grp) in futs.items():
            if not any(r[0] == label for r in results):
                try:
                    ok, msg = fut.result(timeout=0.01)
                    results.append((label, bool(ok), msg, grp))
                except Exception:
                    results.append((label, False, '超时未返回', grp))

    boot = [r for r in results if r[3] == 'boot']
    store = [r for r in results if r[3] == 'store']
    det = '；'.join(
        '%s %s%s' % (r[0], 'ok' if r[1] else 'fail', (' ' + r[2]) if r[2] else '')
        for r in results)
    out = {
        'ok': sum(1 for r in results if r[1]),
        'total': len(results),
        'elapsed': round(time.time() - t0, 2),
        'skipped': skipped,
        'detail': det,
        'boot_ok': sum(1 for r in boot if r[1]),
        'boot_total': len(boot),
        'store_ok': sum(1 for r in store if r[1]),
        'store_total': len(store),
    }
    _log('mimic %s: %d/%d ok, skipped=%d, %.1fs' %
         (profile, out['ok'], out['total'], skipped, out['elapsed']))
    return out


def batch_of(label):
    """动作归属：后 9 个进店动作为 store，其余为 boot（保活/下单轨迹分组用）。"""
    store_labels = {'门店', '菜单', '购物车', '券卡', '店内活动',
                    '常点的餐', '菜单活动', '定位城市', '门店标签'}
    return 'store' if label in store_labels else 'boot'
