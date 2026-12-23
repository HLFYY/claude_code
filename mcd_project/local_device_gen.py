#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""local_device_gen.py —— 本地纯 HTTP 造数美设备(不用真机/frida)。

原理:一份真机 hook 来的 shortbox 模板(device_templates/ 下,见 ACTIVE_TEMPLATE),替换身份字段
     (android_id/机型/时间) → mcd_shumei_d.make_box 打包 → POST 数美注册接口 → 拿 B+smid。
     shortbox 不含硬件根字段(a84 等),故可批量造独立设备,绕开真机 706070 的物理机累计。
     硬件根/反篡改层只在 fullbox:a84(Widevine DRM 唯一ID)/a19(WiFi BSSID)/a144(字段完整性映射)
     /a74(调试器)/a75~a78(Xposed)/a172(虚拟输入设备)等。shortbox 白名单(35 字段)一个都不含,
     别往 box 里补这些——会被数美白名单过滤、补了也发不出,混入未知键还可能触发 1902。
     全字段含义/来源/真机值见 docs/数美box字段含义.md。
供 device_pool_redis.refill(build_mode='local') 调用;每台走新神龙短效代理注册。
"""
import os
import json
import time
import base64
import random
import string
import uuid

import requests

from mcd_shumei_d import make_box, _box_json
from device_builder import MODELS
import utils
import mcd_api

HERE = os.path.dirname(os.path.abspath(__file__))
# 设备模板统一放 device_templates/,命名「类型_设备_日期.json」(如 shortbox_MOA-AL00_20261021.json)。
# ACTIVE_TEMPLATE = 当前使用的干净 shortbox;换新云手机 hook 到新模板后,改这里指向新文件即可。
# ⚠️ 一份模板只配少量号:a2/a97 是数美「每次注册唯一」的现签 token,复用一份灌多台会被识别为克隆→整组连坐封。
#    详见 ../mcd/docs/踩坑与结论日志.md(a2/a97、706070 批量封号根源)。
TEMPLATE_DIR = os.path.join(HERE, 'device_templates')
ACTIVE_TEMPLATE = 'shortbox_STK-AL00_20261022.json'  # 当前干净模板(MOA-AL00 已烧)
FULL_ACTIVE_TEMPLATE = 'fullbox_STK-AL00_20261022.json'  # 当前干净模板(MOA-AL00 已烧)
# ACTIVE_TEMPLATE = 'shortbox_J510FN-dalao_20261030.json'
# ACTIVE_TEMPLATE = 'shortbox_A156E-dalao-au_20261102.json'
TEMPLATE = json.load(open(os.path.join(TEMPLATE_DIR, ACTIVE_TEMPLATE), encoding='utf-8'))
FULL_TEMPLATE = json.load(open(os.path.join(TEMPLATE_DIR, FULL_ACTIVE_TEMPLATE), encoding='utf-8'))

# ── shortbox 35 字段白名单(jadx 实证,数美 l111l1111lIl.l1l1I1l 这个 Set)──
# 只保留白名单内字段:脏模板带入的未知键会被数美丢弃,混进去还可能触发 1902;见 docs/数美box字段含义.md。
SHORTBOX_WHITELIST = {
    'a1', 'a2', 'a4', 'a6', 'a7', 'a9', 'a10', 'a18', 'a21', 'a24', 'a38', 'a39',
    'a40', 'a44', 'a46', 'a60', 'a62', 'a85', 'a96', 'a97', 'a98', 'a103', 'a108',
    'a109', 'a110', 'a111', 'a121', 'a125', 'a127', 'a133', 'a135', 'a136', 'a155',
    'a167', 'a168',
}
# ── 全新设备"首次注册"本不该带的字段(带了=替别的设备背现签token/空壳=克隆/关联 tell)──
# a2/a97/a108/a109/a110 = 注册态 holder 产出(服务器握手后才有),全新设备为空 → 删。
# a98/a111/a21 = 未注册设备为空的列表/占位 → 为空则删(别送空壳)。
# 注:a103(puuid) 不在此列——它是本地安装期 uuid,全新设备本就有,gen 里每台重随机。
FRESH_DROP = ('a2', 'a97', 'a108', 'a109', 'a110')
FRESH_DROP_IF_EMPTY = ('a98', 'a111', 'a21')

REGISTER_URL = "https://fp-it.fengkongcloud.com/deviceprofile/v4"
REGISTER_HEADERS = {
    "Content-Type": "application/octet-stream",
    "User-Agent": "Dalvik/2.1.0 (Linux; U; Android 10; Pixel Build/QP1A.190711.020)",
    "Host": "fp-it.fengkongcloud.com", "Accept-Encoding": "gzip", "Connection": "close",
}


def gen_shortbox():
    """模板 + 替换身份字段(每台不同) → 新设备 shortbox。返回 (box, model_dict)。"""
    m = random.choice(MODELS)
    box = json.loads(json.dumps(TEMPLATE))               # 深拷贝模板
    box['a38'] = mcd_api.CLIENT_PROFILE.version
    # ── ① 每台必须唯一的身份字段:随机(否则多台被判同一设备) ──
    box['a24'] = os.urandom(8).hex()                     # android_id
    box['a46'] = {"model": m["model"], "serial": "", "brand": m["brand"],
                  "manufacturer": m["manufacturer"], "fingerprint": m["fp"]}  # 机型四件套
    # a10(系统大版本)必须与机型指纹自洽:否则 a10 vs fingerprint 版本矛盾 = 风控 tell
    # (当前 A156E 模板 a10="16",但 MODELS 指纹是 Android 11/12,不改就是矛盾)
    try:
        box['a10'] = m["fp"].split(':', 1)[1].split('/', 1)[0]   # 取指纹里的 Android 版本,如 "11"
    except Exception:
        pass
    if 'a103' in box:
        box['a103'] = str(uuid.uuid4())                  # 每安装唯一 uuid
    if 'a60' in box:  box['a60'] = 'u0_a' + str(random.randint(100, 250))  # app 的 Linux UID(每安装不同)
    # ── ② 时间字段:取当下/近期(真机态) ──
    now = int(time.time() * 1000)
    box['a9'] = now
    box['a40'] = now - random.randint(1000, 99999)
    base = 1577836800000 + random.randint(0, 60 * 86400) * 1000
    box['a125'] = {"fit": base, "lut": base + random.randint(0, 30 * 86400) * 1000}  # 安装/更新时间
    # ── ③ 正常手机特征:写成真机常见值,别随机成异常/云机特征 ──
    # SIM 必须"有卡"(LOADED/READY),并去掉 sys.usb.state=mtp、adb 等 USB 调试痕迹
    # (红手指等云机实测 gsm.sim.state=ABSENT → 直接暴露无卡,这里强制有卡)
    box['a18'] = {"gsm.sim.state": random.choice(["LOADED", "READY"])}
    # a44 网络类型:只用抓包确认过的真机值 WIFI;没拿到蜂窝的确切字符串,别凭空造 "4G" 反而成新 tell
    box['a44'] = "WIFI"
    # a4 = app 启动计数,新装机取小值(真机实测 1/3/4),别用 1~9 大随机
    if 'a4' in box:   box['a4'] = str(random.randint(1, 4))
    # a127/a133:收敛到真机观测区间(真机 a127≈55~585,a133≈329~1219),别用 100~3000 的大随机
    if 'a127' in box: box['a127'] = random.randint(50, 600)
    if 'a133' in box: box['a133'] = random.randint(300, 1300)
    # a167==a168:两台真机实测均为 0(非 50万~200万随机),保持真机态
    if 'a167' in box: box['a167'] = 0
    if 'a168' in box: box['a168'] = 0
    # a121 = Settings.Secure "adb_enabled"(jadx 实证):正常手机 adb 关 = 0(别漏带脏模板的 1)
    if 'a121' in box: box['a121'] = 0
    # ── ④ 清理:删服务端注册态字段 + 只留白名单(保证像"全新真机首次注册") ──
    # 全新设备没注册过 → 没有 a2/a97/a108~a110;模板若是云机 dump 的(含这些)会把别的设备的现签
    # token 背进来 → 克隆/关联 tell。无条件删掉(注册期只校验 a1,删它们仍 1100,已实验证明)。
    for k in FRESH_DROP:
        box.pop(k, None)
    for k in FRESH_DROP_IF_EMPTY:
        if k in box and box[k] in (None, '', [], {}):
            box.pop(k, None)
    # 只保留 shortbox 白名单字段(脏模板带入的未知键 → 丢弃,防 1902)
    box = {k: v for k, v in box.items() if k in SHORTBOX_WHITELIST}
    return box, m


def gen_shortbox_random(package_name='com.mcdonalds.gma.cn'):
    """按截图中可辨认的最终赋值生成实验模板，返回 (box, model_dict)。

    不读取 TEMPLATE，也不执行 SHORTBOX_WHITELIST 过滤。包名使用当前 App；
    a56 固定使用截图内容。
    model_dict 仅包含截图中生成的 model，不补造未展示的机型属性。
    """
    radio_version = 'M_V3_P10,M_V3_P10,' + ''.join(
        random.choice('abcdef' + string.digits) for _ in range(10)
    )
    model = ''.join(random.choice('abcdef' + string.digits) for _ in range(8))
    box = {
        'a1': 'all',
        'a4': '1',
        'a5': 'wap1',
        'a6': 'android',
        'a9': int(time.time() * 1000),
        'a10': '11',
        'a7': '3.8.0',
        'a62': f'/data/user/0/{package_name}/files',
        'a64': {'suc': '1', 'enable': '0', 'service': []},
        'a56': 'OU=xm4399, O=xm4399, L=xiamen',
        'a72': {
            'temp': 339 + random.randint(20, 80),
            'vol': 4 + random.randint(20, 80),
            'level': 100,
            'scale': 100,
            'status': 5,
        },
        'a15': 'false',
        'a18': {
            'ro.boot.hardware': 'mt6833',
            'gsm.sim.state': 'ABSENT,ABSENT',
            'gsm.operator.alpha': '',
            'sys.usb.state': 'adb',
            'ro.debuggable': '0',
        },
        'a19': '02:00:00:00:00:00',
        'a24': os.urandom(8).hex(),
        'a29': radio_version,
        'a11': package_name,
        'a57': 135081974,
        'a60': 'u0_a225',
        'a63': [
            'InputMethodInfo{com.baidu.input_oppo/.ImeService, '
            'settings: com.baidu.input.ImeMainConfigActivity}'
        ],
        'a31': '192.168.31.%d' % random.randint(2, 250),
        'a34': 2203000,
        'a36': '720,1448,320',
        'a32': 8,
    }
    return box, {'model': model}


# ── fullbox 的"全新设备"清理:模板里的 a2/a97/a126 都是服务端注册态 token(同 smid)──
FULL_DROP = ('a2', 'a97', 'a126', 'a108', 'a109', 'a110')
# fullbox 里常见的真实输入法串(取自真机/现有模板);ddyime 是云手机自带,已剔除
_IME_POOL = (
    'InputMethodInfo{com.sohu.inputmethod.sogou/.SogouIME, settings: com.sohu.inputmethod.sogou.SogouIMESettingsLauncher}',
    'InputMethodInfo{com.baidu.input/.ImeService, settings: com.baidu.input.ImeMainConfigActivity}',
)
# (MCCMNC, 运营商名) 必须成对出现:a45 与 a18["gsm.operator.alpha"] 同源
_SIM_OPS = (
    ('46000', 'China Mobile'),
    ('46001', 'China Unicom'),
    ('46003', 'China Telecom'),
)


def _rand_mac():
    """随机单播 MAC(BSSID 不能是组播/全 0)。"""
    b = [random.randint(0, 255) for _ in range(6)]
    b[0] &= 0xfe                      # 清组播位,保持单播
    return ':'.join('%02x' % x for x in b)


def gen_fullbox():
    """模板 + 随机化 fullbox 里「语义明确」的字段 → 一台"全新真机"的 fullbox。返回 (box, model_dict)。

    只随机/规整 jadx 7.0.41.0 里能确认含义的字段;含义不明的内部计数器(a113/a117/a130/
    a139/a141/a142/a157/a160/a161/a164/a165/a173/a174/a175 等)原样继承模板。
    a46 从 MODELS 随机取一套真实机型(同 gen_shortbox),同步 a10(指纹里的 Android 版本)与
    a18.ro.boot.hardware(机型 hardware);其余与机型强耦合的字段(a29/a36/a92/a32/a34/a48/
    a162/a154)仍继承模板(STK-AL00 华为),属已知残留不一致。
    """
    m = random.choice(MODELS)
    box = json.loads(json.dumps(FULL_TEMPLATE))          # 深拷贝模板
    # a46 从 MODELS 随机取一套真实机型(同 gen_shortbox),并同步 a10 与 a18.ro.boot.hardware;
    # 其余强耦合字段(a29/a36/a92/a32/a34/a48/a162/a154)仍继承模板(STK-AL00 华为),属已知残留不一致
    box['a38'] = mcd_api.CLIENT_PROFILE.version
    # 机型四件套:每台随机取一套真实机型(同 gen_shortbox);a46 与 a10 必须自洽
    box['a46'] = {"model": m["model"], "serial": "", "brand": m["brand"],
                  "manufacturer": m["manufacturer"], "fingerprint": m["fp"]}
    try:
        box['a10'] = m["fp"].split(':', 1)[1].split('/', 1)[0]   # 取指纹里的 Android 版本,如 "11"
    except Exception:
        pass

    # ── ① 每台必须唯一的身份字段 ──
    box['a24'] = os.urandom(8).hex()                     # android_id (Settings.Secure)
    if 'a103' in box:
        box['a103'] = str(uuid.uuid4())                  # OAID(厂商广告 ID),UUID 形态
    if 'a163' in box:
        box['a163'] = uuid.uuid4().hex                   # l1l11I11ll 的 puuid(本地随机 UUID 去横线)
    if 'a84' in box:
        # Widevine deviceUniqueId:MediaDrm 取 32 字节 → Base64(NO_WRAP) + "___"
        box['a84'] = base64.b64encode(os.urandom(32)).decode('ascii') + '___'
    if 'a60' in box:
        box['a60'] = 'u0_a' + str(random.randint(100, 250))

    # ── ② 时间 / 运行时长(必须互相对得上)──
    # a9=采集时刻; a171=elapsedRealtime(含休眠); a170=uptimeMillis(不含休眠);
    # a40=开机墙钟时间 = now - elapsedRealtime(jadx:l1l11I11l1l.l111l11111I1l 取 11 次中位数)
    now = int(time.time() * 1000)
    uptime = random.randint(3600 * 1000, 10 * 86400 * 1000)
    elapsed = uptime + random.randint(0, 5 * 60 * 1000)
    box['a9'] = now
    box['a170'] = uptime
    box['a171'] = elapsed
    box['a40'] = now - elapsed
    base = 1577836800000 + random.randint(0, 60 * 86400) * 1000
    box['a125'] = {'fit': base, 'lut': base + random.randint(0, 30 * 86400) * 1000}  # 安装/更新时间
    if 'a80' in box:                                     # "时间戳-pid"(模板 1792652110975-39212)
        box['a80'] = '%d-%d' % (now - random.randint(0, 3000), random.randint(1000, 40000))

    # ── ③ 正常手机特征(把云机模板的脏值改成真机值)──
    op_mcc, op_name = random.choice(_SIM_OPS)
    box['a18'] = {
        'ro.boot.hardware': m.get('hardware', ''),       # 与所选机型一致(qcom/mt6889),别留模板的 kirin710
        'gsm.sim.state': random.choice(['LOADED', 'READY']),
        'gsm.operator.alpha': op_name,
        'sys.usb.state': 'mtp',                          # 去掉 adb 痕迹
        'ro.debuggable': '0',
    }
    box['a45'] = op_mcc
    box['a44'] = 'WIFI'
    box['a19'] = _rand_mac()                             # WiFi BSSID
    box['a30'] = '"HUAWEI_%s"' % ''.join(random.choice(string.ascii_uppercase + string.digits) for _ in range(4))
    box['a31'] = '192.168.%d.%d' % (random.choice([0, 1, 2, 3, 4, 5, 10, 16, 31, 50, 100, 123, 168]),
                                    random.randint(2, 250))
    box['a4'] = str(random.randint(1, 4))                # app 启动计数
    box['a121'] = 0                                      # adb_enabled = 0
    box['a127'] = random.randint(50, 600)                # boot_count
    box['a133'] = random.randint(300, 1300)              # 本次采集耗时(ms)
    box['a167'] = 0
    box['a168'] = 0
    box['a37'] = random.randint(30, 220)                 # screen_brightness (0~255)

    # 电池(a72,jadx:l11l1111Il1l 读 BATTERY_CHANGED):temp 0.1℃,vol mV,level/scale
    level = random.randint(25, 98)
    box['a72'] = {
        'temp': random.randint(280, 340),
        'vol': random.randint(3800, 4250),
        'level': level,
        'scale': 100,
        'status': random.choice([3, 4]),                 # 3=放电 4=未充电
    }

    # 外置存储 StatFs(jadx:l111l111lIlll.l111l1111llIl):a69=available,a70=free,a71=total
    if all(k in box for k in ('a69', 'a70', 'a71')):
        total = int(box['a71'])
        free = int(total * random.uniform(0.35, 0.65))
        box['a70'] = free
        box['a69'] = int(free * random.uniform(0.85, 0.99))

    # 流量统计(a120,jadx:l11l11ll1ll.l111l1111l1Il):mr<=tr, mt<=tt
    if 'a120' in box:
        tr = random.randint(50 * 1024**2, 1536 * 1024**2)
        tt = random.randint(10 * 1024**2, 512 * 1024**2)
        box['a120'] = {
            'tt': tt,
            'mr': random.randint(0, min(tr, 200 * 1024**2)),
            'tr': tr,
            'mt': random.randint(0, min(tt, 100 * 1024**2)),
        }

    # a144 = 各字段采集耗时表 "字段号:毫秒;"(jadx:l1l1l11Ill,只记录 20~60000ms),按原 key 集重随机
    if 'a144' in box and isinstance(box['a144'], str):
        parts = []
        for item in box['a144'].split(';'):
            if ':' in item:
                no = item.split(':', 1)[0]
                parts.append('%s:%d' % (no, random.randint(20, 400)))
        box['a144'] = ';'.join(parts) + (';' if parts else '')

    # 输入法列表(a63,jadx:l11l1111I1ll):随机 1~2 个真实输入法;去掉云机 ddyime
    if 'a63' in box:
        box['a63'] = [random.choice(_IME_POOL)] if random.random() < 0.7 else list(_IME_POOL)

    # 无障碍服务(a64):正常手机未开无障碍(模板里的 com.android.tv/.ToolAccessibilityService 是云机脏值)
    if 'a64' in box:
        box['a64'] = {'suc': '1', 'enable': '0', 'service': []}

    # 反篡改 / 反环境:保持"干净真机"值(jadx:l1111l111111Il / l111l11111lIl)
    box['a15'] = 'false'                                 # root/篡改布尔标
    box['a74'] = 0                                       # Debug.isDebuggerConnected()
    box['a75'] = 0                                       # Xposed 相关 native hook 扫描
    if 'a76' in box:
        box['a76'] = ''                                  # http.proxyHost:port(无代理)
    if 'a77' in box:
        box['a77'] = {}                                  # XposedBridge hookedMethodCallbacks
    if 'a78' in box:
        box['a78'] = []                                  # XposedHelpers field/method/constructorCache
    box['a117'] = False                                  # XposedHelpers 类是否存在

    # 外接输入设备(a172):真机无外接设备时该字段不出现;云机模板的 "Game China Virtual Input Device" 是硬 tell
    box.pop('a172', None)

    # ── ④ 清理:删服务端注册态字段 + 空壳字段 ──
    for k in FULL_DROP:
        box.pop(k, None)
    for k in FRESH_DROP_IF_EMPTY:
        if k in box and box[k] in (None, '', [], {}):
            box.pop(k, None)
    return box, m


def new_short_proxy(tries=3):
    """提一个神龙短效代理(随机支持城市,每次新)。返回 (proxies_dict, 'city/ip:port') 或 (None, None)。"""
    for _ in range(tries):
        city = '上海'
        ips = utils.extract_short_proxy_by_city(city, count=1)
        if ips:
            p = ips[0]
            return {'http': f'http://{p}', 'https': f'http://{p}'}, f"{city}/{p}"
    return None, None


def register_local(use_proxy=True, proxies=None, pinfo=None, proxy_retries=5, timeout=20):
    """
    本地造一台设备并注册数美,拿 d="B"+smid。

    Args:
        use_proxy: True=走神龙短效代理(不同出口IP,防关联)。
        proxies/pinfo: 外部传入【固定代理】(注册与后续发码共用同一出口IP);传了就不自动换。
        proxy_retries: 未传固定代理时,代理不可用最多换几次。
        timeout: 单次注册请求超时(秒)。

    Returns:
        {d, smid, model, android_id, token, shortbox, proxy} 或 None(被拒/代理不可用)。
    """
    box, m = gen_shortbox()
    # box, m = gen_shortbox_random()
    body = _box_json(make_box(
        json.dumps(box, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode('utf-8')))
    print(box)
    print(body)
    fixed = proxies is not None                          # 外部固定代理模式(与发码同IP)
    attempts = 1 if (fixed or not use_proxy) else proxy_retries
    for _ in range(attempts):
        if fixed:
            pr, pf = proxies, pinfo
        elif use_proxy:
            pr, pf = new_short_proxy()
            if not pr:
                continue
        else:
            pr, pf = None, None
        try:
            r = requests.post(REGISTER_URL, data=body.encode('utf-8'),
                              headers=REGISTER_HEADERS, proxies=pr, timeout=timeout)
        except Exception as e:
            print(f"[local] 代理不可用({pf}): {str(e)[:60]}", flush=True)
            if fixed:
                return None                              # 固定代理失败不换(要与发码同IP)
            continue
        try:
            j = r.json()
        except Exception:
            print(f"[local] 响应非JSON code={r.status_code}: {r.text[:80]}", flush=True)
            return None
        print(j)
        code = j.get('code')
        did = (j.get('detail') or {}).get('deviceId')
        if code == 1100 and did:
            return {'d': 'B' + did, 'smid': did, 'model': m['model'],
                    'android_id': box['a24'], 'token': mcd_api.generate_token(),
                    'shortbox': box, 'proxy': pf}
        # code 非 1100(如 1902 字段问题) = 业务拒绝,非代理问题,不重试
        print(f"[local] 注册被拒 code={code} msg={j.get('msg')} proxy={pf}", flush=True)
        return None

    print("[local] 短效代理多次不可用,放弃本次", flush=True)
    return None


if __name__ == '__main__':
    import sys
    up = '--no-proxy' not in sys.argv
    res = register_local(use_proxy=up)
    if res:
        print(f"✓ 本地造设备 model={res['model']} android_id={res['android_id']} "
              f"proxy={res['proxy']}\n  d={res['d']}")
    else:
        print("✗ 失败")
