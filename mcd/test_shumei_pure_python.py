#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""纯 Python 复刻数美滑块 (ca/v2/fverify, protocol=211)：探针版。
只在 mcd/ 下验证，不写生产。
流程: conf -> register(拿 bg/fg/rid) -> ddddocr 缺口 -> 自造鼠标轨迹 tc + 各 DES 参数 -> fverify
"""
import base64, json, random, re, string, sys, time
from urllib.parse import quote
import requests
from Crypto.Cipher import DES
from PIL import Image
import io

ORG = 'qvdTr7A9k1DIU04ha4eP'
SDKVER = '1.1.3'
RVERSION = '1.0.4'
APPID = 'default'
CHANNEL = 'DEFAULT'
LANG = 'zh-cn'

H = {
    'User-Agent': 'Mozilla/5.0 (Linux; Android 10; Pixel Build/QP1A.190711.020; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/74.0.3729.186 Mobile Safari/537.36mcd-android',
    'Accept': '*/*',
    'Accept-Language': 'zh-CN,zh;q=0.9,en-US;q=0.8,en;q=0.7',
    'Accept-Encoding': 'gzip, deflate',
    'Origin': 'https://cdn.mcd.cn',
    'Referer': 'https://cdn.mcd.cn/cms/pages/memberdayAPP.html?envH=r2',
    'X-Requested-With': 'com.mcdonalds.gma.cn',
    'Connection': 'keep-alive',
}
BASE = 'https://captcha1.fengkongcloud.cn'
IMG_BASE = 'https://castatic.fengkongcloud.com'

def des_b64(plain, key):
    if not isinstance(plain, str):
        plain = json.dumps(plain, separators=(',', ':'))
    p = plain.encode()
    if len(p) % 8:
        p += b'\x00' * (8 - len(p) % 8)
    return base64.b64encode(DES.new(key.encode(), DES.MODE_ECB).encrypt(p)).decode()

def mk_uuid():
    ts = time.strftime('%Y%m%d%H%M%S')
    chars = string.ascii_letters + string.digits
    return ts + ''.join(random.choice(chars) for _ in range(16))

def parse_jsonp(text):
    m = re.search(r'^[^(]*\((.*)\)\s*;?\s*$', text, re.S)
    return json.loads(m.group(1) if m else text)

def make_tracks(total_ms, end_x):
    """按抓包形态生成 ~100ms 采样的 [x,y,t] 轨迹：起步慢、中段快、末段收稳。"""
    tracks = []
    n = max(10, total_ms // 100)
    # 速度曲线：一段加速后减速到终点的 S 型，带轻微抖动
    pts = []
    for i in range(n + 1):
        p = i / n
        # smoothstep + 中段轻微过冲
        s = p * p * (3 - 2 * p)
        jitter = 0 if i in (0, n) else random.uniform(-0.012, 0.012)
        pts.append(max(0.0, min(1.0, s + jitter)))
    pts[-1] = 1.0
    for i in range(n + 1):
        x = end_x * pts[i] if i else 0.0
        y = 0.0 if i == 0 else random.uniform(-9, 4)
        tracks.append([round(x, 2), round(y, 2), i * 100 + (0 if i == 0 else random.randint(-3, 3))])
    return tracks

def main():
    s = requests.Session()
    s.headers.update(H)
    cu = mk_uuid()
    print('captchaUuid', cu)
    # 1) conf
    r = s.get(BASE + '/ca/v1/conf', params={
        'sdkver': SDKVER, 'captchaUuid': cu, 'callback': f'sm_{int(time.time()*1000)}',
        'organization': ORG, 'channel': CHANNEL, 'rversion': RVERSION, 'appId': APPID,
        'model': 'slide', 'lang': LANG}, timeout=15)
    print('conf', r.status_code, r.text[:200])
    # 2) register
    r = s.get(BASE + '/ca/v1/register', params={
        'lang': LANG, 'model': 'slide', 'channel': CHANNEL, 'callback': f'sm_{int(time.time()*1000)}',
        'rversion': RVERSION, 'appId': APPID, 'organization': ORG, 'sdkver': SDKVER,
        'data': '{}', 'captchaUuid': cu}, timeout=15)
    print('register', r.status_code, r.text[:400])
    reg = parse_jsonp(r.text)
    d = reg.get('detail') or {}
    bg_path, fg_path = d.get('bg'), d.get('fg')
    rid = d.get('rid')
    print('rid', rid, 'k', d.get('k'), 'l', d.get('l'), 'bg_width', d.get('bg_width'), 'bg_height', d.get('bg_height'))
    if not (bg_path and fg_path and rid):
        return
    bg = s.get(IMG_BASE + bg_path, timeout=15).content
    fg = s.get(IMG_BASE + fg_path, timeout=15).content
    open('/tmp/sm_bg.jpg', 'wb').write(bg); open('/tmp/sm_fg.png', 'wb').write(fg)
    print('imgs', len(bg), len(fg))
    # 3) ddddocr 缺口
    from ddddocr import DdddOcr
    ocr = DdddOcr(det=False, ocr=False, show_ad=False)
    res = ocr.slide_match(fg, bg)
    print('ocr', res)
    tgt = res.get('target') or []
    gap_x = tgt[0] if tgt else res.get('target_x', 0)
    native_w = Image.open(io.BytesIO(bg)).size[0]
    native_h = Image.open(io.BytesIO(bg)).size[1]
    ratio = gap_x / native_w
    true_w = 255.0
    true_h = round(true_w * native_h / native_w, 1)
    print(f'gap_x={gap_x} native={native_w}x{native_h} ratio={ratio:.4f} true={true_w}x{true_h}')
    # 4) 轨迹
    dur = random.randint(1300, 2300)
    end_x = ratio * true_w
    tracks = make_tracks(dur, end_x)
    # 5) fverify 参数
    t0 = time.time()
    params = {
        'organization': ORG,
        'gc': des_b64(APPID, 'adc25169'),
        'an': des_b64(CHANNEL, '0473d456'),
        'tw': des_b64(LANG, 'e33303fd'),
        'tp': des_b64('11', 'b1171baf'),
        'rid': rid,
        'rversion': RVERSION,
        'sdkver': SDKVER,
        'protocol': '211',
        'ostype': 'web',
        'captchaUuid': cu,
        'callback': f'sm_{int(time.time()*1000)}',
        # getMouseAction (slide)
        'bu': des_b64(repr(end_x / true_w), '04dcc44a'),
        'tc': des_b64(json.dumps(tracks, separators=(',', ':')), '3e6f14f8'),
        'hb': des_b64(str(dur), 'e3591ad3'),
        'pj': des_b64(str(int(true_w)), '08d172c8'),
        'fd': des_b64(str(true_h), 'fffdffdf'),
        'act.os': 'web_mobile',
        'gf': des_b64('0', 'dcc5a733'),
        'hs': des_b64('0', '61eff6d5'),
        'cj': des_b64('-1', '1c567aef'),
    }
    print('params prepared in', round(time.time()-t0, 2), 's; tc len', len(params['tc']))
    r = s.get(BASE + '/ca/v2/fverify', params=params, timeout=15)
    print('fverify', r.status_code, r.text[:400])

if __name__ == '__main__':
    main()
