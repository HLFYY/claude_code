#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
验证码(数美滑块)登录 worker —— 常驻消费 Redis 队列，自动过滑块并触发发码。
默认 get_pass_rid 走纯 Python HTTP 协议（requests + ddddocr），不启动浏览器；
旧版 DrissionPage 实现保留为 get_pass_rid_chrome（备用/兜底）。

流程(方案①，worker 全包)：
  BLPOP mcd:captcha:login_queue 取 {phone, city, force_new_device}
   → LoginManager 取/建 token(存 Redis，供 verify 复用)
   → 直连/代理 发 sms/send
       · 200          → 无滑块，直接标 code_sent
       · 420          → get_pass_rid 过滑块拿 PASS rid → 拼 x-mcd-sec-verify 重发 → 200 标 code_sent
       · 其它(如707053) → 标 failed
   → 写 mcd:captcha:status:{phone}
  不做登录(登录仍由人工填 code 走 mcd_server /api/login/verify)。

依赖 ddddocr + pycryptodome（get_pass_rid_chrome 另需 DrissionPage），用 venv 跑：
  /Users/houjie/venv/python3-forcrawl/bin/python captcha_login_worker.py [--show|--headless]
  浏览器相关参数仅对 get_pass_rid_chrome 生效：本机开发有头、线上服务器无头；--show/--headless 强制覆盖
"""
import io
import os
import re
import sys
import json
import math
import time
import shutil
import base64
import random
import string
import tempfile
import traceback
from urllib.parse import urlparse

import redis
import requests
from PIL import Image
from Crypto.Cipher import DES
from DrissionPage import ChromiumPage, ChromiumOptions
from DrissionPage._units.actions import Actions
from ddddocr import DdddOcr

from config import REDIS_SET_URL, USE_PROXY, IS_LOCAL, CAPTCHA_LOGIN_CONFIG, PROXY_BROWSER_AUTH, make_redis, DATA_DIR
from mcd_api import aes_encrypt, build_headers, AES_KEY, API2_BASE, CLIENT_PROFILE, generate_token, activate_token, ectrade_order_create
from login_manager import LoginManager
from utils import log_info as _raw_log_info, ensure_egress_whitelisted

# ---------------- 日志落盘（2026-11-24 用户要求） ----------------
# win 上用 run_worker.bat 启动没有重定向，日志只在 cmd 窗口，
# 缓冲一滚就没了 —— 排查「代理连不上」时连有没有重试都查不到。
# 这里在打印的同时再写一份文件，20MB 轮转一次，避免长期跑把盘占满。
LOG_FILE = os.getenv('MCD_CAPTCHA_LOG') or (r'C:\captcha_worker.log' if os.name == 'nt' else '')


def log_info(content):
    """统一日志：先打印（保持原行为），再追加到文件（失败不影响主流程）"""
    _raw_log_info(content)
    if not LOG_FILE:
        return
    try:
        if os.path.exists(LOG_FILE) and os.path.getsize(LOG_FILE) > 20 * 1024 * 1024:
            os.replace(LOG_FILE, LOG_FILE + '.1')
        with open(LOG_FILE, 'a', encoding='utf-8') as f:
            f.write('%s, %s\n' % (time.strftime('%Y-%m-%d %H:%M:%S'), content))
    except Exception:
        pass

SM_URL = 'https://castatic.fengkongcloud.com/pr/v1.0.4/index.html'
SM_ORG = 'qvdTr7A9k1DIU04ha4eP'
SEND_PATH = '/bff/passport/verifyCode/sms/send'
SEND_URL = f'{API2_BASE}{SEND_PATH}'
IMG_HEADERS = {'Referer': 'https://castatic.fengkongcloud.com/',
               'User-Agent': 'Mozilla/5.0 (Linux; Android 10; Pixel) AppleWebKit/537.36'}
DELIVER_JS = f'''
window.deliverNativeParams(JSON.stringify({{organization:'{SM_ORG}',appId:'default',channel:'DEFAULT',data:{{os:'android',sdkver:'1.5.1'}},https:true}}));
return (typeof window.deliverNativeParams);
'''

_redis = make_redis()  # 带超时/重试/keepalive，Redis 慢也不卡 60s
_ocr = DdddOcr(det=False, ocr=False, show_ad=False)
_last_beat = 0.0  # beat 节流用


# ---------- Redis 状态/冻结 ----------
def set_status(phone, status, msg='', rid=''):
    key = CAPTCHA_LOGIN_CONFIG['status_key'].format(phone=phone)
    _redis.setex(key, CAPTCHA_LOGIN_CONFIG['status_ttl'],
                 json.dumps({'status': status, 'msg': msg, 'rid': rid, 'ts': int(time.time())}, ensure_ascii=False))
    log_info(f"[worker] {phone} status={status} {msg}")


def unfreeze(phone):
    _redis.delete(CAPTCHA_LOGIN_CONFIG['freezing_key'].format(phone=phone))


# ---------- 心跳（防"冻了但 worker 没在跑"）----------
def touch_worker_alive():
    _redis.setex(CAPTCHA_LOGIN_CONFIG['worker_alive_key'],
                 CAPTCHA_LOGIN_CONFIG['worker_alive_ttl'], str(int(time.time())))


def touch_processing(phone):
    _redis.setex(CAPTCHA_LOGIN_CONFIG['processing_key'].format(phone=phone),
                 CAPTCHA_LOGIN_CONFIG['processing_ttl'], str(int(time.time())))


def clear_processing(phone):
    _redis.delete(CAPTCHA_LOGIN_CONFIG['processing_key'].format(phone=phone))


def beat(phone):
    """处理某账号时上报心跳：同时刷新全局 worker_alive 和该账号 processing。
    节流：两次写最小间隔 beat_min_interval 秒，减少对慢 Redis 的压力。"""
    global _last_beat
    now = time.time()
    if now - _last_beat < CAPTCHA_LOGIN_CONFIG['beat_min_interval']:
        return
    _last_beat = now
    touch_worker_alive()
    touch_processing(phone)


def cleanup_zombie_freezes():
    """启动时清理上次 worker 崩溃残留的僵尸冻结：有 freezing、但没有 processing 且状态非 code_sent。"""
    try:
        pattern = CAPTCHA_LOGIN_CONFIG['freezing_key'].format(phone='*')
        proc_tpl = CAPTCHA_LOGIN_CONFIG['processing_key']
        status_tpl = CAPTCHA_LOGIN_CONFIG['status_key']
        cleared = 0
        for key in _redis.scan_iter(match=pattern, count=100):
            phone = key.split(':')[-1]
            if _redis.exists(proc_tpl.format(phone=phone)):
                continue  # 正在处理，保留
            raw = _redis.get(status_tpl.format(phone=phone))
            status = json.loads(raw).get('status') if raw else None
            if status == 'code_sent':
                continue  # 已发码待 verify，保留冻结
            _redis.delete(key)
            cleared += 1
        log_info(f"[worker] 启动清理僵尸冻结: {cleared} 个")
    except Exception as e:
        log_info(f"[worker] 清理僵尸冻结失败: {e}")


# ---------- 数美滑块(DrissionPage) ----------
def get_tracks(distance):
    """【轨迹A｜ease-out】人类化滑动轨迹：ease-out 加速 → 轻微过冲 → 回拉修正，并带手腕弧线 Y 抖动与变速。
    返回 [(dx, dy, dt), ...]：dx/dy=该步相对位移(px)，dt=该步后停顿(s)。"""
    if distance <= 0:
        return []
    tracks = []
    overshoot = random.uniform(8, 22)                    # 先冲过目标一点(人类强特征)
    peak = distance + overshoot
    steps = max(25, int(distance / random.uniform(6.0, 9.0)))
    cur = 0.0
    for i in range(steps):
        p = (i + 1) / steps
        pos = peak * (1 - (1 - p) ** 3)                  # ease-out cubic：先快后慢
        dx = pos - cur
        cur = pos
        dy = math.sin(p * math.pi) * random.uniform(0.5, 1.6)   # 手腕弧线(中间起伏最大)
        tracks.append((dx, dy, random.uniform(0.006, 0.018)))
    # 回拉：peak → distance，2~5 小步(模拟过冲后往回修正)
    back = peak - distance
    bn = random.randint(2, 5)
    for i in range(bn):
        tracks.append((-back / bn + random.uniform(-0.6, 0.6),
                       random.uniform(-0.6, 0.6), random.uniform(0.02, 0.06)))
    return tracks


def get_tracks_bezier(distance):
    """【轨迹B｜三次贝塞尔】移植自 TwitterSpider/automate/base_login.py 的 get_tracks2()。
    原实现的致命点在控制点是**绝对坐标** 200~300px：本项目拖动距离常在 60~250px，控制点会远超终点，
    曲线冲过目标 100+px 再回拉（实测 d=60 时冲到头 187px），必然过不了。这里改成按 peak 比例取控制点。
    另外原实现 y 控制点 100~200 会拉出上百像素垂直位移（它自己也不用 y），这里改为 ±2px 的手腕抖动。
    返回 [(dx, dy, dt), ...]，与 get_tracks() 同格式同语义，可直接互换。"""
    if distance <= 0:
        return []
    # 过冲量与距离挂钩：距离很小(如 1px)时不能冲 10px
    overshoot = min(random.uniform(4.0, 12.0), distance * random.uniform(0.04, 0.12))
    peak = distance + overshoot
    steps = int(min(80, max(28, distance / random.uniform(3.5, 5.5))))
    # 三次贝塞尔：P0=(0,0)、P3=(peak,0)；两个控制点按 peak 的比例摆放（全部 < peak → x 严格单调）
    p1x = peak * random.uniform(0.28, 0.46)
    p2x = peak * random.uniform(0.72, 0.90)
    p1y = random.uniform(-2.0, 2.0)
    p2y = random.uniform(-2.0, 2.0)
    tracks = []
    prev_x = prev_y = 0.0
    prev_t = 0.0
    for i in range(1, steps + 1):
        # 等距采样会让中段速度恒等于 6px/步(太"机器")，这里给参数 t 加抖动 → 每步速度自然起伏；
        # 末步强制 t=1，累计仍严格落在 peak 上
        jit = 0.0 if i == steps else random.uniform(-0.25, 0.25)
        t = (i + jit) / steps
        if t <= prev_t:                              # 保险：抖动不得让 t 回退(否则出现负位移)
            t = prev_t + 1e-4
        prev_t = t
        mt = 1.0 - t
        b1 = 3.0 * mt * mt * t
        b2 = 3.0 * mt * t * t
        b3 = t ** 3
        x = b1 * p1x + b2 * p2x + b3 * peak
        y = b1 * p1y + b2 * p2y          # 曲线自身在末端回到 0，净垂直位移为 0
        tracks.append((x - prev_x, y - prev_y, random.uniform(0.010, 0.022)))   # 比 ease 版稍慢，拉到人类手感
        prev_x, prev_y = x, y
    # 回拉：peak → distance（末步吃掉浮点残差，保证合计严格等于 distance）
    acc = sum(t[0] for t in tracks)
    back = peak - distance
    bn = random.randint(2, 4)
    for i in range(bn):
        step = (-back / bn) if i < bn - 1 else (distance - acc)
        acc += step
        tracks.append((step, random.uniform(-0.5, 0.5), random.uniform(0.02, 0.05)))
    return tracks


# 轨迹策略：ease(轨迹A) / bezier(轨迹B) / rotate(默认，两次一换)
# 环境变量 MCD_TRACK_MODE=ease|bezier|rotate 可强制单一策略（排查用）
_TRACK_MODE = (os.environ.get('MCD_TRACK_MODE') or 'rotate').strip().lower()
_track_count = 0
_last_track_mode = ''   # 最近一次实际使用的轨迹(ease/bezier)，供结果行/失败截图标注，失败时一眼看出是哪条轨迹


def _next_track_mode():
    """轮换：第 1 次 ease、第 2 次 bezier、第 3 次 ease ……（worker 单线程，无需加锁）"""
    global _track_count
    if _TRACK_MODE in ('ease', 'bezier'):
        return _TRACK_MODE
    _track_count += 1
    return 'bezier' if _track_count % 2 == 0 else 'ease'


def get_tracks_auto(distance):
    """按策略选轨迹A/轨迹B，返回同格式 [(dx,dy,dt),...]。"""
    global _last_track_mode
    mode = _next_track_mode()
    _last_track_mode = mode
    tracks = get_tracks_bezier(distance) if mode == 'bezier' else get_tracks(distance)
    total = sum(t[0] for t in tracks)
    log_info(f"[worker][dbg] 轨迹={mode} 步数={len(tracks)} 合计={total:.1f}px 目标={distance:.1f}px")
    return tracks


# 失败现场取证目录（服务器上滑块抓不到 fverify 时用）
DEBUG_DIR = os.path.join(DATA_DIR, 'captcha_debug')


def _dbg_dump(page, tag):
    """失败现场取证：截图 + 存 HTML + 打印 url/title。返回截图路径。"""
    shot = None
    try:
        os.makedirs(DEBUG_DIR, exist_ok=True)
        name = f'{tag}_{time.strftime("%H%M%S")}.png'
        page.get_screenshot(path=DEBUG_DIR, name=name)
        shot = os.path.join(DEBUG_DIR, name)
    except Exception as e:
        log_info(f"[worker][dbg] 截图失败: {e}")
    try:
        html_path = os.path.join(DEBUG_DIR, f'{tag}_{time.strftime("%H%M%S")}.html')
        with open(html_path, 'w', encoding='utf-8') as f:
            f.write(page.html or '')
    except Exception as e:
        log_info(f"[worker][dbg] 存HTML失败: {e}")
    try:
        log_info(f"[worker][dbg] url={page.url} title={page.title!r} 截图={shot}")
    except Exception:
        pass
    return shot


def _fetch_img(ele):
    """取滑块图:优先经浏览器(走代理、支持 data-uri、不依赖 Pi 直连),失败再 requests 兜底。"""
    try:
        b = ele.src(timeout=8, base64_to_bytes=True)   # DrissionPage 经浏览器会话取图
        if b:
            return b
    except Exception as e:
        log_info(f"[worker][dbg] ele.src 取图失败: {str(e)[:60]}")
    try:
        src = ele.attr('src')
        if src and src.startswith('http'):
            return requests.get(src, headers=IMG_HEADERS, timeout=10).content
    except Exception as e:
        log_info(f"[worker][dbg] requests 兜底取图失败: {str(e)[:60]}")
    return None


def _imgs_ready(page):
    """滑块前景/背景图是否真正加载完(complete 且 naturalWidth>0)。
    Windows 上常拖到"图片加载中…"的占位图→OCR 对空白算→缺口错，拖前必须先确认加载完。"""
    try:
        return bool(page.run_js(
            'var b=document.querySelector(".shumei_captcha_loaded_img_bg");'
            'var f=document.querySelector(".shumei_captcha_loaded_img_fg");'
            'if(!(b&&f&&b.complete&&f.complete&&b.naturalWidth>0&&f.naturalWidth>0))return false;'
            'var rb=b.getBoundingClientRect(),rf=f.getBoundingClientRect();'      # 还要真正布局出尺寸(>1)，否则 w=0→zoom错/按钮不动
            'return rb.width>1&&rb.height>1&&rf.width>1;'))
    except Exception:
        return False


def _slide_once(page):
    bg_ele = page.ele('.shumei_captcha_loaded_img_bg', timeout=3)
    fg_ele = page.ele('.shumei_captcha_loaded_img_fg', timeout=3)
    if not bg_ele or not fg_ele:
        log_info(f"[worker][dbg] 滑块图元素缺失 bg={bool(bg_ele)} fg={bool(fg_ele)}")
        return None, None
    # 下载/识别缺口【之前】先等图真正加载完(不是"图片加载中"占位)——否则 OCR 对着空白算，缺口必错。
    # 最多 2 轮、每轮轮询 ~5s：加载好→直接继续；没好→再等 1 轮；仍没好→本轮跳过(交回去点刷新换新图重试)。
    loaded = False
    for _rnd in range(2):
        _t = time.time()
        while time.time() - _t < 5:
            if _imgs_ready(page):
                loaded = True
                break
            time.sleep(0.3)
        if loaded:
            break
        log_info(f"[worker][dbg] 滑块图第{_rnd + 1}轮未加载完(图片加载中…)，继续等…")
    if not loaded:
        log_info("[worker][dbg] 滑块图2轮仍未加载完，本轮跳过刷新重试")
        return None, None
    bg_bytes = _fetch_img(bg_ele)
    fg_bytes = _fetch_img(fg_ele)
    if not bg_bytes or not fg_bytes:
        log_info(f"[worker][dbg] 取滑块图失败 bg={bool(bg_bytes)} fg={bool(fg_bytes)}")
        return None, None
    # 不用 simple_target：不同 ddddocr 版本(1.4.7/1.6.1)的 simple 返回基准点不一致(左边缘 vs 中心)，
    # 统一取完整框 [x1,y1,x2,y2] 的 x1=缺口左边缘，跨版本一致(1.6.1 python3.12 装不了 1.4.7，故用此法对齐)。
    res = _ocr.slide_match(fg_bytes, bg_bytes)
    _tgt = res.get('target') or []
    if len(_tgt) >= 4:
        gap_x = _tgt[0]                       # x1 = 缺口左边缘
    elif len(_tgt) >= 1:
        gap_x = _tgt[0]                       # 兜底(2元素时仍取首值)
    else:
        gap_x = res.get('target_x', 0)
    log_info(f"[worker][dbg] OCR raw target={res.get('target')} -> 缺口左边缘gap_x={gap_x}")
    # 下载图(OCR 坐标系)的原生尺寸
    _bgi = Image.open(io.BytesIO(bg_bytes)); _fgi = Image.open(io.BytesIO(fg_bytes))
    native_w, native_h = _bgi.size
    dl_fg_w, dl_fg_h = _fgi.size
    # 一次性量取全部几何(CSS 像素)：每个元素都给 {x,y,w,h}，含 bg图/拼图块/滑块按钮/滑条(父)/外层(祖父)。
    geo = {}
    try:
        geo = json.loads(page.run_js(
            'var q=function(s){return document.querySelector(s);};'
            'var R=function(e){if(!e)return null;var r=e.getBoundingClientRect();'
            'return {x:+r.left.toFixed(1),y:+r.top.toFixed(1),w:+r.width.toFixed(1),h:+r.height.toFixed(1)};};'
            'var N=function(e){return e?{nw:e.naturalWidth||0,nh:e.naturalHeight||0}:null;};'
            'var bg=q(".shumei_captcha_loaded_img_bg"),fg=q(".shumei_captcha_loaded_img_fg"),'
            'btn=q(".shumei_captcha_slide_btn");'
            'var bar=btn?btn.parentElement:null,bar2=bar?bar.parentElement:null;'
            'return JSON.stringify({dpr:window.devicePixelRatio,win_w:window.innerWidth,'
            'bg_cnt:document.querySelectorAll(".shumei_captcha_loaded_img_bg").length,'
            'fg_cnt:document.querySelectorAll(".shumei_captcha_loaded_img_fg").length,'
            'bg:R(bg),bg_nat:N(bg),fg:R(fg),fg_nat:N(fg),btn:R(btn),bar:R(bar),bar2:R(bar2)});'))
    except Exception as e:
        log_info(f"[worker][dbg] 量几何失败: {e}")
    _bg = geo.get('bg') or {}
    _fg = geo.get('fg') or {}
    _btn = geo.get('btn') or {}
    _bar = geo.get('bar') or {}
    bg_w = _bg.get('w', 0) or 0
    fg_w = _fg.get('w', 0) or 0
    btn_w = _btn.get('w', 0) or 0
    bar_w = _bar.get('w', 0) or 0
    # 派生量：拼图块相对 bg 的左偏移、按钮相对滑条的左偏移、轨道实际行程
    fg_left = round((_fg.get('x', 0) - _bg.get('x', 0)), 1) if (_fg and _bg) else 0
    btn_left = round((_btn.get('x', 0) - _bar.get('x', 0)), 1) if (_btn and _bar) else 0
    track = round(bar_w - btn_w, 1) if (bar_w > 1 and btn_w > 0 and bar_w > btn_w) else 0
    # 正确模型(物理)：
    #   zoom       = 背景显示宽/原生宽
    #   piece_move = 缺口在显示图里的 x(相对背景左) = target_x × zoom，也就是拼图块左边缘要移动到的位置
    #   换算       = 按钮行程(track) / 拼图块行程(bg_w - fg_w)，拼图块比按钮少走一个自身宽度
    #   distance   = piece_move × track/(bg_w - fg_w)
    zoom = (bg_w / native_w) if bg_w > 1 else 1.0
    piece_move = gap_x * zoom - fg_left                   # 缺口左边缘×zoom - 拼图块初始偏移
    if track > 1 and bg_w > fg_w > 0:
        distance = piece_move * track / (bg_w - fg_w)
        how = 'piece->btn'
    elif bg_w > 1:
        distance = piece_move                             # 退回按钮与拼图块 1:1
        how = 'direct'
    else:
        distance = gap_x                                   # 最差兜底(用原生像素)
        how = 'native'
    if distance < 0:
        distance = 0
    distance += random.uniform(-2, 2)                     # 轻微抖动(对称，不再系统性少走)
    # 预测落点(用于核对)：拖完拼图块左边缘应到 ≈ 背景左 + piece_move
    gap_abs_x = round(_bg.get('x', 0) + piece_move, 1)
    log_info(
        f"[worker][dbg] 滑块诊断:\n"
        f"  OCR: target={res.get('target')} 缺口左边缘gap_x={gap_x}\n"
        f"  下载图: bg={native_w}x{native_h} fg={dl_fg_w}x{dl_fg_h}\n"
        f"  bg背景图:  {geo.get('bg')} naturalWH={geo.get('bg_nat')} cnt={geo.get('bg_cnt')}\n"
        f"  fg拼图块:  {geo.get('fg')} naturalWH={geo.get('fg_nat')} cnt={geo.get('fg_cnt')} 相对bg左偏移={fg_left}\n"
        f"  滑块按钮:  {geo.get('btn')} 相对滑条左偏移={btn_left}\n"
        f"  滑条(父):  {geo.get('bar')}  外层(祖父):{geo.get('bar2')}\n"
        f"  dpr={geo.get('dpr')} win_w={geo.get('win_w')} 轨道行程={track}\n"
        f"  zoom={zoom:.3f} 拼图块需移动piece_move={piece_move:.1f} 缺口绝对x≈{gap_abs_x}\n"
        f"  => 用={how} 拖动distance={distance:.0f}")
    tracks = get_tracks_auto(distance)

    btn = page.ele('.shumei_captcha_slide_btn')
    btn_x0 = None
    try:
        btn_x0 = btn.rect.location[0]
    except Exception:
        pass
    page.listen.start('ca/v2/fverify')
    ac = Actions(page)
    ac.hold(btn)
    time.sleep(random.uniform(0.12, 0.3))        # 按下后的起手停顿
    for dx, dy, dt in tracks:                     # 轨迹A(ease-out)/轨迹B(贝塞尔) 轮换
        ac.move(dx, dy, duration=0)
        time.sleep(dt)
    time.sleep(random.uniform(0.05, 0.12))        # 停稳一下再(必要时)微调
    # 末段微调：量落点，只有残差偏大(>5px)时缓慢修一次(人也会最后轻推一下)；小残差不动，避免生硬补偿被判机器。
    btn_per_piece = (track / (bg_w - fg_w)) if (track > 1 and bg_w > fg_w > 0) else 1.0
    _curpos = None
    try:
        _curpos = page.run_js(
            'var b=document.querySelector(".shumei_captcha_loaded_img_bg");'
            'var f=document.querySelector(".shumei_captcha_loaded_img_fg");'
            'return (f&&b)?(f.getBoundingClientRect().left-b.getBoundingClientRect().left):null;')
        if _curpos is not None:
            resid = piece_move - _curpos
            if abs(resid) > 5:
                step = resid * btn_per_piece
                # 分 2~3 小步缓慢推过去，带轻微抖动
                parts = random.randint(2, 3)
                for _k in range(parts):
                    ac.move(step / parts, random.uniform(-1, 1), duration=0)
                    time.sleep(random.uniform(0.03, 0.08))
        log_info(f"[worker][dbg] 末段微调: 落点={_curpos} 期望{piece_move:.1f} btn_per_piece={btn_per_piece:.3f}")
    except Exception as _e:
        log_info(f"[worker][dbg] 末段微调异常: {_e}")
    time.sleep(random.uniform(0.12, 0.25))        # 释放前的停顿
    ac.release(btn)
    # 落点核对：拖完拼图块左边缘相对 bg 的位移 vs 期望(piece_move)。误差大=公式/拖拽没到位；误差小还REJECT=行为被判。
    try:
        _land = page.run_js(
            'var b=document.querySelector(".shumei_captcha_loaded_img_bg");'
            'var f=document.querySelector(".shumei_captcha_loaded_img_fg");'
            'return (f&&b)?+(f.getBoundingClientRect().left-b.getBoundingClientRect().left).toFixed(1):-999;')
        log_info(f"[worker][dbg] 拖后拼图块落点(相对bg)={_land} 期望piece_move≈{piece_move:.1f} 误差={(_land - piece_move):.1f}")
    except Exception as _e:
        log_info(f"[worker][dbg] 落点测量失败: {_e}")
    pkt = page.listen.wait(timeout=15)  # 15s（短效代理~180s TTL，要在150s内完成5次重试）
    page.listen.stop()
    if not pkt:
        # 诊断:按钮到底动没动 + 是否被数美判定机器人(webdriver)
        btn_x1 = None
        try:
            btn_x1 = page.ele('.shumei_captcha_slide_btn').rect.location[0]
        except Exception:
            pass
        try:
            wd = page.run_js('return navigator.webdriver')
        except Exception:
            wd = '?'
        moved = (btn_x0 is not None and btn_x1 is not None and abs(btn_x1 - btn_x0) > 5)
        log_info(f"[worker][dbg] 未捕获 fverify: 按钮移动={moved}(x {btn_x0}->{btn_x1}) navigator.webdriver={wd} "
                 f"(移动=True→多半数美判机器人不下发校验,需隐身/真Chrome;移动=False→拖拽未生效)")
        return None, None
    body = pkt.response.body if isinstance(pkt.response.body, str) else str(pkt.response.body)
    risk = re.search(r'riskLevel"\s*:\s*"(\w+)"', body)
    rid = re.search(r'[?&]rid=([0-9a-zA-Z]+)', pkt.url)
    if not risk:
        log_info(f"[worker][dbg] fverify 已捕获但未解出 riskLevel，body 前200: {body[:200]}")
    return (risk.group(1) if risk else None), (rid.group(1) if rid else None)


def make_proxy_auth_extension(host, port, user, pwd):
    """生成临时 Chrome 扩展：用 chrome.proxy 配代理 + onAuthRequired 回填账密。返回扩展目录。"""
    d = tempfile.mkdtemp(prefix='pxauth_')
    manifest = {
        "name": "pxauth", "version": "1.0", "manifest_version": 2,
        "permissions": ["proxy", "webRequest", "webRequestBlocking", "<all_urls>", "tabs"],
        "background": {"scripts": ["background.js"]},
    }
    bg = (
        'var cfg={mode:"fixed_servers",rules:{singleProxy:{scheme:"http",host:"%s",port:%s},'
        'bypassList:["localhost","127.0.0.1"]}};'
        'chrome.proxy.settings.set({value:cfg,scope:"regular"},function(){});'
        'chrome.webRequest.onAuthRequired.addListener('
        'function(details){return {authCredentials:{username:"%s",password:"%s"}};},'
        '{urls:["<all_urls>"]},["blocking"]);'
    ) % (host, port, user, pwd)
    with open(os.path.join(d, 'manifest.json'), 'w', encoding='utf-8') as f:
        json.dump(manifest, f)
    with open(os.path.join(d, 'background.js'), 'w', encoding='utf-8') as f:
        f.write(bg)
    return d


# Windows 下浏览器候选：优先 Chrome，退回 Edge（同为 Chromium 内核，DrissionPage 可直接驱动）
# 可用环境变量 MCD_BROWSER_PATH 强制指定，优先级最高
_BROWSER_CANDIDATES = [
    (r'C:\Program Files\Google\Chrome\Application\chrome.exe', 'Chrome'),
    (r'C:\Program Files (x86)\Google\Chrome\Application\chrome.exe', 'Chrome'),
    (r'C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe', 'Edge'),
    (r'C:\Program Files\Microsoft\Edge\Application\msedge.exe', 'Edge'),
]


def resolve_browser_path():
    """返回 (exe_path, 显示名)。exe_path 为 None 表示交给 DrissionPage 自己找（Mac/Linux）。"""
    env = os.environ.get('MCD_BROWSER_PATH', '').strip()
    if env:
        return env, ('Edge' if 'msedge' in env.lower() else 'Chrome(自定义)')
    if os.name != 'nt':
        return None, 'Chrome(自动查找)'
    for p, name in _BROWSER_CANDIDATES:
        if os.path.isfile(p):
            return p, name
    return None, 'Chrome(自动查找)'


# ---------- 数美滑块纯 Python(HTTP 协议直连，不依赖浏览器) ----------
SM_BASE = 'https://captcha1.fengkongcloud.cn'
SM_IMG_BASE = 'https://castatic.fengkongcloud.com'
SM_SDKVER = '1.1.3'
SM_RVERSION = '1.0.4'
SM_APPID = 'default'
SM_CHANNEL = 'DEFAULT'
SM_LANG = 'zh-cn'
SM_PROTOCOL = '211'
SM_UA = ('Mozilla/5.0 (Linux; Android 10; Pixel Build/QP1A.190711.020; wv) '
         'AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/74.0.3729.186 '
         'Mobile Safari/537.36mcd-android')
SM_HEADERS = {
    'User-Agent': SM_UA,
    'Accept': '*/*',
    'Accept-Language': 'zh-CN,zh;q=0.9,en-US;q=0.8,en;q=0.7',
    'Accept-Encoding': 'gzip, deflate',
    'Origin': 'https://cdn.mcd.cn',
    'Referer': 'https://cdn.mcd.cn/cms/pages/memberdayAPP.html?envH=r2',
    'X-Requested-With': 'com.mcdonalds.gma.cn',
    'Connection': 'keep-alive',
}
# fverify 密文字段 → DES-ECB 8 位 ASCII 密钥（base64(DES_ECB(key, ZeroPadding(明文)))）
_SM_DES_KEYS = {
    'gc': 'adc25169',   # appId
    'an': '0473d456',   # channel
    'tw': 'e33303fd',   # lang
    'tp': 'b1171baf',   # getSafeParams
    'pj': '08d172c8',   # trueWidth
    'fd': 'fffdffdf',   # trueHeight
    'hb': 'e3591ad3',   # 滑动总时长 ms
    'bu': '04dcc44a',   # mouseEndX / trueWidth
    'tc': '3e6f14f8',   # 鼠标轨迹 JSON
    'gf': 'dcc5a733',   # 控制台标记
    'hs': '61eff6d5',   # runBotDetection
    'cj': '1c567aef',   # -1
}


def _sm_des_b64(plain, key):
    """数美 fverify 字段加密：DES-ECB + ZeroPadding + base64（非随机 IV）。"""
    if not isinstance(plain, str):
        plain = json.dumps(plain, separators=(',', ':'))
    p = plain.encode('utf-8')
    if len(p) % 8:
        p += b'\x00' * (8 - len(p) % 8)
    return base64.b64encode(DES.new(key.encode('ascii'), DES.MODE_ECB).encrypt(p)).decode('ascii')


def _sm_uuid():
    """captchaUuid：14 位时间戳 + 16 位随机字母数字。"""
    chars = string.ascii_letters + string.digits
    return time.strftime('%Y%m%d%H%M%S') + ''.join(random.choice(chars) for _ in range(16))


def _sm_parse_jsonp(text):
    m = re.search(r'^[^(]*\((.*)\)\s*;?\s*$', text, re.S)
    return json.loads(m.group(1) if m else text)


def _sm_make_tracks(total_ms, end_x):
    """生成 fverify 的 tc 轨迹 [[x,y,t_ms],...]：~100ms 采样、S 型加减速、y 轻微抖动。"""
    tracks = []
    n = max(10, total_ms // 100)
    pts = []
    for i in range(n + 1):
        p = i / n
        s = p * p * (3 - 2 * p)
        jitter = 0 if i in (0, n) else random.uniform(-0.012, 0.012)
        pts.append(max(0.0, min(1.0, s + jitter)))
    pts[-1] = 1.0
    for i in range(n + 1):
        x = end_x * pts[i] if i else 0.0
        y = 0.0 if i == 0 else random.uniform(-9, 4)
        tracks.append([round(x, 2), round(y, 2), i * 100 + (0 if i == 0 else random.randint(-3, 3))])
    return tracks


def _sm_proxy_dict(proxy_parts):
    """{host,port,user,pwd} → requests 代理字典；无代理返回 None。"""
    if not proxy_parts or not proxy_parts.get('host'):
        return None
    host, port = proxy_parts['host'], proxy_parts.get('port')
    user, pwd = proxy_parts.get('user'), proxy_parts.get('pwd')
    if user:
        from urllib.parse import quote
        auth = f"{quote(str(user), safe='')}:{quote(str(pwd or ''), safe='')}@"
    else:
        auth = ''
    url = f"http://{auth}{host}:{port}"
    return {'http': url, 'https': url}


def _sm_slide_once(sess, proxies):
    """纯 HTTP 完成一次：conf → register → 取图 → OCR 缺口 → 造轨迹 → fverify。
    返回 (risk, rid)。"""
    cu = _sm_uuid()
    ts_ms = lambda: f'sm_{int(time.time() * 1000)}'
    try:
        sess.get(SM_BASE + '/ca/v1/conf', params={
            'sdkver': SM_SDKVER, 'captchaUuid': cu, 'callback': ts_ms(),
            'organization': SM_ORG, 'channel': SM_CHANNEL, 'rversion': SM_RVERSION,
            'appId': SM_APPID, 'model': 'slide', 'lang': SM_LANG,
        }, proxies=proxies, timeout=15)
    except Exception as e:
        log_info(f"[worker][sm] conf 失败(忽略继续): {str(e)[:120]}")
    r = sess.get(SM_BASE + '/ca/v1/register', params={
        'lang': SM_LANG, 'model': 'slide', 'channel': SM_CHANNEL, 'callback': ts_ms(),
        'rversion': SM_RVERSION, 'appId': SM_APPID, 'organization': SM_ORG,
        'sdkver': SM_SDKVER, 'data': '{}', 'captchaUuid': cu,
    }, proxies=proxies, timeout=15)
    reg = _sm_parse_jsonp(r.text)
    detail = reg.get('detail') or {}
    bg_path, fg_path, rid = detail.get('bg'), detail.get('fg'), detail.get('rid')
    if not (bg_path and fg_path and rid):
        log_info(f"[worker][sm] register 无 detail: {r.text[:200]}")
        return None, None
    bg = sess.get(SM_IMG_BASE + bg_path, headers=IMG_HEADERS, proxies=proxies, timeout=15).content
    fg = sess.get(SM_IMG_BASE + fg_path, headers=IMG_HEADERS, proxies=proxies, timeout=15).content
    if not bg or not fg:
        log_info(f"[worker][sm] 取图失败 bg={len(bg or b'')} fg={len(fg or b'')}")
        return None, None
    res = _ocr.slide_match(fg, bg)
    _tgt = res.get('target') or []
    gap_x = _tgt[0] if _tgt else res.get('target_x', 0)
    native_w, native_h = Image.open(io.BytesIO(bg)).size
    if not native_w or gap_x <= 0:
        log_info(f"[worker][sm] OCR 异常 target={res.get('target')} native_w={native_w}")
        return None, None
    ratio = gap_x / native_w
    true_w = 255.0
    true_h = round(true_w * native_h / native_w, 1)
    end_x = ratio * true_w
    dur = random.randint(1300, 2300)
    tracks = _sm_make_tracks(dur, end_x)
    log_info(f"[worker][sm] gap_x={gap_x}/{native_w} ratio={ratio:.4f} true={true_w}x{true_h} dur={dur}ms steps={len(tracks)}")
    params = {
        'organization': SM_ORG,
        'gc': _sm_des_b64(SM_APPID, _SM_DES_KEYS['gc']),
        'an': _sm_des_b64(SM_CHANNEL, _SM_DES_KEYS['an']),
        'tw': _sm_des_b64(SM_LANG, _SM_DES_KEYS['tw']),
        'tp': _sm_des_b64('11', _SM_DES_KEYS['tp']),
        'rid': rid,
        'rversion': SM_RVERSION,
        'sdkver': SM_SDKVER,
        'protocol': SM_PROTOCOL,
        'ostype': 'web',
        'captchaUuid': cu,
        'callback': ts_ms(),
        'bu': _sm_des_b64(repr(ratio), _SM_DES_KEYS['bu']),
        'tc': _sm_des_b64(json.dumps(tracks, separators=(',', ':')), _SM_DES_KEYS['tc']),
        'hb': _sm_des_b64(str(dur), _SM_DES_KEYS['hb']),
        'pj': _sm_des_b64(str(int(true_w)), _SM_DES_KEYS['pj']),
        'fd': _sm_des_b64(str(true_h), _SM_DES_KEYS['fd']),
        'act.os': 'web_mobile',
        'gf': _sm_des_b64('0', _SM_DES_KEYS['gf']),
        'hs': _sm_des_b64('0', _SM_DES_KEYS['hs']),
        'cj': _sm_des_b64('-1', _SM_DES_KEYS['cj']),
    }
    r = sess.get(SM_BASE + '/ca/v2/fverify', params=params, proxies=proxies, timeout=15)
    try:
        j = _sm_parse_jsonp(r.text)
    except Exception:
        log_info(f"[worker][sm] fverify 响应解析失败: {r.text[:200]}")
        return None, None
    risk = j.get('riskLevel')
    if risk != 'PASS':
        log_info(f"[worker][sm] fverify 未通过: {r.text[:200]}")
    return risk, rid


def get_pass_rid(proxy_parts=None, headless=True, max_try=5, on_beat=None, tag='sm'):
    """纯 Python 过数美滑块，返回 PASS rid；失败返回 None。
    proxy_parts: {host,port,user,pwd} 或 None（与 punishId 必须同出口）。
    headless/tag 仅为兼容旧调用签名保留；on_beat 每次尝试上报心跳。"""
    proxies = _sm_proxy_dict(proxy_parts)
    log_info(f"[worker] 滑块(纯Python) 代理={proxy_parts.get('host') + ':' + str(proxy_parts.get('port')) if proxy_parts else '直连'} max_try={max_try}")
    sess = requests.Session()
    sess.headers.update(SM_HEADERS)
    deadline = time.time() + 155  # 短效代理 ~180s TTL，留余量
    try:
        for i in range(1, max_try + 1):
            if time.time() > deadline:
                log_info(f"[worker] 滑块(纯Python) 已达 155s 总时限，停止重试（已尝试 {i - 1} 次）")
                break
            if on_beat:
                try:
                    on_beat()
                except Exception:
                    pass
            try:
                risk, rid = _sm_slide_once(sess, proxies)
            except Exception as e:
                log_info(f"[worker] 滑动#{i} 异常: {e}\n{traceback.format_exc()}")
                risk, rid = None, None
            log_info(f"[worker] 滑动#{i} 轨迹=py risk={risk} rid={rid}")
            if risk == 'PASS' and rid:
                return rid
            time.sleep(0.3)
        return None
    finally:
        sess.close()


def get_pass_rid_chrome(proxy_parts=None, headless=True, max_try=5, on_beat=None, tag='sm'):
    """proxy_parts: {host,port,user,pwd} 或 None。
    有账密且 PROXY_BROWSER_AUTH=True → 动态扩展带账密；否则白名单(只用 IP:端口)。
    tag: 失败截图/HTML 文件名前缀（一般传 phone），便于服务器上定位现场。"""
    co = ChromiumOptions()
    _bp, _bname = resolve_browser_path()
    if _bp:
        co.set_browser_path(_bp)
    log_info(f"[worker] 浏览器: {_bname}" + (f" -> {_bp}" if _bp else ""))
    co.auto_port(True)  # 独立端口+临时用户目录，避免连到残留浏览器
    ext_dir = None
    use_ext = bool(proxy_parts and proxy_parts.get('user') and PROXY_BROWSER_AUTH)
    # Linux 服务器(尤其 root)起 Chrome 必需；mac 下也无害
    co.set_argument('--no-sandbox')
    co.set_argument('--disable-dev-shm-usage')  # 容器 /dev/shm 太小会崩
    co.set_argument('--disable-blink-features=AutomationControlled')  # 去自动化标记,navigator.webdriver 不为 true(数美 bot 检测常命中点)
    co.set_argument('--force-device-scale-factor=1')  # 强制 DPR=1：避免 Windows 显示缩放(125%/150%)把测量放大→缺口偏，三端一致
    co.set_argument('--window-size=1280,800')         # 固定窗口尺寸(非无头也固定)
    if headless:
        co.set_argument('--headless=new')  # 新无头(扩展/服务器都更稳)
        co.set_argument('--disable-gpu')
    if proxy_parts:
        if use_ext:
            ext_dir = make_proxy_auth_extension(proxy_parts['host'], proxy_parts['port'],
                                                proxy_parts['user'], proxy_parts['pwd'])
            co.add_extension(ext_dir)
            co.set_argument('--disable-features=DisableLoadExtensionCommandLineSwitch')  # 允许 --load-extension
            log_info(f"[worker] 浏览器走账密代理(扩展) {proxy_parts['host']}:{proxy_parts['port']}")
        else:
            co.set_proxy(f"http://{proxy_parts['host']}:{proxy_parts['port']}")  # 白名单
            log_info(f"[worker] 浏览器走白名单代理 {proxy_parts['host']}:{proxy_parts['port']}")
    page = ChromiumPage(co)
    try:
        # 页面加载超时设短：坏/慢代理上 page.get 默认会死等~2min，改 30s 快速失败→账号回队列换新代理重来
        try:
            page.set.timeouts(page_load=30)
            page.set.load_mode.eager()  # DOMContentLoaded 即返回，不等全部资源(SDK能更早就绪)
        except Exception:
            pass
        try:
            page.get(SM_URL)
        except Exception as e:
            log_info(f"[worker][dbg] 打开数美页面失败(代理/网络不通?): {e}")
            _dbg_dump(page, f'{tag}_openfail')
            return None
        deadline = time.time() + 155  # 短效代理 ~180s TTL：整个过滑块(加载+5次重试)155s 内完成，留余量
        # 等数美 SDK 注入 window.deliverNativeParams 再调用（慢代理/Pi 上 SDK 加载慢，sleep 死等会 is not a function）
        ok = False
        _t0 = time.time()
        while time.time() - _t0 < 15:
            try:
                if page.run_js('return typeof window.deliverNativeParams === "function"'):
                    ok = True
                    break
            except Exception:
                pass
            time.sleep(0.4)
        if not ok:
            log_info("[worker][dbg] deliverNativeParams 15s 未就绪（SDK 没加载完/页面没正常加载/代理慢）")
            _dbg_dump(page, f'{tag}_nodeliver')
            return None
        page.run_js(DELIVER_JS)
        time.sleep(3)
        # 首屏取证：确认滑块是否真的渲染出来（服务器上常见就是根本没出滑块）
        if not page.ele('.shumei_captcha_slide_btn', timeout=8):
            log_info("[worker][dbg] 首屏 8s 未出现滑块按钮，dump 现场")
            _dbg_dump(page, f'{tag}_noslider')
        for i in range(1, max_try + 1):
            if time.time() > deadline:
                log_info(f"[worker] 已达 155s 总时限，停止重试（短效代理将过期），已尝试 {i-1} 次")
                break
            if on_beat:
                try:
                    on_beat()  # 过滑块每次尝试上报心跳（最耗时段，避免被判僵尸）
                except Exception:
                    pass
            if not page.ele('.shumei_captcha_slide_btn', timeout=5):
                time.sleep(3); continue
            try:
                risk, rid = _slide_once(page)
            except Exception as e:
                log_info(f"[worker][dbg] 滑动#{i} 异常: {e}\n{traceback.format_exc()}")
                _dbg_dump(page, f'{tag}_exc{i}')
                risk, rid = None, None
            log_info(f"[worker] 滑动#{i} 轨迹={_last_track_mode} risk={risk} rid={rid}")
            if risk == 'PASS' and rid:
                return rid
            _dbg_dump(page, f'{tag}_fail{i}_{_last_track_mode}')  # 失败现场：截图+HTML(文件名带轨迹)
            rf = page.ele('.shumei_captcha_img_refresh_btn', timeout=3)
            if rf:
                rf.click(); time.sleep(3)
        return None
    finally:
        page.quit()
        if ext_dir:
            shutil.rmtree(ext_dir, ignore_errors=True)


# ---------- 发码 ----------
def browser_proxy_parts(proxies):
    """requests 代理字典 → {host,port,user,pwd}（供浏览器用：有账密走扩展，无则白名单）"""
    if not proxies:
        return None
    u = urlparse(proxies.get('http') or proxies.get('https'))
    if not u.hostname:
        return None
    return {'host': u.hostname, 'port': u.port, 'user': u.username, 'pwd': u.password}


def _proxy_hp(proxies):
    """代理 host:port(隐藏账密)，无代理返回 直连"""
    if not proxies:
        return '直连'
    u = urlparse(proxies.get('http') or proxies.get('https'))
    if not u.hostname:
        return '直连'
    return f"{u.username + '@' if u.username else ''}{u.hostname}:{u.port}"


def raw_send(phone, token, proxies, tid='', d='', sec_verify=None):
    body = json.dumps({"regionCode": "86", "tel": aes_encrypt(phone, AES_KEY), "type": 1}, separators=(',', ':'))
    # 登录/发码场景头：biz 500/1011 + tid + st/nonce(自动) + d(有则带)，尽量贴近真机
    h = build_headers(token, sid='', body=body, method='POST', path=SEND_PATH,
                      tid=tid, d=d, biz_scenario='500', biz_from='1011')
    h['Host'] = 'api2.mcd.cn'
    if sec_verify:
        h['x-mcd-sec-verify'] = sec_verify
    return requests.post(SEND_URL, headers=h, data=body, proxies=proxies, timeout=15).json()


def handle_login(phone, city=None, force_new_device=False, headless=True, pinned_proxy='',
                 province=None, merchant_id=None, proxy_source=None):
    beat(phone)  # 开始处理，上报心跳
    try:
        set_status(phone, 'sending', '开始发码')
        manager = LoginManager(phone, use_redis=True, city=city,
                               province=province, merchant_id=merchant_id, proxy_source=proxy_source)
        # 发码场景：未绑定→每次新短效代理(force_new)；已绑定→静态；USE_PROXY 关=None 直连。
        # 整个发码流程(activate/发码/滑块/重发)全程复用这同一个 proxies，保证 IP 一致性。
        # pinned_proxy（注册现场造设备场景）：造 d 用的出口就是它，发码必须同 IP，否则
        # 数美的「设备注册 IP ≠ 业务 IP」关联风控会直接 706070。
        pinned_proxy = str(pinned_proxy or '').strip()
        if pinned_proxy:
            px = pinned_proxy if pinned_proxy.startswith('http') else ('http://' + pinned_proxy)
            proxies = {'http': px, 'https': px}
            log_info(f"[worker] {phone} 使用钉住的出口 {pinned_proxy}（与造设备同 IP）")
        else:
            proxies = manager.get_login_proxy(is_send_code=True)
        newly = force_new_device or not manager.token
        if newly:
            manager.token = generate_token()
        # 激活拿 tid（登录场景头用）；新 token 激活失败则中止，复用 token 失败则 tid 置空继续。
        # 2026-11-23：代理挂了就换代理重试——神龙短效代理约 1/3 不稳定，探活也不保证准
        # （探通之后激活时照样可能断）。一次就判死会白烧一个手机号（REG20261123-613/258 的教训）。
        # 钉住出口（造设备同 IP）的场景不能换，只能原样重试一次。
        ok, tid, amsg = False, '', ''
        for _try in range(3):
            if _try:
                if pinned_proxy:
                    log_info(f"[worker] {phone} 钉住出口激活失败，原出口重试（{_try+1}/3）")
                else:
                    log_info(f"[worker] {phone} 激活时代理失败，换新代理重试（{_try+1}/3）")
                    proxies = manager.get_login_proxy(is_send_code=True, force_new=True)
            ok, tid, amsg = activate_token(manager.token, proxies=proxies)
            if ok:
                break
            # 失败必须打日志（2026-11-23）：原来只写 Redis 状态不打印，
            # 出问题时日志里什么都看不到，只能靠猜（REG20261123-083 seq5 无从判断）。
            log_info(f"[worker] {phone} 激活失败（第 {_try+1}/3 次）"
                     f"proxy={(proxies or {}).get('http') if proxies else '直连'} 原因={amsg}")
            if not ('代理连接失败' in str(amsg) or 'ProxyError' in str(amsg)):
                break   # 非代理问题，重试没意义
        beat(phone)  # activate 后
        if newly and not ok:
            set_status(phone, 'failed', f'token激活失败:{amsg}'); unfreeze(phone); return
        if not ok:
            tid = ''
        manager.save_credentials(manager.token, None, None)  # 存 token 供 verify 复用
        token = manager.token

        # 打印本次账号相关数据
        log_info(f"[worker] 账号数据 phone={phone} city={city} newly={newly} "
                 f"token={token} tid={tid or '(无)'} "
                 f"d={manager.d or '(无)'} sid={'有' if manager.sid else '无'} "
                 f"proxy={_proxy_hp(proxies)}")

        r1 = raw_send(phone, token, proxies, tid=tid)
        beat(phone)  # 发码后
        code = r1.get('code')
        if r1.get('success') or code == 200:
            set_status(phone, 'code_sent', '无滑块直接发送'); return  # 保持冻结到 verify
        if code != 420:
            set_status(phone, 'failed', f"{code}:{r1.get('message')}"); unfreeze(phone); return

        sc = (r1.get('data') or {}).get('securityContext', {})
        punish_id, verify_sdk = sc.get('punishId'), sc.get('verifySdk')
        log_info(f"[worker] {phone} 命中 420  punishId={punish_id} verifyType={sc.get('verifyType')} verifySdk={verify_sdk}")
        rid = get_pass_rid(proxy_parts=browser_proxy_parts(proxies), headless=headless,
                           on_beat=lambda: beat(phone), tag=phone)  # 过滑块每次尝试刷心跳
        if not rid:
            set_status(phone, 'failed', '滑块多次未通过'); unfreeze(phone); return

        beat(phone)  # 重发前
        ts = int(time.time() * 1000)
        sec = base64.b64encode(f"{punish_id};{verify_sdk};{ts};{rid}".encode()).decode()
        r2 = raw_send(phone, token, proxies, tid=tid, sec_verify=sec)
        if r2.get('success') or r2.get('code') == 200:
            set_status(phone, 'code_sent', f'滑块通过已发码 rid={rid}', rid=rid)  # 保持冻结到 verify
        else:
            set_status(phone, 'failed', f"重发失败 {r2.get('code')}:{r2.get('message')}"); unfreeze(phone)
    finally:
        clear_processing(phone)  # 处理结束(成功/失败/异常)清掉该账号处理心跳


def set_mcgold_status(phone, status, msg='', **extra):
    """写麦金卡开通状态(queued/processing/done/failed)，done 时带 orderId/payId。"""
    data = {'status': status, 'msg': msg, 'ts': int(time.time())}
    data.update(extra)
    _redis.setex(CAPTCHA_LOGIN_CONFIG['mcgold_status_key'].format(phone=phone),
                 CAPTCHA_LOGIN_CONFIG['mcgold_status_ttl'],
                 json.dumps(data, ensure_ascii=False))


_VIP_CODE_VALID = '420'        # 要求过滑块：账号没被拦，只是要人机验证
_VIP_CODE_INVALID = '6000232'  # 系统检测您的账号环境存在异常，暂时无法下单
_VIP_MSG_INVALID = '环境存在异常'  # 服务端业务原文；不能用裸「异常」否则会吞掉「请求异常」等网络错误文案
# 代理/网络等"没测出来"的错误特征：code=-1(make_request/ectrade 异常哨兵) 或 message 命中这些 → error
_VIP_ERR_CODE = '-1'
_VIP_ERR_MARKERS = ('请求异常', '请求超时', '代理连接失败', '网络连接失败',
                    'ProxyError', 'ConnectionError', 'Max retries', 'timed out', 'Cannot connect to proxy')


def _vip_verdict(r):
    """判定「该账号能否开麦金卡」，返回 'valid' / 'invalid' / 'error'。

    口径要严格：**只有拿到一手证据才下结论**，其余一律 error，留给下一轮重测。

    - 'error'   ← 先判：代理/网络异常(code=-1 或网络错误文案)——"没测出来"，绝不能当 invalid
    - 'valid'   ← r.success（真开出来了）或 code == 420（要求过滑块，账号本身没被拦）
    - 'invalid' ← code == 6000232 或 message 含「环境存在异常」（服务端明确拒绝账号/设备）
    - 'error'   ← 其余未知错误码，同样不下结论
    """
    if not isinstance(r, dict):
        return 'error'
    if r.get('success'):
        return 'valid'
    code = str(r.get('code') if r.get('code') is not None else '').strip()
    msg = str(r.get('message') or '')
    # 1) 先排除代理/网络异常 → error（否则下面的关键字会把「请求异常」误判成 invalid）
    if code == _VIP_ERR_CODE or any(m in msg for m in _VIP_ERR_MARKERS):
        return 'error'
    # 2) 一手证据
    if code == _VIP_CODE_VALID:
        return 'valid'
    if code == _VIP_CODE_INVALID or _VIP_MSG_INVALID in msg:
        return 'invalid'
    # 3) 其余未知错误码 → error，留给下一轮重测
    return 'error'




def handle_submit(payload, headless=True):
    """提单 420 过滑块（2026-11-16 新增任务类型 submit）。

    调用方（mcd_server /api/captcha/submit_solve）派任务，本函数只负责
    「用与提单相同的出口代理过数美滑块，拿 PASS rid」——不代提单、不碰购物车。

    payload: {type:'submit', phone, punish_id, verify_sdk, order_id, proxy, merchant_id}
    结果写  mcd:captcha:submit_status:{phone}（TTL 300s）：
      {"status":"done","rid":...} / {"status":"failed","msg":...} / {"status":"processing",...}

    为什么 proxy 必须由调用方传：420 的 punishId 绑定当次提单的出口 IP，
    过滑块的浏览器必须用同一个代理，rid 才对这个 punishId 有效。
    """
    import json as _json
    phone = payload.get('phone') or ''
    punish_id = payload.get('punish_id') or ''
    verify_sdk = payload.get('verify_sdk') or 1
    order_id = payload.get('order_id') or ''
    proxy_str = (payload.get('proxy') or '').strip()   # http://[user:pwd@]host:port
    beat(phone)
    status_key = f'mcd:captcha:submit_status:{phone}'
    if not phone or not punish_id:
        if phone:
            _redis.setex(status_key, 300, _json.dumps({'status': 'failed', 'msg': '缺少 punish_id', 'order_id': order_id}))
        return

    def _st(st, msg=''):
        _redis.setex(status_key, 300, _json.dumps(
            {'status': st, 'msg': msg, 'order_id': order_id, 'ts': int(time.time()), 'ts_str': time.strftime('%H:%M:%S')}))

    _st('processing', '过滑块中')
    log_info(f"[worker] 提单滑块 {phone} order={order_id} punishId={punish_id} proxy={proxy_str or '直连'}")
    proxies = None
    if proxy_str:
        proxies = {'http': proxy_str, 'https': proxy_str}
    try:
        rid = get_pass_rid(proxy_parts=browser_proxy_parts(proxies), headless=headless,
                           max_try=4, on_beat=lambda: beat(phone), tag=f'submit-{phone}')
        if rid:
            _redis.setex(status_key, 300, _json.dumps(
                {'status': 'done', 'rid': rid, 'msg': rid, 'order_id': order_id,
                 'ts': int(time.time()), 'ts_str': time.strftime('%H:%M:%S')}))
            log_info(f"[worker] 提单滑块 {phone} PASS rid={rid[:24]}…")
        else:
            _st('failed', '滑块多次未通过')
            log_info(f"[worker] 提单滑块 {phone} 多次未通过")
    except Exception as e:
        import traceback
        log_info(f"[worker] 提单滑块 {phone} 异常: {traceback.format_exc()}")
        _st('failed', f'异常:{e}'[:200])


def handle_mcgold(payload, headless=True):
    """
    异步开通麦金卡/电商下单：order/create → 420 则过滑块(get_pass_rid,可内部重试4-5次)带
    x-mcd-sec-verify 重试 → 成功写 done(orderId/payId)。与发码共用同一滑块方案。

    凭证回写(vip_status/vip_time)的口径：**账号能否开麦金卡**，不是本次下单成败。
    success 或 420 → valid；6000232 或 message 含「异常」 → invalid；
    其余（代理/网络异常、未知码） → error，不当作账号资质，留给下一轮重测。
    成功/失败/异常都在 finally 统一写。
    """
    phone = payload.get('phone')
    sku_id = payload.get('sku_id')
    shop_id = payload.get('shop_id', 1)
    city_code = payload.get('city_code', '310100')
    city = payload.get('city')
    province = payload.get('province')
    merchant_id = payload.get('merchant_id')
    proxy_source = payload.get('proxy_source')
    beat(phone)
    manager = None      # 供 finally 回写凭证状态(构造失败时为 None)
    vip_result = None   # 'valid'/'invalid'/'error'，finally 里统一写 vip_status/vip_time
    try:
        set_mcgold_status(phone, 'processing', '开始开通')
        manager = LoginManager(phone, use_redis=True, city=city,
                               province=province, merchant_id=merchant_id, proxy_source=proxy_source)
        token, sid, mcd_id = manager.load_credentials()
        manager.apply_location(province, city)
        if sid and not token:
            token = manager.ensure_token()  # 只有 sid 无 token → 自动生成+激活+绑定
        try:
            manager.ensure_device()
        except Exception as e:
            log_info(f"[worker] {phone} ensure_device: {e}")
        if not (token and sid):
            set_mcgold_status(phone, 'failed', '未登录'); return
        proxies = manager.get_login_proxy(is_send_code=True)  # 取新短效,滑块与下单同 IP
        log_info(f"[worker] 麦金卡 {phone} sku_id={sku_id} shop_id={shop_id} proxy={_proxy_hp(proxies)}")

        # 1) 下单；2) 命中 420 过滑块带 sec 重试(最多 2 轮外层)
        r = ectrade_order_create(token, sid, mcd_id, sku_id, city_code=city_code,
                                 shop_id=shop_id, proxies=proxies)
        beat(phone)
        for _ in range(2):
            if r.get('success'):
                break
            if r.get('code') != 420:
                break
            sc = (r.get('data') or {}).get('securityContext', {})
            punish_id, verify_sdk = sc.get('punishId'), sc.get('verifySdk')
            log_info(f"[worker] 麦金卡 {phone} 命中420 punishId={punish_id} 过滑块…")
            rid = get_pass_rid(proxy_parts=browser_proxy_parts(proxies), headless=headless,
                               on_beat=lambda: beat(phone), tag=f'mcgold-{phone}')
            if not rid:
                # 能走到这里说明 r.code == 420 → 账号本身可开，只是本次滑块没过
                vip_result = _vip_verdict(r)
                set_mcgold_status(phone, 'failed', '滑块多次未通过'); return
            beat(phone)
            sec = base64.b64encode(f"{punish_id};{verify_sdk};{int(time.time()*1000)};{rid}".encode()).decode()
            r = ectrade_order_create(token, sid, mcd_id, sku_id, city_code=city_code,
                                     shop_id=shop_id, sec_verify=sec, proxies=proxies)
            beat(phone)

        if r.get('success'):
            d = r.get('data') or {}
            set_mcgold_status(phone, 'done', '开通下单成功',
                              orderId=d.get('orderId'), payId=d.get('payId'))
            vip_result = 'valid'   # 成功状态由 finally 统一回写凭证
            log_info(f"[worker] 麦金卡 {phone} 成功 orderId={d.get('orderId')} payId={d.get('payId')}")
        else:
            # 严格三分类：420 → valid(账号可开)；6000232 / message 含「异常」 → invalid；
            # 其余（代理/网络抖动、未知码） → error，本次不算结论，下轮重测
            vip_result = _vip_verdict(r)
            set_mcgold_status(phone, 'failed', f"{r.get('code')}:{r.get('message')}")
            log_info(f"[worker] 麦金卡 {phone} 失败 {r.get('code')}:{r.get('message')} "
                     f"(vip_status={vip_result})")
    except Exception as e:
        import traceback
        vip_result = 'error'   # 异常 ≠ 账号不能开：可能是代理/网络问题，不下结论
        log_info(f"[worker] 麦金卡 {phone} 异常: {traceback.format_exc()}")
        set_mcgold_status(phone, 'failed', f'异常:{e}')
    finally:
        # 成功/失败都回写凭证(vip_status + vip_time)，供 batch 脚本按状态分流
        if manager is not None and vip_result:
            try:
                manager.record_vip(vip_result)
                log_info(f"[worker] 麦金卡 {phone} 已写 vip_status={vip_result}")
            except Exception as _e:
                log_info(f"[worker] 麦金卡 {phone} 写 vip 状态失败: {_e}")
        clear_processing(phone)


# ---------- 主循环 ----------
def main():
    # 默认按环境：本机开发有头(方便看)、线上服务器无头；--show / --headless 手动覆盖
    headless = not IS_LOCAL
    if '--show' in sys.argv:
        headless = False
    if '--headless' in sys.argv:
        headless = True
    log_info(f"[worker] 启动，app_version={CLIENT_PROFILE.version} sms_api_base={API2_BASE}，"
             f"IS_LOCAL={IS_LOCAL} USE_PROXY={USE_PROXY} headless={headless}，监听 {CAPTCHA_LOGIN_CONFIG['queue_key']}")
    try:
        ensure_egress_whitelisted()  # 启动自动把本机出口IP加进 zdtps 白名单(多出口全加),免代理407
    except Exception as e:
        log_info(f"[worker] 自动加白名单跳过: {e}")
    cleanup_zombie_freezes()  # 启动清理上次崩溃残留的僵尸冻结
    while True:
        touch_worker_alive()  # 每轮上报全局心跳（含空闲），BLPOP 超时短，保证及时刷新
        item = _redis.blpop(CAPTCHA_LOGIN_CONFIG['queue_key'], timeout=CAPTCHA_LOGIN_CONFIG['blpop_timeout'])
        if not item:
            continue
        try:
            payload = json.loads(item[1])
        except Exception:
            payload = {'phone': item[1]}
        phone = payload.get('phone')
        if not phone:
            continue
        task = payload.get('type', 'login')   # 同队列按 type 分发：login(发码) / mcgold(开通麦金卡)
        log_info(f"[worker] 取到任务 type={task} {phone} city={payload.get('city')} "
                 f"province={payload.get('province')} merchant_id={payload.get('merchant_id')} "
                 f"proxy_source={payload.get('proxy_source')}")
        try:
            if task == 'mcgold':
                handle_mcgold(payload, headless=headless)
            elif task == 'submit':
                handle_submit(payload, headless=headless)
            else:
                handle_login(phone, city=payload.get('city'),
                             force_new_device=payload.get('force_new_device', False), headless=headless,
                             province=payload.get('province'), merchant_id=payload.get('merchant_id'),
                             proxy_source=payload.get('proxy_source'),
                             pinned_proxy=payload.get('pinned_proxy', ''))
        except Exception as e:
            import traceback
            log_info(f"[worker] {phone} 异常: {traceback.format_exc()}")
            if task == 'mcgold':
                set_mcgold_status(phone, 'failed', f'异常:{e}')
            else:
                set_status(phone, 'failed', f'异常:{e}'); unfreeze(phone)


if __name__ == '__main__':
    main()
