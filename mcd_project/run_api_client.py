#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
麦当劳下单流程测试脚本 - API 客户端版本
通过 Flask API 接口调用，而不是直接调用 mcd_api
"""

import sys
import json
import os
import time
import base64
import traceback

import requests
from datetime import datetime

CODE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.expanduser('~/datas/mcd')
os.makedirs(DATA_DIR, exist_ok=True)

# API 配置（可用环境变量 MCD_SERVER_URL 覆盖，本地调试: MCD_SERVER_URL=http://127.0.0.1:5001）
API_BASE = os.environ.get('MCD_SERVER_URL', 'http://dns.xme.fan:5001').rstrip('/')
print(f'请求接口地址:{API_BASE}')
# 默认配置
DEFAULT_PHONE = '18019701277'
DEFAULT_PROVINCE = '上海'
DEFAULT_CITY = '上海'
DEFAULT_LATITUDE = 31.153849
DEFAULT_LONGITUDE = 121.555123
STORE_FILE = os.path.join(DATA_DIR, 'save_selected_store.json')
ORDER_GOODS_FILE = os.path.join(DATA_DIR, 'save_order_data.json')
PAY_INFO_FILE = os.path.join(DATA_DIR, 'save_payment_info.json')
PAY_MONEY_FILE = os.path.join(DATA_DIR, 'save_payment_money.json')

# True = 登录/下单请求都带上省份+城市; False = 都不带(由服务端取凭证里已绑定的省市)
SEND_LOCATION = True
# 代理源:用来测不同代理。'zdtps'=站大爷 / 'shenlong'=神龙 / ''=不传(用服务端默认 zdtps)
PROXY_SOURCE = 'zdtps'


_CURRENT_CITY = None      # 登录时设为代理城市；always_short 下 /api/mcd/ 业务接口自动带上
_CURRENT_PROVINCE = None  # 同上,省份(SEND_LOCATION=True 时才带)


def _extra_params():
    """附加到请求的公共参数:代理源(始终带,若设置) + 省市(SEND_LOCATION=True 才带)。"""
    p = {}
    if PROXY_SOURCE:
        p['proxy_source'] = PROXY_SOURCE
    if SEND_LOCATION:
        if _CURRENT_PROVINCE:
            p['province'] = _CURRENT_PROVINCE
        if _CURRENT_CITY:
            p['city'] = _CURRENT_CITY
    return p


def api_call(endpoint, method='GET', data=None, params=None):
    """通用 API 调用。always_short 代理模式:/api/mcd/ 业务接口按 SEND_LOCATION 自动注入省份+城市。"""
    api_call.last_headers = {}
    # 业务接口自动带省份+城市(短效代理按地域复用);登录接口自己已传,用 setdefault 不覆盖
    loc = _extra_params()
    if endpoint.startswith('/api/mcd/') and loc:
        if method == 'POST':
            data = dict(data or {})
            for k, v in loc.items():
                data.setdefault(k, v)
        else:
            params = dict(params or {})
            for k, v in loc.items():
                params.setdefault(k, v)
    url = f"{API_BASE}{endpoint}"

    response = None
    try:
        if method == 'POST':
            response = requests.post(url, json=data, timeout=30, proxies={'http': None, 'https': None})
        else:
            response = requests.get(url, params=params, timeout=30, proxies={'http': None, 'https': None})

        api_call.last_headers = dict(response.headers)
        response.raise_for_status()
        return response.json()

    except requests.exceptions.HTTPError:
        # HTTP 4xx/5xx：打印状态码 + 完整响应体，并尽量把服务端返回的 JSON 原样带回（含 message）
        sc = response.status_code if response is not None else '?'
        body = response.text if response is not None else ''
        print(f"❌ API HTTP {sc}  {method} {url}\n   响应体: {body}")
        try:
            return response.json()
        except Exception:
            return {'success': False, 'status_code': sc, 'message': f'HTTP {sc}', 'raw': body}

    except requests.exceptions.RequestException as e:
        print(f"❌ API 请求失败: {traceback.format_exc()}")
        return {'success': False, 'message': f'API 请求失败: {str(e)}'}


api_call.last_headers = {}


def get_login_info():
    """获取登录信息"""
    phone = input(f"请输入手机号 (回车使用默认 {DEFAULT_PHONE}): ").strip()
    if not phone:
        phone = DEFAULT_PHONE

    global _CURRENT_CITY, _CURRENT_PROVINCE
    if SEND_LOCATION:
        province = input(f"请输入省份 (回车使用默认 {DEFAULT_PROVINCE}): ").strip() or DEFAULT_PROVINCE
        proxy_city = input(f"请输入城市 (回车使用默认 {DEFAULT_CITY}): ").strip() or DEFAULT_CITY
    else:
        province = proxy_city = None   # 不带省市,服务端取凭证里已绑定的
    _CURRENT_PROVINCE = province
    _CURRENT_CITY = proxy_city  # 业务接口(/api/mcd/)将按 SEND_LOCATION 自动带省市

    print(f"\n使用手机号: {phone}, 省份: {province or '(不带)'}, 城市: {proxy_city or '(不带)'}, 代理源: {PROXY_SOURCE or '(默认)'}")
    print("正在检查登录状态...")

    # 检查登录状态
    result = api_call('/api/login/status', params={'phone': phone, **_extra_params()})
    if result.get('success') and result.get('data', {}).get('is_logged_in'):
        print(f"✅ 已登录")
        print(result)
        data = result['data']
        token = data.get('token')
        sid = data.get('sid')
        meddy_id = data.get('meddy_id')

        user_info = data.get('user_info', {})
        if user_info:
            print(f"   用户: {user_info.get('name', '')}")
            print(f"   积分: {user_info.get('points', '0')}")
        return phone, token, sid, meddy_id

    # 需要登录
    print(f"⚠️  未登录，开始登录流程...")

    # 发送验证码（入队，由 captcha_login_worker 自动过滑块后触发发码）
    result = api_call('/api/login/send_code', method='POST', data={'phone': phone, **_extra_params()})

    if not result.get('success'):
        print(f"❌ {result.get('message', '发送验证码失败')}")
        sys.exit(1)

    print(f"⏳ {result.get('message', '已入队')}，等待自动过滑块发码...")

    # 轮询发码状态（queued/sending/code_sent/failed），最多等 15 分钟
    poll_interval, poll_timeout, waited = 10, 15 * 60, 0
    while waited < poll_timeout:
        st = api_call('/api/login/captcha_status', params={'phone': phone})
        sdata = st.get('data', {}) if st.get('success') else {}
        status = sdata.get('status')
        if status == 'code_sent':
            print(f"✅ 验证码已发送 ({sdata.get('msg', '')})")
            break
        if status == 'failed':
            print(f"❌ 过滑块/发码失败: {sdata.get('msg', '')}")
            sys.exit(1)
        print(f"   状态: {status or 'none'} ... 已等待 {waited}s", flush=True)
        time.sleep(poll_interval)
        waited += poll_interval
    else:
        print("❌ 等待发码超时(15 分钟)")
        sys.exit(1)

    # 输入验证码（人工回填手机收到的短信 code）
    code = input("请输入验证码: ").strip()
    if not code:
        print("❌ 验证码不能为空")
        sys.exit(1)

    # 验证登录（token 由服务端从 Redis 复用，无需客户端传）
    result = api_call('/api/login/verify', method='POST', data={
        'phone': phone,
        'verify_code': code,
        **_extra_params()
    })

    if not result.get('success'):
        print(f"❌ {result}")
        sys.exit(1)

    print(f"✅ 登录成功")
    data = result['data']
    token = data.get('token')
    sid = data.get('sid')
    meddy_id = data.get('meddy_id')

    print(f"   Token: {token[:20]}...")
    print(f"   SID: {sid[:20]}...")
    print(f"   MeddyID: {meddy_id}")

    return phone, token, sid, meddy_id


def store_flow():
    """店铺选择流程"""
    print("=" * 60)
    print("麦当劳店铺选择流程")
    print("=" * 60)

    # 获取登录信息
    phone, token, sid, meddy_id = get_login_info()

    # 选择入口
    print("\n请选择店铺获取方式:")
    print("1. 附近店铺 (使用默认经纬度)")
    print("2. 搜索店铺")
    choice = input("请输入选项 (1/2): ").strip()

    stores = []

    if choice == '1':
        # 1.1 附近店铺
        print(f"\n正在获取附近店铺... (经纬度: {DEFAULT_LATITUDE}, {DEFAULT_LONGITUDE})")
        result = api_call('/api/mcd/get_nearby_stores', params={
            'phone': phone,
            'latitude': DEFAULT_LATITUDE,
            'longitude': DEFAULT_LONGITUDE,
            'show_type': 2,
            'order_type': 1
        })

        if not result.get('success'):
            print(f"❌ {result.get('message', '获取附近店铺失败')}")
            sys.exit(1)

        stores = result.get('data', {}).get('stores', [])
        print(f"✅ {result.get('message', '获取成功')}")

    elif choice == '2':
        # 1.2 搜索店铺
        keyword = input("\n请输入搜索关键词: ").strip()
        if not keyword:
            print("❌ 搜索关键词不能为空")
            sys.exit(1)

        print("\n请选择搜索范围:")
        print("1. 当前城市")
        print("2. 全部城市")
        search_choice = input("请输入选项 (1/2): ").strip()

        if search_choice == '1':
            # 1.2.1 当前城市搜索
            print(f"\n正在获取当前城市信息... (经纬度: {DEFAULT_LATITUDE}, {DEFAULT_LONGITUDE})")
            result = api_call('/api/mcd/get_city_by_location', params={
                'phone': phone,
                'latitude': DEFAULT_LATITUDE,
                'longitude': DEFAULT_LONGITUDE
            })

            if not result.get('success'):
                print(f"❌ {result.get('message', '获取城市信息失败')}")
                sys.exit(1)

            city_data = result.get('data', {}).get('city', {})
            city_code = city_data.get('code', '')
            city_name = city_data.get('name', '')
            print(f"✅ 当前城市: {city_name} ({city_code})")

            print(f"\n正在搜索店铺...")
            result = api_call('/api/mcd/search_stores', params={
                'phone': phone,
                'city_code': city_code,
                'keyword': keyword
            })

            if not result.get('success'):
                print(f"❌ {result.get('message', '搜索失败')}")
                sys.exit(1)

            stores = result.get('data', {}).get('stores', [])
            print(f"✅ {result.get('message', '搜索成功')}")

        elif search_choice == '2':
            # 1.2.2 全部城市
            print("\n正在获取所有城市...")
            result = api_call('/api/mcd/get_all_cities', params={'phone': phone})

            if not result.get('success'):
                print(f"❌ {result.get('message', '获取城市列表失败')}")
                sys.exit(1)

            cities_data = result.get('data', {})

            # 展示城市列表
            city_groups = [{"initial": '热门城市', "cities": cities_data.get('hotCities', [])}] + cities_data.get('groups', [])
            all_cities = []

            print(f"\n✅ {result.get('message', '获取成功')}")
            print("\n城市列表:")
            idx = 1
            for group in city_groups:
                cities = group.get('cities', [])
                for city in cities:
                    print(f"{idx}. {city.get('name', '')} ({city.get('code', '')})")
                    all_cities.append(city)
                    idx += 1

            # 选择城市
            city_idx = input(f"\n请选择城市 (1-{len(all_cities)}): ").strip()
            try:
                city_idx = int(city_idx) - 1
                if city_idx < 0 or city_idx >= len(all_cities):
                    print("❌ 无效的选择")
                    sys.exit(1)
            except ValueError:
                print("❌ 请输入数字")
                sys.exit(1)

            selected_city = all_cities[city_idx]
            city_code = selected_city.get('code', '')
            city_name = selected_city.get('name', '')
            print(f"\n已选择城市: {city_name} ({city_code})")

            print(f"\n正在搜索店铺...")
            result = api_call('/api/mcd/search_stores', params={
                'phone': phone,
                'city_code': city_code,
                'keyword': keyword
            })

            if not result.get('success'):
                print(f"❌ {result.get('message', '搜索失败')}")
                sys.exit(1)

            stores = result.get('data', {}).get('stores', [])
            print(f"✅ {result.get('message', '搜索成功')}")

        else:
            print("❌ 无效的选择")
            sys.exit(1)

    else:
        print("❌ 无效的选择")
        sys.exit(1)

    # 展示店铺列表
    if not stores:
        print("\n❌ 没有找到店铺")
        sys.exit(1)

    print(f"\n找到 {len(stores)} 家店铺:")
    for i, store in enumerate(stores, 1):
        store_name = store.get('name', '')
        store_code = store.get('code', '')
        distance = store.get('distanceText', 0)
        print(f"{i}. {store_name} ({store_code}) - {distance}")

    # 选择店铺
    store_idx = input(f"\n请选择店铺 (1-{len(stores)}): ").strip()
    try:
        store_idx = int(store_idx) - 1
        if store_idx < 0 or store_idx >= len(stores):
            print("❌ 无效的选择")
            sys.exit(1)
    except ValueError:
        print("❌ 请输入数字")
        sys.exit(1)

    selected_store = stores[store_idx]

    # 保存店铺信息
    store_info = {
        'storeCode': selected_store.get('code', ''),
        'storeName': selected_store.get('name', ''),
        'beCode': selected_store.get('beCode', ''),
        'latitude': selected_store.get('latitude', DEFAULT_LATITUDE),
        'longitude': selected_store.get('longitude', DEFAULT_LONGITUDE),
        'phone': phone
    }

    with open(STORE_FILE, 'w', encoding='utf-8') as f:
        json.dump(store_info, f, ensure_ascii=False, indent=2)

    print(f"\n✅ 已选择店铺: {selected_store.get('name', '')}")
    print(f"✅ 店铺信息已保存到: {STORE_FILE}")
    print("=" * 60)


def order_flow():
    """下单流程 - 支持多商品添加"""
    print("=" * 60)
    print("麦当劳下单流程")
    print("=" * 60)

    # 1. 验证登录状态
    print("\n正在验证登录状态...")
    phone, token, sid, meddy_id = get_login_info()
    print("✅ 登录验证通过")

    # 2. 读取店铺信息
    if not os.path.exists(STORE_FILE):
        print(f"\n❌ 未找到店铺信息文件: {STORE_FILE}")
        print("请先运行: python run_api_client.py store")
        sys.exit(1)

    with open(STORE_FILE, 'r', encoding='utf-8') as f:
        store_info = json.load(f)

    store_code = store_info.get('storeCode', '')
    store_name = store_info.get('storeName', '')
    be_code = store_info.get('beCode', '')
    latitude = store_info.get('latitude', DEFAULT_LATITUDE)
    longitude = store_info.get('longitude', DEFAULT_LONGITUDE)

    print(f"\n已加载店铺: {store_name} ({store_code})")

    # 3. 获取店铺菜单
    print(f"\n[步骤 1] 正在获取店铺菜单...")
    result = api_call('/api/mcd/get_store_menu', params={
        'phone': phone,
        'store_code': store_code,
        'be_code': be_code,
        'order_type': 1
    })

    if not result.get('success'):
        print(f"❌ {result.get('message', '获取菜单失败')}")
        sys.exit(1)

    print(f"✅ {result.get('message', '获取成功')}")

    menu_data = result.get('data', {})
    menus = menu_data.get('menu', [])
    if not menus:
        print("❌ 菜单为空")
        sys.exit(1)

    product_name_key = 'productName'
    product_code_key = 'productCode'
    product_img_key = 'productImage'

    # 记录已添加商品数量
    added_products = {}
    cart_data = None
    is_first_loop = True

    # 循环添加商品
    while True:
        # 非首次循环询问是否继续
        if not is_first_loop:
            continue_add = input("\n是否继续添加商品? (y/n): ").strip().lower()
            if continue_add != 'y':
                break

        # 展示菜单分类
        print(f"\n菜单分类 (共 {len(menus)} 个):")
        for i, category in enumerate(menus, 1):
            category_name = category.get('categoryName', '').replace('\n', ' ')

            # 统计商品数
            total_products = 0
            direct_products = category.get('productList', [])
            sub_categories = category.get('categories', [])

            total_products += len(direct_products)
            for sub_cat in sub_categories:
                total_products += len(sub_cat.get('productList', []))

            if total_products > 0:
                print(f"{i}. {category_name} (共{total_products}个商品)")
            else:
                print(f"{i}. {category_name} (无商品)")

        # 选择分类
        category_idx = input(f"\n请选择分类 (1-{len(menus)}): ").strip()
        try:
            category_idx = int(category_idx) - 1
            if category_idx < 0 or category_idx >= len(menus):
                print("❌ 无效的选择")
                continue
        except ValueError:
            print("❌ 请输入数字")
            continue

        selected_category = menus[category_idx]
        category_name = selected_category.get('categoryName', '').replace('\n', ' ')

        # 收集所有商品
        all_products = []

        # 直接商品
        direct_products = selected_category.get('productList', [])
        for product in direct_products:
            all_products.append({
                'product': product,
                'sub_category_name': None
            })

        # 小类中的商品
        sub_categories = selected_category.get('categories', [])
        for sub_cat in sub_categories:
            sub_cat_name = sub_cat.get('categoryName', '').replace('\n', ' ')
            sub_products = sub_cat.get('productList', [])
            for product in sub_products:
                all_products.append({
                    'product': product,
                    'sub_category_name': sub_cat_name
                })

        if not all_products:
            print(f"❌ {category_name} 分类下没有商品")
            continue

        # 展示商品列表
        print(f"\n{category_name} - 商品列表:")
        for i, item in enumerate(all_products, 1):
            product = item['product']
            sub_cat_name = item['sub_category_name']
            pname = product.get(product_name_key, '')
            pcode = product.get(product_code_key, '')
            current_qty = added_products.get(pcode, 0)
            limit_qty = product.get('limitQuantity', 0)

            # 构建显示名称
            if sub_cat_name:
                display_name = f"{sub_cat_name}-{pname}"
            else:
                display_name = pname

            # 显示限购信息
            if limit_qty > 0:
                remaining = limit_qty - current_qty
                if remaining <= 0:
                    print(f"{i}. {display_name} ({pcode}) [已达限购]")
                else:
                    print(f"{i}. {display_name} ({pcode}) [还可购{remaining}件]")
            else:
                if current_qty > 0:
                    print(f"{i}. {display_name} ({pcode}) [已添加{current_qty}件]")
                else:
                    print(f"{i}. {display_name} ({pcode})")

        # 选择商品
        product_idx = input(f"\n请选择商品 (1-{len(all_products)}): ").strip()
        try:
            product_idx = int(product_idx) - 1
            if product_idx < 0 or product_idx >= len(all_products):
                print("❌ 无效的选择")
                continue
        except ValueError:
            print("❌ 请输入数字")
            continue

        selected_product = all_products[product_idx]['product']
        product_code = selected_product.get(product_code_key, '')
        product_name = selected_product.get(product_name_key, '')
        product_image = selected_product.get(product_img_key, '')
        limit_qty = selected_product.get('limitQuantity', 0)
        current_qty = added_products.get(product_code, 0)

        # 检查限购
        if limit_qty > 0 and current_qty >= limit_qty:
            print(f"❌ 该商品限购{limit_qty}件，已达上限")
            continue

        # 4. 获取商品详情
        print(f"\n正在获取商品详情...")
        result = api_call('/api/mcd/get_product_detail', params={
            'phone': phone,
            'product_code': product_code,
            'store_code': store_code,
            'be_code': be_code,
            'order_type': 1
        })

        if not result.get('success'):
            print(f"❌ {result.get('message', '获取商品详情失败')}")
            continue
        print(f"✅ {result.get('message', '获取成功')}")
        detail_data = result.get('data', {}).get('product', {})

        # 处理产品组
        actual_product_code = product_code
        actual_product_name = product_name
        actual_product_image = product_image
        modification = None

        if product_code.startswith('G'):
            products = detail_data.get('products', [])
            if products:
                first_sku = products[0]
                actual_product_code = first_sku.get('code', product_code)
                actual_product_name = first_sku.get('name', product_name)
                actual_product_image = first_sku.get('image', product_image)

                # 提取默认modification
                from mcd_api import extract_default_modification
                modification = extract_default_modification(first_sku)

                print(f"  检测到产品组，自动选择默认规格: {actual_product_name} ({actual_product_code})")
        else:
            from mcd_api import extract_default_modification
            modification = extract_default_modification(detail_data)

        detail_name = detail_data.get('name', actual_product_name)
        origin_price = detail_data.get('price', 0) / 100
        real_price = origin_price
        real_bt = ''
        if detail_data.get('rightInfo'):
            real_price = detail_data['rightInfo']['price'] / 100
            real_bt = f"({detail_data['rightInfo']['buttonText']})"

        print(f"\n商品信息:")
        print(f"  名称: {detail_name}")
        print(f"  原价: ¥{origin_price:.2f}")
        if real_bt:
            print(f"  最低价: ¥{real_price:.2f} {real_bt}")

        # 5. 首次循环清空购物车
        if is_first_loop:
            print(f"\n正在清空购物车...")
            result = api_call('/api/mcd/clear_cart', method='POST', data={
                'phone': phone,
                'store_code': store_code,
                'be_code': be_code,
                'order_type': 1,
                'store_name': store_name
            })
            if result.get('success'):
                cart_result = result.get('data', {})
                print(f"✅ {result.get('message', '清空成功')}, 购物车中商品数: {len(cart_result.get('products', []))}")
            else:
                print(f"⚠️  {result.get('message', '清空失败')} (继续流程)")

        # 6. 加入购物车
        print(f"\n正在添加商品到购物车...")
        result = api_call('/api/mcd/add_to_cart', method='POST', data={
            'phone': phone,
            'store_code': store_code,
            'be_code': be_code,
            'product_code': actual_product_code,
            'product_name': actual_product_name,
            'product_image': actual_product_image,
            'modification': modification,
            'suggestion_embedding': '',
            'quantity': 1,
            'order_type': 1,
            'store_name': store_name
        })

        if not result.get('success'):
            print(f"❌ {result.get('message', '添加失败')}")
            continue

        # 更新已添加商品记录
        added_products[actual_product_code] = added_products.get(actual_product_code, 0) + 1

        cart_data = result.get('data', {})
        cart_detail = cart_data.get('cartDetail', {})
        cart_products = cart_detail.get('products', [])
        print(f"✅ {result.get('message', '添加成功')}, 购物车中商品数: {len(cart_products)}")

        is_first_loop = False

    # 循环结束后，展示购物车信息
    if cart_data:
        cart_detail = cart_data.get('cartDetail', {})
        cart_products = cart_detail.get('products', [])
        print(f"\n购物车商品数: {len(cart_products)}")
        print("购物车商品列表:")
        for idx, product in enumerate(cart_products, 1):
            pname = product.get('name', '')
            qty = product.get('quantity', 0)
            print(f"  {idx}. {pname} x{qty}")
    else:
        print("\n❌ 购物车为空")
        sys.exit(0)

    # 6.5 询问是否添加早餐卡，确认(y)才添加（复用 add_to_cart，传 card_id 即可；换别的卡改 card_id）
    add_card = input("\n是否添加早餐卡到购物车? (y/n): ").strip().lower()
    if add_card == 'y':
        print(f"正在添加早餐卡到购物车...")
        result = api_call('/api/mcd/add_to_cart', method='POST', data={
            'phone': phone,
            'store_code': store_code,
            'store_name': store_name,
            'be_code': be_code,
            'card_id': 'CRD9311B796110E942234F726EF4B4FE994',  # 早餐卡ID（固定）
            'card_type': 2,
            'product_type': '0',
            'quantity': 1,
            'order_type': 1,
        })
        if result.get('success'):
            card_cart = result.get('data', {})
            card_products = card_cart.get('cartDetail', {}).get('products', [])
            print(f"✅ {result.get('message', '早餐卡添加成功')}, 购物车中商品数: {len(card_products)}")
        else:
            print(f"⚠️  早餐卡添加失败: {result.get('message')} (继续流程)")
    else:
        print("跳过添加早餐卡")

    # 7. 获取订单验证信息
    print(f"\n正在获取订单验证信息...")
    result = api_call('/api/mcd/get_order_validation_info', params={
        'phone': phone,
        'store_code': store_code,
        'be_code': be_code,
        'order_type': 1,
        'cart_type': 1
    })

    if not result.get('success'):
        print(f"❌ {result.get('message', '获取订单验证信息失败')}")
        sys.exit(1)

    print(f"✅ {result.get('message', '获取成功')}")

    validation_data = result.get('data', {})

    # 展示商品列表
    validation_info = validation_data.get('validation', {})
    product_status_list = validation_info.get('productStatusList', [])
    if product_status_list:
        all_product_name = [pdata['name'] for pdata in product_status_list if pdata.get('name', '')]
        print("\n订单商品列表:")
        for idx, pname in enumerate(all_product_name, 1):
            print(f"  {idx}. {pname}")

    # 展示就餐方式
    confirm_info = validation_data.get('confirmInfo', {})
    store_pickup_info = confirm_info.get('storePickUpInfo', {})
    eat_type_options = store_pickup_info.get('eatTypeOptions', [])

    print("\n就餐方式:")
    for idx, option in enumerate(eat_type_options, 1):
        sub_text = option.get('subText', '')
        text = option.get('text', '')
        flag = ' (默认)' if option.get('selected') else ''
        print(f"  {idx}. {text} - {sub_text}{flag}")

    # 人工选择就餐方式，取选中项的 code 作为 eatTypeCode
    eat_type_code = 'eat-in'
    if eat_type_options:
        default_idx = next((i for i, o in enumerate(eat_type_options, 1) if o.get('selected')), 1)
        eat_idx = input(f"\n请选择就餐方式 (1-{len(eat_type_options)}, 回车默认 {default_idx}): ").strip() or str(default_idx)
        if eat_idx.isdigit() and 1 <= int(eat_idx) <= len(eat_type_options):
            eat_type_code = eat_type_options[int(eat_idx) - 1].get('code', 'eat-in')
        else:
            eat_type_code = eat_type_options[default_idx - 1].get('code', 'eat-in')
            print(f"⚠️  无效选择，使用默认")
        print(f"已选就餐方式: {eat_type_code}")

    # 展示总价
    product_price_info = confirm_info.get('productPriceInfo', {})
    real_total_amount = product_price_info.get('realTotalAmount', 0)
    total_amount = product_price_info.get('totalAmount', 0)

    real_total_float = float(real_total_amount) if real_total_amount else 0
    total_float = float(total_amount) if total_amount else 0

    if real_total_float != total_float:
        discount = total_float - real_total_float
        print(f"\n原价: ¥{total_float}")
        print(f"实付: ¥{real_total_float} (优惠 ¥{discount})")
    else:
        print(f"\n总价: ¥{real_total_float}")

    # 确认是否继续
    confirm = input("\n是否继续? (y/n): ").strip().lower()
    if confirm != 'y':
        print("❌ 已取消")
        sys.exit(0)

    # 8. 获取门店信息
    print(f"\n正在获取门店信息...")
    result = api_call('/api/mcd/get_nearest_store_info', params={
        'phone': phone,
        'store_code': store_code,
        'latitude': latitude,
        'longitude': longitude,
        'be_code': be_code
    })

    if not result.get('success'):
        print(f"❌ {result.get('message', '获取门店信息失败')}")
        sys.exit(1)

    print(f"✅ {result.get('message', '获取成功')}")
    store_data = result.get('data', {})
    store_text = store_data.get('text', '')
    nearest_store_info = store_data.get('nearestStoreInfo', {})
    store_name_confirm = nearest_store_info.get('storeName', '')

    print(f"\n门店名称: {store_name_confirm}")
    print(f"提示: {store_text}")

    # 确认门店
    confirm = input("\n是否确认门店? (y/n): ").strip().lower()
    if confirm != 'y':
        print("❌ 已取消")
        sys.exit(0)

    # 9. 保存订单数据
    print("\n正在保存订单数据...")

    cart_product_list = product_price_info.get('cartProductList', [])

    if not cart_product_list:
        print("❌ 订单验证信息中未获取到商品数据")
        sys.exit(1)

    # 提取会员卡信息
    right_card_info = product_price_info.get('rightCardInfo', {})
    card_list = right_card_info.get('cardList', [])

    menu_card_list = []
    for card in card_list:
        menu_card_list.append({
            'menuCardType': 0,
            'menuMembershipCode': card.get('menuMembershipCode', ''),
            'menuMembershipSpecId': card.get('menuMembershipSpecId', ''),
            'productCode': card.get('productCode', '')
        })

    order_data = {
        'phone': phone,
        'storeCode': store_code,
        'storeName': store_name,
        'beCode': be_code,
        'cartItems': cart_product_list,
        'menuCardList': menu_card_list,
        'beType': '1',
        'orderType': '1',
        'eatTypeCode': eat_type_code,
        'tablewareCode': 'no',
        'pinId': '',
        'latitude': latitude,
        'longitude': longitude,
        'realTotalAmount': str(real_total_amount)
    }

    with open(ORDER_GOODS_FILE, 'w', encoding='utf-8') as f:
        json.dump(order_data, f, ensure_ascii=False, indent=2)

    print(f"✅ 订单数据已保存到: {ORDER_GOODS_FILE}")
    print(f"   商品数: {len(cart_product_list)}")
    print(f"   订单总金额: ¥{real_total_amount}")
    print("\n提示: 运行 'python run_api_client.py payment' 提交订单并支付")
    print("=" * 60)


def parse_order_item(item):
    """统一解析订单列表项:普通餐品(omsOrder) / 麦金卡电商(ecsOrder)。
    返回 {kind, order_id, pay_id, status, name, amount, create_time, source, shop_id}。
    source/shop_id 供后续支付用(餐品 source=0;麦金卡电商 source=1+shopId)。"""
    oms = item.get('omsOrder')
    ecs = item.get('ecsOrder')
    if oms:
        return {'kind': 'oms', 'order_id': oms.get('orderId', ''), 'pay_id': oms.get('payId', ''),
                'status': oms.get('orderStatus', ''), 'name': oms.get('storeName', ''),
                'amount': oms.get('realTotalAmount', ''), 'create_time': oms.get('createTime', ''),
                'source': 0, 'shop_id': None}
    if ecs:
        goods = ecs.get('goods') or []
        gname = goods[0].get('spuName', '') if goods else ''
        tag = ecs.get('channelTag', '')
        name = f"{gname}@{ecs.get('shopName', '')}" + (f"（{tag}）" if tag else '')
        return {'kind': 'ecs', 'order_id': ecs.get('orderId', ''), 'pay_id': ecs.get('payId', ''),
                'status': ecs.get('orderStatusTitle', ecs.get('orderStatus', '')), 'name': name,
                'amount': ecs.get('realTotalAmount', ''), 'create_time': '',
                'source': 1, 'shop_id': ecs.get('shopId', 1)}
    return {'kind': 'unknown', 'order_id': '', 'pay_id': '', 'status': '',
            'name': f"未知结构 keys={list(item.keys())}", 'amount': '', 'create_time': '',
            'source': 0, 'shop_id': None}


def show_payment_result(phone, result):
    """展示支付数据(支付宝/微信) + 查询最新订单列表。payment 与 mcgold 共用。result=create_payment 响应。"""
    print(f"✅ {result.get('message', '创建成功')}")

    payment_data = result.get('data', {})

    print(f"\n支付信息:")
    print(f"  订单ID: {payment_data.get('orderId', '')}")
    print(f"  支付ID: {payment_data.get('payId', '')}")
    print(f"  支付状态: {payment_data.get('payStatus', '')}")
    print(f"  支付渠道: {payment_data.get('channelPayDestination', '')}")

    channel_pay_data = payment_data.get('channelPayData', '')
    if channel_pay_data:
        print(f"\n支付数据已生成 (长度: {len(channel_pay_data)} 字符)")

        try:
            pay_data_json = json.loads(channel_pay_data)

            method = pay_data_json.get('method', '')
            biz_content_str = pay_data_json.get('biz_content', '')

            if biz_content_str:
                biz_content = json.loads(biz_content_str)
                out_trade_no = biz_content.get('out_trade_no', '')
                total_amount = biz_content.get('total_amount', '')
                subject = biz_content.get('subject', '')

                print(f"\n支付信息:")
                print(f"  支付方式: {method}")
                print(f"  商户: {subject}")
                print(f"  金额: ¥{total_amount}")
                print(f"  交易号: {out_trade_no}")

            # 保存支付字符串
            with open(PAY_MONEY_FILE, 'w', encoding='utf-8') as f:
                f.write(channel_pay_data)

            view_data = input("\n是否查看完整支付数据? (y/n): ").strip().lower()

            if view_data == 'y':
                print(f"\n完整支付数据:")
                print(json.dumps(pay_data_json, ensure_ascii=False, indent=2))

        except json.JSONDecodeError:
            print("⚠️  无法解析支付数据")
        except Exception as e:
            print(f"⚠️  处理支付数据时出错: {str(e)}")

    # 查询订单列表
    print(f"\n[步骤 4] 正在查询账号订单列表...")
    result = api_call('/api/mcd/get_order_list', params={
        'phone': phone,
        'cursor': '',
        'page_size': 10
    })

    if not result.get('success'):
        print(f"❌ {result.get('message', '获取订单列表失败')}")
    else:
        print(f"✅ {result.get('message', '获取成功')}")

        order_list_data = result.get('data', {})
        order_list = order_list_data.get('list', [])
        has_next = order_list_data.get('hasNext', False)

        if order_list:
            print(f"\n最近 {len(order_list)} 个订单:")
            print("-" * 80)
            for idx, order_item in enumerate(order_list, 1):
                o = parse_order_item(order_item)
                label = {'oms': '餐品', 'ecs': '麦金卡/电商'}.get(o['kind'], '未知')
                print(f"{idx}. [{label}] 订单ID: {o['order_id']}")
                if o['create_time']:
                    print(f"   时间: {o['create_time']}")
                print(f"   状态: {o['status']}")
                print(f"   {'门店' if o['kind'] == 'oms' else '商品'}: {o['name']}")
                print(f"   金额: ¥{o['amount']}")
                print("-" * 80)

            if has_next:
                print("提示: 还有更多订单，可以使用分页查询")
        else:
            print("\n暂无订单记录")

    print("\n流程结束")
    print("=" * 60)


def payment_flow(arg2=''):
    """支付流程"""
    print("=" * 60)
    print("麦当劳提交订单并支付流程")
    print("=" * 60)

    # 1. 验证登录状态
    print("\n正在验证登录状态...")
    phone, token, sid, meddy_id = get_login_info()
    print("✅ 登录验证通过")

    # 支付维度:餐品订单 source=0;麦金卡/电商 ecsOrder source=1 + shopId
    pay_source, pay_shop_id, is_ecs = 0, None, False
    # 如果使用已有订单
    if arg2:
        if arg2 == 'old':
            if not os.path.exists(PAY_INFO_FILE):
                print(f"\n❌ 未找到支付信息文件: {PAY_INFO_FILE}")
                print("请先运行: python run_api_client.py payment (不带 old 参数)")
                sys.exit(1)

            with open(PAY_INFO_FILE, 'r', encoding='utf-8') as f:
                payment_info = json.load(f)

            order_id = payment_info.get('orderId', '')
            pay_id = payment_info.get('payId', '')
        else:
            result = api_call('/api/mcd/get_order_list', params={
                'phone': phone,
                'cursor': '',
                'page_size': 10
            })
            if not result.get('success'):
                print(f"❌ {result.get('message', '获取订单列表失败')}")
                sys.exit(1)
            else:
                print(f"✅ {result.get('message', '获取成功')}")
                order_list_data = result.get('data', {})
                order_list = order_list_data.get('list', [])
                if not order_list:
                    print("❌ 没有订单"); sys.exit(1)
                o = parse_order_item(order_list[0])   # 兼容 omsOrder/ecsOrder,复用解析
                order_id, pay_id = o['order_id'], o['pay_id']
                pay_source, pay_shop_id = o['source'], o['shop_id']
                is_ecs = (o['kind'] == 'ecs')
                print(f"   最新订单[{o['kind']}]: {o['name']} 状态={o['status']} 金额=¥{o['amount']}")
                if not (order_id and pay_id):
                    print(f"❌ 最新订单无法解析(kind={o['kind']})"); sys.exit(1)

        print(f"\n✅ 已加载已有支付信息")
        print(f"   订单ID: {order_id}")
        print(f"   支付ID: {pay_id}")

        # 查询订单详情(仅餐品 omsOrder 有这套状态码;麦金卡 ecs 无,跳过,用列表里的状态即可)
        if is_ecs:
            print("   (麦金卡/电商订单,跳过餐品状态码校验,直接进入支付)")
        else:
            print(f"\n正在查询订单详情...")
            result = api_call('/api/mcd/get_order_detail', params={
                'phone': phone,
                'order_id': order_id
            })

            if not result.get('success'):
                print(f"❌ {result.get('message', '获取订单详情失败')}")
                sys.exit(1)

            print(f"✅ {result.get('message', '获取成功')}")
            order_detail = result.get('data', {})

            order_status_code = order_detail.get('orderStatusCode', '')
            order_status = order_detail.get('orderStatus', '')
            mp_order_status_code = order_detail.get('mpOrderStatusCode', '')

            print(f"\n订单状态:")
            print(f"  状态码: {order_status_code}")
            print(f"  状态: {order_status}")
            print(f"  MP状态码: {mp_order_status_code}")

            if order_status_code == '1' and mp_order_status_code == '10':
                print(f"\n✅ 订单状态为待支付，继续支付流程")
            else:
                if order_status_code == '7' and mp_order_status_code == '60':
                    print(f"\n❌ 订单已取消，无法继续支付")
                elif order_status_code == '6' and mp_order_status_code == '40':
                    pickup_code = order_detail["pickupCode"]
                    print(f"\n✅ 订单状态为已完成，获取取餐码-{pickup_code}")
                else:
                    print(f"\n⚠️  订单不是待支付状态，无法继续支付")
                    print(f"   订单状态: {order_status}")

                sys.exit(1)

    else:
        # 正常流程：提交订单
        if not os.path.exists(ORDER_GOODS_FILE):
            print(f"\n❌ 未找到订单商品文件: {ORDER_GOODS_FILE}")
            print("请先运行: python run_api_client.py order")
            sys.exit(1)

        with open(ORDER_GOODS_FILE, 'r', encoding='utf-8') as f:
            order_data = json.load(f)

        store_code = order_data.get('storeCode', '')
        cart_items = order_data.get('cartItems', [])
        menu_card_list = order_data.get('menuCardList', [])
        real_total_amount = order_data.get('realTotalAmount', '0')
        be_type = order_data.get('beType', '1')
        order_type = order_data.get('orderType', '1')
        eat_type_code = order_data.get('eatTypeCode', 'eat-in')
        tableware_code = order_data.get('tablewareCode', 'no')
        pin_id = order_data.get('pinId', '')
        latitude = order_data.get('latitude', DEFAULT_LATITUDE)
        longitude = order_data.get('longitude', DEFAULT_LONGITUDE)

        print(f"\n✅ 已加载订单商品数据")
        print(f"   门店: {order_data.get('storeName', '')}")
        print(f"   商品数: {len(cart_items)}")
        print(f"   会员卡数: {len(menu_card_list)}")
        print(f"   订单总金额: ¥{real_total_amount}")
        print(f"   就餐方式: {eat_type_code}")

        # 提交订单
        print(f"\n[步骤 1] 正在提交订单...")
        result = api_call('/api/mcd/submit_order', method='POST', data={
            'phone': phone,
            'store_code': store_code,
            'cart_items': cart_items,
            'menu_card_list': menu_card_list,
            'real_total_amount': real_total_amount,
            'be_type': be_type,
            'order_type': order_type,
            'eat_type_code': eat_type_code,
            'tableware_code': tableware_code,
            'pin_id': pin_id,
            'latitude': latitude,
            'longitude': longitude
        })

        if not result.get('success'):
            print(f"❌ {result.get('message', '提交订单失败')}")
            sys.exit(1)

        print(f"✅ {result.get('message', '提交成功')}")

        order_result = result.get('data', {})
        order_id = order_result.get('orderId', '')
        pay_id = order_result.get('payId', '')

        if not order_id or not pay_id:
            print("❌ 订单提交成功但未返回订单ID或支付ID")
            sys.exit(1)

        print(f"\n订单ID: {order_id}")
        print(f"支付ID: {pay_id}")

        # 保存支付信息
        payment_info = {
            'orderId': order_id,
            'payId': pay_id,
            'realTotalAmount': real_total_amount,
            'storeName': order_data.get('storeName', ''),
            'timestamp': datetime.now().isoformat()
        }

        with open(PAY_INFO_FILE, 'w', encoding='utf-8') as f:
            json.dump(payment_info, f, ensure_ascii=False, indent=2)

        print(f"✅ 支付信息已保存到: {PAY_INFO_FILE}")

    # 获取支付渠道(麦金卡/电商带 source=1 + shopId)
    print(f"\n[步骤 2] 正在获取支付渠道...")
    ch_data = {'phone': phone, 'order_id': order_id, 'pay_id': pay_id, 'source': pay_source}
    if is_ecs:
        ch_data['shop_id'] = pay_shop_id
    result = api_call('/api/mcd/get_payment_channels', method='POST', data=ch_data)

    if not result.get('success'):
        print(f"❌ {result.get('message', '获取支付渠道失败')}")
        sys.exit(1)

    print(f"✅ {result.get('message', '获取成功')}")

    channels_data = result.get('data', {})
    channel_infos = channels_data.get('channelInfos', [])
    if not channel_infos:
        print("❌ 没有可用的支付渠道")
        sys.exit(1)

    print(f"\n可用支付渠道 (共 {len(channel_infos)} 个):")
    for i, ch in enumerate(channel_infos, 1):
        name = ch.get('name', '')
        code = ch.get('code', '')
        free_pay_name = ch.get('freePayName', '')
        print(f"{i}. {name} ({code}) - {free_pay_name}")

    # 选择支付渠道
    channel_idx = input(f"\n请选择支付渠道 (1-{len(channel_infos)}): ").strip()
    try:
        channel_idx = int(channel_idx) - 1
        if channel_idx < 0 or channel_idx >= len(channel_infos):
            print("❌ 无效的选择")
            sys.exit(1)
    except ValueError:
        print("❌ 请输入数字")
        sys.exit(1)

    selected_channel = channel_infos[channel_idx]
    channel_code = selected_channel.get('code', '')
    channel_name = selected_channel.get('name', '')

    print(f"\n已选择: {channel_name} ({channel_code})")

    # 创建支付(麦金卡/电商带 source=1 + orderId + shopId)
    print(f"\n[步骤 3] 正在创建支付订单...")
    pay_data = {'phone': phone, 'pay_id': pay_id, 'pay_channel': channel_code, 'source': pay_source}
    if is_ecs:
        pay_data['order_id'] = order_id
        pay_data['shop_id'] = pay_shop_id
    result = api_call('/api/mcd/create_payment', method='POST', data=pay_data)

    if not result.get('success'):
        print(f"❌ {result.get('message', '创建支付失败')}")
        sys.exit(1)

    show_payment_result(phone, result)


def mcgold_flow():
    """麦金卡开通流程：取规格→选套餐(不同天数)→开通(服务端自动过滑块)→拿支付宝支付数据。"""
    print("=" * 60)
    print("麦当劳麦金卡开通流程")
    print("=" * 60)

    phone, token, sid, meddy_id = get_login_info()
    print("✅ 登录验证通过")

    # 1. 取麦金卡规格(不同天数套餐)
    print("\n[步骤 1] 获取麦金卡套餐...")
    result = api_call('/api/mcd/get_member_benefit_spec', params={'phone': phone, 'benefit_id': 106})
    if not result.get('success'):
        print(f"❌ {result.get('message', '获取套餐失败')}")
        sys.exit(1)
    spec = result.get('data', {})
    sku_list = spec.get('skuDetails', []) or []
    shop_id = spec.get('shopId', 1)
    if not sku_list:
        print("❌ 无可用套餐")
        sys.exit(1)

    print(f"\n可选麦金卡套餐 (shopId={shop_id}):")
    for i, sku in enumerate(sku_list, 1):
        print(f"{i}. {sku.get('day', '')}  ¥{sku.get('price', '')}  "
              f"{sku.get('discountText', '')}  (skuId={sku.get('skuId')})")

    idx = input(f"\n请选择套餐 (1-{len(sku_list)}): ").strip()
    try:
        idx = int(idx) - 1
        assert 0 <= idx < len(sku_list)
    except (ValueError, AssertionError):
        print("❌ 无效选择")
        sys.exit(1)
    sku = sku_list[idx]
    sku_id = sku.get('skuId')
    print(f"\n已选: {sku.get('day', '')} ¥{sku.get('price', '')} (skuId={sku_id})")

    # 2. 开通下单(异步：入队→worker 自动过滑块→轮询结果)
    print("\n[步骤 2] 提交开通(异步，由 worker 过滑块，可能重试多次)...")
    result = api_call('/api/member/open', method='POST',
                      data={'phone': phone, 'sku_id': sku_id, 'shop_id': shop_id, **_extra_params()})
    if not result.get('success'):
        print(f"❌ 入队失败: {result.get('message')}")
        sys.exit(1)
    print(f"⏳ {result.get('message', '已入队')}，等待 worker 过滑块开通...")

    # 轮询开通状态（queued/processing/done/failed），最多等 15 分钟
    poll_interval, poll_timeout, waited = 5, 15 * 60, 0
    order_id = pay_id = ''
    while waited < poll_timeout:
        st = api_call('/api/member/open_status', params={'phone': phone})
        sdata = st.get('data', {}) if st.get('success') else {}
        status = sdata.get('status')
        if status == 'done':
            order_id = sdata.get('orderId', ''); pay_id = sdata.get('payId', '')
            print(f"✅ 开通下单成功: orderId={order_id}  payId={pay_id}")
            break
        if status == 'failed':
            print(f"❌ 开通失败: {sdata.get('msg', '')}")
            sys.exit(1)
        print(f"   状态: {status or 'none'} ... 已等待 {waited}s", flush=True)
        time.sleep(poll_interval)
        waited += poll_interval
    else:
        print("❌ 等待开通超时(15 分钟)")
        sys.exit(1)
    if not order_id or not pay_id:
        print("❌ 未返回 orderId/payId")
        sys.exit(1)

    # 3. 获取支付渠道(麦金卡 source=1 + shopId)
    print("\n[步骤 3] 获取支付渠道...")
    result = api_call('/api/mcd/get_payment_channels',
                      params={'phone': phone, 'order_id': order_id, 'pay_id': pay_id,
                              'source': 1, 'shop_id': shop_id})
    if result.get('success'):
        chans = result.get('data', {}).get('channelInfos', [])
        print(f"✅ 可用渠道: {[c.get('code') for c in chans]}")
    else:
        print(f"⚠️  获取渠道失败(继续按支付宝下单): {result.get('message')}")

    # 4. 创建支付宝支付, 拿支付数据
    print("\n[步骤 4] 创建支付宝支付...")
    result = api_call('/api/mcd/create_payment', method='POST',
                      data={'phone': phone, 'pay_id': pay_id, 'order_id': order_id,
                            'shop_id': shop_id, 'source': 1, 'pay_channel': 'ALI'})
    if not result.get('success'):
        print(f"❌ 创建支付失败: {result.get('message')}")
        sys.exit(1)
    # 与 payment 流程一致:打印支付数据 + 查询最新订单(复用)
    show_payment_result(phone, result)


def _bind_coupons_with_captcha(phone, coupon_ids, page_id, city_code):
    """调用 /api/mcd/bind_coupons；遇 420 则派发滑块任务 → 轮询 rid → 拼 sec_verify 同代理重试。"""
    sec_verify = ''
    pin_proxy = ''
    result = {'success': False, 'message': '未执行'}
    for attempt in range(1, 4):
        payload = {
            'phone': phone,
            'coupons': coupon_ids,
            'page_id': page_id,
            'city_code': city_code,
        }
        if sec_verify:
            payload['sec_verify'] = sec_verify
        if pin_proxy:
            payload['pin_proxy'] = pin_proxy
        result = api_call('/api/mcd/bind_coupons', method='POST', data=payload)
        if result.get('success'):
            return result

        data = result.get('data') or {}
        sc = data.get('securityContext') if isinstance(data, dict) else None
        msg = str(result.get('message') or '')
        if not sc:
            if '420' in msg:
                print(f"❌ 领券返回 420 但无 securityContext: {result}")
            return result

        punish_id = str(sc.get('punishId') or '')
        verify_sdk = sc.get('verifySdk') or 1
        proxy_used = (api_call.last_headers or {}).get('X-Proxy-Used', '')
        print(f"⚠️  命中 420 需要过滑块 punishId={punish_id} verifySdk={verify_sdk} proxy={proxy_used or '(直连)'}")

        r = api_call('/api/captcha/submit_solve', method='POST', data={
            'phone': phone, 'punish_id': punish_id, 'verify_sdk': verify_sdk,
            'order_id': '', 'proxy': proxy_used,
        })
        if not r.get('success'):
            print(f"❌ 派发滑块任务失败: {r.get('message')}")
            return result

        rid = ''
        waited = 0
        while waited < 180:
            st = api_call('/api/captcha/submit_status', params={'phone': phone})
            status = st.get('status')
            if status == 'done':
                rid = st.get('rid', '')
                print(f"✅ 滑块通过 rid={rid[:24]}...")
                break
            if status == 'failed':
                print(f"❌ 滑块失败: {st.get('msg', '')}")
                return result
            print(f"   滑块状态: {status or 'pending'} ... 已等待 {waited}s", flush=True)
            time.sleep(3)
            waited += 3
        if not rid:
            print("❌ 等待滑块超时(180s)")
            return result

        raw = f"{punish_id};{verify_sdk};{int(time.time() * 1000)};{rid}"
        sec_verify = base64.b64encode(raw.encode('utf-8')).decode('ascii')
        pin_proxy = proxy_used
        print(f"🔄 第 {attempt} 次带 x-mcd-sec-verify 重试领券 (pin_proxy={pin_proxy or '(直连)'})...")
    return result


def _print_account_coupons(phone, detail=True, label=''):
    """查询账号券包：detail=False 只打印券数量，detail=True 逐行打印每张券。"""
    print(f"\n[{label or ('最后一步' if detail else '领券前')}] 查询账号优惠券...")
    result = api_call('/api/mcd/get_coupon_book', method='POST', data={'phone': phone})
    if not result.get('success'):
        print(f"❌ 查询账号优惠券失败: {result.get('message')}")
        return None
    data = result.get('data') or {}
    items = []
    pct = data.get('productCouponType') or {}
    for g in pct.get('coupons') or []:
        items.extend(g.get('coupons') or [])
    rct = data.get('rechargeCouponType') or {}
    for c in rct.get('coupons') or []:
        items.append(c if isinstance(c, dict) else {})
    print(f"✅ 账号共有 {len(items)} 张优惠券")
    if not detail:
        return len(items)
    for i, c in enumerate(items, 1):
        di = c.get('discountInfo') or {}
        price = f"{di.get('discountDesc', '')}{di.get('discountTypeText', '')}{di.get('discountValue', '')}"
        tags = ','.join(str(t.get('label', '')) for t in (c.get('tags') or []) if isinstance(t, dict))
        avail = f"{c.get('currentDayAvailableCount', '-')}/{c.get('totalAvailableCount', '-')}"
        parts = [
            f"{i:2d}. [{c.get('title', '')}]",
            price,
            c.get('datetimeText', '') or '',
            f"可用{avail}",
            f"code={c.get('code', '')}",
        ]
        if tags:
            parts.append(tags)
        if c.get('receivedDaysMsg'):
            parts.append(c.get('receivedDaysMsg'))
        print(" | ".join(p for p in parts if p))
    return len(items)


def _resolve_city_code():
    """根据当前输入城市名从 city_codes.json 取 cityCode，取不到回退 310100。"""
    city = (_CURRENT_CITY or DEFAULT_CITY or '').strip()
    try:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'city_codes.json'), 'r', encoding='utf-8') as f:
            codes = json.load(f)
        for k, v in codes.items():
            base = k.replace('市', '').replace('特别行政区', '')
            if city in (k, base) or k.startswith(city):
                return str((v or {}).get('code') or '310100')
    except Exception:
        pass
    return '310100'


def _resolve_page_id_from_link(jump_link):
    """打开活动页 HTML，解析 window.page.basicInfo 拿 pageId（encryptId 优先）与页面名。"""
    headers = {
        'User-Agent': 'Mozilla/5.0 (Linux; Android 10; Pixel Build/QP1A.190711.020; wv) '
                      'AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/74.0.3729.186 '
                      'Mobile Safari/537.36mcd-android',
    }
    try:
        r = requests.get(jump_link, timeout=20, headers=headers)
        r.raise_for_status()
        html = r.text
        i = html.find('window.page=')
        if i < 0:
            i = html.find('window.page =')
        if i >= 0:
            eq = html.find('=', i)
            obj, _ = json.JSONDecoder().raw_decode(html[eq + 1:].lstrip())
            info = obj.get('basicInfo') or {}
            pid = str(info.get('encryptId') or info.get('id') or '')
            if pid:
                return pid, str(info.get('pageName') or '')
    except Exception as e:
        print(f"⚠️  解析活动页 pageId 失败: {e}")
    return '', ''


def coupon_flow():
    """领券流程：首页活动入口 → 选择活动页自动解析 pageId → 查可领券 → 领取（420 自动派滑块重试）→ 查账号券包。"""
    print("=" * 60)
    print("麦当劳领券流程")
    print("=" * 60)

    phone, token, sid, meddy_id = get_login_info()

    city_code = _resolve_city_code()

    store_code = ''
    if os.path.exists(STORE_FILE):
        try:
            with open(STORE_FILE, 'r', encoding='utf-8') as f:
                store_code = json.load(f).get('storeCode', '') or ''
        except Exception:
            store_code = ''

    # 1. 首页活动入口（有哪些活动/券可领）
    print(f"\n[步骤 1] 查询首页活动入口 (cityCode={city_code}, storeCode={store_code or '(空)'})...")
    result = api_call('/api/mcd/post_app_exclusive', method='POST', data={
        'phone': phone, 'city_code': city_code, 'store_code': store_code
    })
    activities = []
    seen_links = set()
    if result.get('success'):
        app_ex = (result.get('data') or {}).get('appExclusive') or {}
        claim_acts = app_ex.get('claimCoupons') or []
        redeem = app_ex.get('redeemCoupons') or []
        titles = app_ex.get('titles') or []
        print(f"✅ 首页可领活动 {len(claim_acts)} 个，可兑换券 {len(redeem)} 张")
        for a in claim_acts:
            link = a.get('jumpLink') or a.get('guideUrl') or ''
            if link and link not in seen_links:
                seen_links.add(link)
                activities.append({'name': a.get('name', ''), 'link': link})
        for a in redeem:
            link = a.get('jumpLink') or a.get('guideUrl') or ''
            if link and link not in seen_links:
                seen_links.add(link)
                activities.append({'name': a.get('name', ''), 'link': link})
        for t in titles:
            link = t.get('jumpLink') or ''
            if link and link not in seen_links:
                seen_links.add(link)
                activities.append({'name': t.get('text', ''), 'link': link})
        for i, a in enumerate(activities, 1):
            print(f"  {i}. {a['name']} -> {a['link']}")
    else:
        print(f"❌ 首页活动查询失败: {result.get('message')}")
        sys.exit(1)

    if not activities:
        print("❌ 首页没有活动入口")
        sys.exit(1)

    if len(activities) == 1:
        act = activities[0]
        print(f"进入活动: {act['name']}")
    else:
        sel_act = input(f"\n选择要进入的活动 (回车默认 1): ").strip() or '1'
        try:
            act = activities[int(sel_act) - 1]
        except Exception:
            print("❌ 无效的活动序号")
            sys.exit(1)

    jump_link = act['link']
    if not jump_link:
        print("❌ 活动入口没有 jumpLink")
        sys.exit(1)
    page_id, page_name = _resolve_page_id_from_link(jump_link)
    if not page_id:
        print(f"❌ 无法从活动页解析 pageId: {jump_link}")
        sys.exit(1)
    print(f"✅ 活动页解析成功: pageId={page_id} pageName={page_name}")

    # 2. 活动页可领券
    print(f"\n[步骤 2] 查询活动页可领券 (pageId={page_id}, cityCode={city_code})...")
    result = api_call('/api/mcd/get_claimable_coupons', params={
        'phone': phone, 'page_id': page_id, 'city_code': city_code
    })
    if not result.get('success'):
        print(f"❌ 查询可领券失败: {result.get('message')}")
        sys.exit(1)

    data = result.get('data') or {}
    coupons = []
    for g in data.get('groups') or []:
        for m in g.get('modules') or []:
            for c in m.get('coupons') or []:
                coupons.append(c)
    claimable = [c for c in coupons if c.get('status') == 1]
    print(f"✅ 共 {len(coupons)} 张券：可领取 {len(claimable)} 张"
          f"（oneClickActionText={data.get('oneClickActionText')}）")
    for i, c in enumerate(coupons, 1):
        state = c.get('statusCalendarText') or c.get('label') or ('可领取' if c.get('status') == 1 else f"status={c.get('status')}")
        print(f"  {i:2d}. [{state}] {c.get('couponId')} promo={c.get('promotionId')} "
              f"{c.get('validateStartTime', '')}~{c.get('validateEndTime', '')}")

    before_count = None
    if not claimable:
        print("\n✅ 活动券已领取（无可领券），跳过领取，直接查询账号优惠券")
    else:
        # 领券前先查账号券数量，便于领后比对
        before_count = _print_account_coupons(phone, detail=False, label='领券前')

        # 3. 选择要领取的券
        sel = input(f"\n领取方式: 回车=领取全部可领({len(claimable)}张), 输入序号(逗号分隔), n=退出: ").strip()
        if sel.lower() == 'n':
            print("已取消领取")
        else:
            if not sel:
                chosen = claimable
            else:
                chosen = []
                for part in sel.split(','):
                    part = part.strip()
                    if not part.isdigit():
                        continue
                    idx = int(part) - 1
                    if 0 <= idx < len(coupons) and coupons[idx].get('status') == 1:
                        chosen.append(coupons[idx])
            if not chosen:
                print("❌ 未选择到可领取的券")
            else:
                coupon_ids = [c.get('couponId') for c in chosen]
                print(f"准备领取 {len(coupon_ids)} 张券: {coupon_ids}")

                # 4. 领券（420 自动过滑块重试）
                print("\n[步骤 3] 提交领券...")
                result = _bind_coupons_with_captcha(phone, coupon_ids, page_id, city_code)
                if not result.get('success'):
                    print(f"❌ 领券失败: {result.get('message')}")
                    if result.get('data'):
                        print(f"   data: {json.dumps(result.get('data'), ensure_ascii=False)[:800]}")
                else:
                    print("✅ 领券成功")
                    bind_data = result.get('data') or {}
                    for c in bind_data.get('coupons') or []:
                        print(f"  - couponId={c.get('couponId')} result={c.get('result')} msg={c.get('msg')} campaign={c.get('campaignName')}")
                        for cc in c.get('couponCodes') or []:
                            print(f"    couponCode={cc.get('couponCode')} "
                                  f"{cc.get('couponCodeStartTime', '')}~{cc.get('couponCodeEndTime', '')}")

    # 5. 最后一步：查询账号优惠券并逐行打印（已领取/未领取都会执行）
    after_count = _print_account_coupons(phone, detail=True, label='领券后/最后一步')
    if before_count is not None and after_count is not None:
        print(f"📊 券数量比对: 领券前 {before_count} 张 -> 领券后 {after_count} 张，新增 {after_count - before_count} 张")

    print("\n流程结束")
    print("=" * 60)


def _get_coupon_promotion_map(phone):
    """从账号券包取 code -> {promotion_id, coupon_id} 映射（可用券接口不返回 promotionId）。"""
    result = api_call('/api/mcd/get_coupon_book', method='POST', data={'phone': phone})
    mapping = {}
    if not result.get('success'):
        return mapping
    data = result.get('data') or {}
    pct = data.get('productCouponType') or {}
    for g in pct.get('coupons') or []:
        for c in g.get('coupons') or []:
            code = str(c.get('code') or '').strip()
            if code:
                mapping[code] = {
                    'promotion_id': str(c.get('promotionId') or ''),
                    'coupon_id': str(c.get('id') or g.get('id') or ''),
                }
    rct = data.get('rechargeCouponType') or {}
    for c in rct.get('coupons') or []:
        if not isinstance(c, dict):
            continue
        code = str(c.get('code') or '').strip()
        if code and code not in mapping:
            mapping[code] = {
                'promotion_id': str(c.get('promotionId') or ''),
                'coupon_id': str(c.get('id') or ''),
            }
    return mapping


def _build_combo_items_from_detail(product_detail):
    """从商品详情 comboItems 构建加购用套餐子项（每组取默认商品 + 默认规格）。"""
    from mcd_api import extract_default_modification
    combo_items = []
    for ci in product_detail.get('comboItems') or []:
        cps = ci.get('comboProducts') or []
        if not cps:
            continue
        chosen = next((p for p in cps if p.get('isDefault') == 1), cps[0])
        cp_item = {
            'animationId': '',
            'code': chosen.get('code', ''),
            'quantity': 1,
        }
        mod = extract_default_modification(chosen)
        if mod:
            cp_item['modification'] = mod
        combo_items.append({
            'animationId': '',
            'comboProducts': [cp_item],
            'round': str(ci.get('round') or (len(combo_items) + 1)),
        })
    return combo_items


def coupon_order_flow():
    """用券下单流程：本店可用券 → 选券 → 券适用商品 → 加购(带券码/couponId/promotionId) → 校验 → 提交订单。"""
    print("=" * 60)
    print("麦当劳用券下单流程")
    print("=" * 60)

    phone, token, sid, meddy_id = get_login_info()
    print("✅ 登录验证通过")

    if not os.path.exists(STORE_FILE):
        print(f"\n❌ 未找到店铺信息文件: {STORE_FILE}")
        print("请先运行: python run_api_client.py store")
        sys.exit(1)

    with open(STORE_FILE, 'r', encoding='utf-8') as f:
        store_info = json.load(f)
    store_code = store_info.get('storeCode', '')
    store_name = store_info.get('storeName', '')
    be_code = store_info.get('beCode', '')
    latitude = store_info.get('latitude', DEFAULT_LATITUDE)
    longitude = store_info.get('longitude', DEFAULT_LONGITUDE)
    print(f"\n已加载店铺: {store_name} ({store_code})")

    # 1. 本店可用券
    print("\n[步骤 1] 查询本店可用优惠券...")
    result = api_call('/api/mcd/get_available_coupons', params={
        'phone': phone, 'store_code': store_code, 'order_type': 1
    })
    if not result.get('success'):
        print(f"❌ 查询可用券失败: {result.get('message')}")
        sys.exit(1)
    all_coupons = (result.get('data') or {}).get('coupons') or []
    usable = [c for c in all_coupons if c.get('enable') and (c.get('total_available') or 0) > 0]
    if not usable:
        print("❌ 当前门店没有可用券")
        sys.exit(1)
    promo_map = _get_coupon_promotion_map(phone)
    print(f"✅ 本店可用券 {len(usable)} 张:")
    for i, c in enumerate(usable, 1):
        info = promo_map.get(c.get('code', ''), {})
        c['promotion_id'] = info.get('promotion_id', '')
        c['coupon_id'] = c.get('coupon_id') or info.get('coupon_id', '')
        print(f"  {i}. {c.get('title')} | 券后商品={','.join(c.get('special_product_codes') or [])} "
              f"| code={c.get('code')} | promo={c.get('promotion_id')} | 有效期至 {c.get('trade_end')}")
    sel = input(f"\n选择要使用的券 (1-{len(usable)}, 回车默认 1): ").strip() or '1'
    try:
        coupon = usable[int(sel) - 1]
    except Exception:
        print("❌ 无效的券序号")
        sys.exit(1)
    if not coupon.get('promotion_id'):
        print("⚠️  券包中未找到该券的 promotionId，可能导致券不生效")
    print(f"已选券: {coupon.get('title')} (code={coupon.get('code')})")

    # 2. 券适用商品
    print("\n[步骤 2] 查询该券适用商品...")
    result = api_call('/api/mcd/get_coupon_products', params={
        'phone': phone, 'store_code': store_code,
        'coupon_code': coupon.get('code', ''),
        'coupon_id': coupon.get('coupon_id', ''),
        'promotion_id': coupon.get('promotion_id', ''),
        'order_type': 1,
    })
    if not result.get('success'):
        print(f"❌ 查询券适用商品失败: {result.get('message')}")
        sys.exit(1)
    products = (result.get('data') or {}).get('productList') or []
    if not products:
        print("❌ 该券在当前门店/时段没有可用商品")
        sys.exit(1)
    print(f"✅ 券适用商品 {len(products)} 个:")
    for i, p in enumerate(products, 1):
        pi = p.get('priceInfo') or {}
        print(f"  {i}. {p.get('productName')} ({p.get('productCode')}) "
              f"券后 ¥{pi.get('discountPriceText')} / 原价 ¥{pi.get('eatInPriceText')}")
    if len(products) == 1:
        product = products[0]
    else:
        psel = input(f"\n选择商品 (1-{len(products)}, 回车默认 1): ").strip() or '1'
        try:
            product = products[int(psel) - 1]
        except Exception:
            print("❌ 无效的商品序号")
            sys.exit(1)

    product_code = product.get('productCode', '')
    product_name = product.get('productName', '')
    product_type = str(product.get('productType', '1'))

    # 3. 商品详情（默认规格 / 套餐子项）
    print(f"\n[步骤 3] 获取商品详情 ({product_code})...")
    result = api_call('/api/mcd/get_product_detail', params={
        'phone': phone, 'product_code': product_code,
        'store_code': store_code, 'be_code': be_code, 'order_type': 1,
    })
    if not result.get('success'):
        print(f"❌ 获取商品详情失败: {result.get('message')}")
        sys.exit(1)
    detail = (result.get('data') or {}).get('product') or {}
    product_name = detail.get('name') or product_name
    product_image = detail.get('image') or ''
    from mcd_api import extract_default_modification
    modification = extract_default_modification(detail)
    combo_items = _build_combo_items_from_detail(detail) if detail.get('comboItems') else None
    print(f"✅ {product_name} ({product_code}) type={product_type} "
          f"modification={'有' if modification else '无'} comboItems={len(combo_items or [])}")

    # 4. 清空购物车
    print("\n[步骤 4] 清空购物车...")
    result = api_call('/api/mcd/clear_cart', method='POST', data={
        'phone': phone, 'store_code': store_code, 'be_code': be_code,
        'order_type': 1, 'store_name': store_name,
    })
    print(f"{'✅' if result.get('success') else '⚠️ '} {result.get('message', '')}")

    # 5. 加购（带券码 / couponId / promotionId）
    print("\n[步骤 5] 用券加购...")
    result = api_call('/api/mcd/add_to_cart', method='POST', data={
        'phone': phone, 'store_code': store_code, 'be_code': be_code,
        'product_code': product_code, 'product_name': product_name,
        'product_image': product_image, 'product_type': product_type,
        'modification': modification, 'combo_items': combo_items,
        'quantity': 1, 'order_type': 1, 'store_name': store_name,
        'coupon_code': coupon.get('code', ''),
        'coupon_id': coupon.get('coupon_id', ''),
        'promotion_id': coupon.get('promotion_id', ''),
    })
    if not result.get('success'):
        print(f"❌ 加购失败: {result.get('message')}")
        sys.exit(1)
    cart_detail = (result.get('data') or {}).get('cartDetail') or {}
    cart_products = cart_detail.get('products') or []
    print(f"✅ 加购成功, 购物车商品数: {len(cart_products)}")
    for idx, p in enumerate(cart_products, 1):
        cp = p.get('coupon') or {}
        print(f"  {idx}. {p.get('name')} x{p.get('quantity')} 原价¥{p.get('subTotalPrice', 0) / 100:.2f} "
              f"实付¥{p.get('realPrice', 0) / 100:.2f} 券={cp.get('name') or '-'}")
    print(f"购物车合计: 原价¥{cart_detail.get('totalPrice', 0) / 100:.2f} -> "
          f"实付¥{cart_detail.get('realTotalPrice', 0) / 100:.2f}")

    # 6. 订单校验
    print("\n[步骤 6] 获取订单验证信息...")
    result = api_call('/api/mcd/get_order_validation_info', params={
        'phone': phone, 'store_code': store_code, 'be_code': be_code,
        'order_type': 1, 'cart_type': 1,
    })
    if not result.get('success'):
        print(f"❌ 获取订单验证信息失败: {result.get('message')}")
        sys.exit(1)
    validation_data = result.get('data') or {}
    confirm_info = validation_data.get('confirmInfo') or {}
    price_info = confirm_info.get('productPriceInfo') or {}
    product_status_list = (validation_data.get('validation') or {}).get('productStatusList') or []
    if product_status_list:
        print("\n订单商品列表:")
        for idx, pdata in enumerate(product_status_list, 1):
            print(f"  {idx}. {pdata.get('name', '')} x{pdata.get('quantity', 1)}")
    total_amount = float(price_info.get('totalAmount') or 0)
    real_total_amount = float(price_info.get('realTotalAmount') or 0)
    discount_amount = float(price_info.get('discountAmount') or 0)
    coupon_info = price_info.get('couponInfo') or {}
    product_coupon_info = price_info.get('productCouponInfo') or {}
    used_count = product_coupon_info.get('usedCount', coupon_info.get('usedCount', 0))
    used_discount = product_coupon_info.get('usedDiscountAmount', coupon_info.get('usedDiscountAmount', '0'))
    print(f"\n原价: ¥{total_amount:.2f}")
    print(f"优惠: ¥{discount_amount:.2f} (券 usedCount={used_count}, usedDiscountAmount={used_discount})")
    print(f"实付: ¥{real_total_amount:.2f}")
    if not used_count:
        print("⚠️  校验信息显示券未生效（usedCount=0）")

    # 就餐方式
    eat_type_options = ((confirm_info.get('storePickUpInfo') or {}).get('eatTypeOptions') or [])
    eat_type_code = 'eat-in'
    if eat_type_options:
        print("\n就餐方式:")
        for idx, option in enumerate(eat_type_options, 1):
            flag = ' (默认)' if option.get('selected') else ''
            print(f"  {idx}. {option.get('text')} - {option.get('subText')}{flag}")
        default_idx = next((i for i, o in enumerate(eat_type_options, 1) if o.get('selected')), 1)
        eat_idx = input(f"\n请选择就餐方式 (1-{len(eat_type_options)}, 回车默认 {default_idx}): ").strip() or str(default_idx)
        if eat_idx.isdigit() and 1 <= int(eat_idx) <= len(eat_type_options):
            eat_type_code = eat_type_options[int(eat_idx) - 1].get('code', 'eat-in')
        else:
            eat_type_code = eat_type_options[default_idx - 1].get('code', 'eat-in')
            print("⚠️  无效选择，使用默认")
        print(f"已选就餐方式: {eat_type_code}")

    confirm = input("\n是否继续提交订单? (y/n): ").strip().lower()
    if confirm != 'y':
        print("❌ 已取消")
        sys.exit(0)

    # 7. 门店信息
    print("\n[步骤 7] 获取门店信息...")
    result = api_call('/api/mcd/get_nearest_store_info', params={
        'phone': phone, 'store_code': store_code,
        'latitude': latitude, 'longitude': longitude, 'be_code': be_code,
    })
    if not result.get('success'):
        print(f"❌ 获取门店信息失败: {result.get('message')}")
        sys.exit(1)
    store_data = result.get('data') or {}
    nearest_store_info = store_data.get('nearestStoreInfo') or {}
    print(f"✅ 门店: {nearest_store_info.get('storeName', store_name)}")
    if store_data.get('text'):
        print(f"提示: {store_data.get('text')}")
    confirm = input("\n是否确认门店? (y/n): ").strip().lower()
    if confirm != 'y':
        print("❌ 已取消")
        sys.exit(0)

    # 8. 保存订单数据
    cart_product_list = price_info.get('cartProductList') or []
    if not cart_product_list:
        print("❌ 订单验证信息中未获取到商品数据")
        sys.exit(1)
    card_list = ((price_info.get('rightCardInfo') or {}).get('cardList') or [])
    menu_card_list = [{
        'menuCardType': 0,
        'menuMembershipCode': card.get('menuMembershipCode', ''),
        'menuMembershipSpecId': card.get('menuMembershipSpecId', ''),
        'productCode': card.get('productCode', ''),
    } for card in card_list]
    real_total_str = str(price_info.get('realTotalAmount', '0'))
    order_data = {
        'phone': phone,
        'storeCode': store_code,
        'storeName': store_name,
        'beCode': be_code,
        'cartItems': cart_product_list,
        'menuCardList': menu_card_list,
        'beType': '1',
        'orderType': '1',
        'eatTypeCode': eat_type_code,
        'tablewareCode': 'no',
        'pinId': '',
        'latitude': latitude,
        'longitude': longitude,
        'realTotalAmount': real_total_str,
    }
    with open(ORDER_GOODS_FILE, 'w', encoding='utf-8') as f:
        json.dump(order_data, f, ensure_ascii=False, indent=2)
    print(f"\n✅ 订单数据已保存到: {ORDER_GOODS_FILE}")

    # 8.5 促销信息（真机结算链路：validationinfo -> promotion -> orders）
    print("\n[步骤 8] 获取订单促销信息...")
    result = api_call('/api/mcd/get_order_promotion_info', method='POST', data={
        'phone': phone, 'store_code': store_code, 'cart_items': cart_product_list,
        'menu_card_list': menu_card_list, 'real_total_amount': real_total_str,
        'be_type': '1', 'order_type': '1', 'eat_type_code': eat_type_code,
        'tableware_code': 'no', 'pin_id': '',
    })
    print(f"{'✅' if result.get('success') else '⚠️ '} {result.get('message', '')}")

    # 9. 提交订单
    print("\n[步骤 9] 提交订单...")
    result = api_call('/api/mcd/submit_order', method='POST', data={
        'phone': phone, 'store_code': store_code,
        'cart_items': cart_product_list, 'menu_card_list': menu_card_list,
        'real_total_amount': real_total_str,
        'be_type': '1', 'order_type': '1', 'eat_type_code': eat_type_code,
        'tableware_code': 'no', 'pin_id': '',
        'latitude': latitude, 'longitude': longitude,
    })
    if not result.get('success'):
        print(f"❌ 提交订单失败: {result.get('message')}")
        if result.get('data'):
            print(f"   data: {json.dumps(result.get('data'), ensure_ascii=False)[:800]}")
        sys.exit(1)
    order_result = result.get('data') or {}
    order_id = order_result.get('orderId', '')
    pay_id = order_result.get('payId', '')
    print(f"✅ {result.get('message', '提交成功')}")
    print(f"订单ID: {order_id}")
    print(f"支付ID: {pay_id}")
    if order_id and pay_id:
        payment_info = {
            'orderId': order_id,
            'payId': pay_id,
            'realTotalAmount': real_total_str,
            'storeName': store_name,
            'timestamp': datetime.now().isoformat(),
        }
        with open(PAY_INFO_FILE, 'w', encoding='utf-8') as f:
            json.dump(payment_info, f, ensure_ascii=False, indent=2)
        print(f"✅ 支付信息已保存到: {PAY_INFO_FILE}")
        print("\n如需继续支付: python run_api_client.py payment old")
    print("=" * 60)


def main():
    if len(sys.argv) < 2:
        print("用法:")
        print("  python run_api_client.py store   - 选择店铺")
        print("  python run_api_client.py order   - 下单流程")
        print("  python run_api_client.py payment - 支付流程（提交订单并保存支付信息）")
        print("  python run_api_client.py payment old - 使用已保存的订单ID和支付ID")
        print("  python run_api_client.py mcgold  - 开通麦金卡（选套餐→开通→支付宝支付数据）")
        print("  python run_api_client.py coupon - 领券流程（首页选活动→自动解析pageId→查可领券→领取→查券包）")
        print("  python run_api_client.py coupon_order - 用券下单流程（选券→券适用商品→用券加购→校验→提交订单）")
        sys.exit(1)

    mode = sys.argv[1]

    if mode == 'store':
        store_flow()
    elif mode == 'order':
        order_flow()
    elif mode == 'payment':
        arg2 = sys.argv[2] if len(sys.argv) > 2 else ''
        payment_flow(arg2=arg2)
    elif mode == 'mcgold':
        mcgold_flow()
    elif mode == 'coupon':
        coupon_flow()
    elif mode == 'coupon_order':
        coupon_order_flow()
    else:
        print(f"❌ 未知模式: {mode}")
        print("支持的模式: store, order, payment, mcgold, coupon, coupon_order")
        sys.exit(1)


if __name__ == '__main__':
    main()
    # result = api_call('/api/login/session_refresh', params={'phone': '18019701277', **_extra_params()})
    # print(result)
