import os
import platform
import socket
import time
import redis

CODE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.expanduser('~/datas/mcd')
os.makedirs(DATA_DIR, exist_ok=True)
LOG_DIR = os.path.expanduser('~/logs')
os.makedirs(LOG_DIR, exist_ok=True)

REDIS_SET_URL = dict(
    host='db.selfmediaai.cn',
    port=26379,
    db=0,
    password='123.456.',
)

# ========== 全局代理开关 ==========

# 本机开发=True / 线上服务器=False（按 hostname 判定，沿用项目惯例）
IS_LOCAL = 'houjie-' in socket.gethostname()
# 本机(住宅IP)直连不走代理，线上服务器走白名单住宅代理（按 hostname 判定；要强制开关直接改这行）
USE_PROXY = not IS_LOCAL

# 代理模式（USE_PROXY=True 时生效）：
#   'static_after_login' = 登录成功后绑定静态代理，之后所有请求走静态（原逻辑）
#   'always_short'       = 全程短效代理，不绑静态；/api/login/send_code 每次换新代理，
#                          其他接口用指定城市(city 参数)的复用代理(短效池轮巡)
PROXY_MODE = 'always_short'

# 代理探活（2026-11-23）：取到代理后先发一个轻量请求验连通性，坏的立刻换新重取。
# 起因：神龙短效代理实测约 25% 是坏端口（连不上/5 秒超时），注册时一撞上就报
# 「token激活失败:代理连接失败」，白烧一个手机号；下单也会撞，只是有换号/换代理兜底。
# 探活目标用麦当劳网关（无签名返回 403 也算通——能收到响应就证明隧道可用）。
PROXY_PROBE_ENABLED = (os.getenv('MCD_PROXY_PROBE', '1').strip() not in ('0', 'false', 'False'))
PROXY_PROBE_TIMEOUT = float(os.getenv('MCD_PROXY_PROBE_TIMEOUT', '4'))
# 同一个代理最多试几次（2026-11-23 实测：刚分配的神龙节点头一两次会连不上，1 秒后就正常）
PROXY_PROBE_RETRIES = int(os.getenv('MCD_PROXY_PROBE_RETRIES', '2'))
PROXY_PROBE_MAX = int(os.getenv('MCD_PROXY_PROBE_MAX', '3'))   # 最多取几次代理
PROXY_PROBE_URL = 'https://api2.mcd.cn/bff/common/normal/config'

# 出口 IP 主动探测（2026-12-17）：神龙接口只回 ip:port、站大爷 type=1 也只回明文，
# 这类渠道的"目标站看到的出口"只能探一次 echo 站拿到；在 _probe_proxy 探活通过后顺带做。
# 全部异常吞掉、失败不影响探活结果，只记日志；MCD_PROXY_EXIT_PROBE=0 可整体关闭。
PROXY_EXIT_PROBE_ENABLED = (os.getenv('MCD_PROXY_EXIT_PROBE', '1').strip() not in ('0', 'false', 'False'))
PROXY_EXIT_PROBE_TIMEOUT = float(os.getenv('MCD_PROXY_EXIT_PROBE_TIMEOUT', '3'))
PROXY_EXIT_PROBE_URLS = ('http://ip.3322.net/', 'http://myip.ipip.net/')

# 浏览器(自动化过滑块)代理认证方式：
#   True  = 动态 Chrome 扩展带账号密码(支持需认证的代理)
#   False = 白名单(浏览器只用 IP:端口，代理侧按 IP 放行)
# 注意：requests(发码/业务请求)始终用完整账密代理，不受此开关影响。
PROXY_BROWSER_AUTH = True


def make_redis(**overrides):
    """统一的 Redis 客户端：慢/抖动时快速失败+重试+keepalive，别再卡 60 秒。
    兼容 redis-py 3.2.1(本地) 与 5.0.1(线上)。
    测试可用环境变量覆盖到本地 Redis：MCD_REDIS_HOST=127.0.0.1 [MCD_REDIS_PORT/DB/PASSWORD]。"""
    if os.environ.get('MCD_REDIS_HOST'):
        host = os.environ['MCD_REDIS_HOST']
        port = int(os.environ.get('MCD_REDIS_PORT', 6379))
        db = int(os.environ.get('MCD_REDIS_DB', 0))
        password = os.environ.get('MCD_REDIS_PASSWORD') or None  # 本地一般无密码
    else:
        host, port = REDIS_SET_URL['host'], REDIS_SET_URL['port']
        db, password = REDIS_SET_URL['db'], REDIS_SET_URL['password']
    kw = dict(
        host=host, port=port, db=db, password=password,
        decode_responses=True,
        socket_connect_timeout=15,   # 连接超时
        socket_timeout=25,          # 读写超时(别用系统默认~60s)
        socket_keepalive=True,
        retry_on_timeout=True,      # 超时自动重试一次
    )
    kw.update(overrides)
    if IS_LOCAL:
        print(f'{time.strftime("%Y-%m-%d %H:%M:%S")}, Redis配置:{kw}', flush=True)
    try:
        return redis.Redis(health_check_interval=30, **kw)  # 用前 PING 探活，剔除死连接(redis>=3.3)
    except TypeError:
        return redis.Redis(**kw)  # 旧版(3.2.1)无 health_check_interval

# ========== 验证码(滑块)登录 worker 配置 ==========

CAPTCHA_LOGIN_CONFIG = {
    'queue_key': 'mcd:captcha:login_queue',          # worker BLPOP 的登录队列
    'freezing_key': 'mcd:captcha:freezing:{phone}',  # 账号冻结标志
    'status_key': 'mcd:captcha:status:{phone}',      # 发码状态 JSON
    'freeze_ttl': 15 * 60,                            # 冻结兜底上限(秒)
    'status_ttl': 15 * 60,                            # 状态窗口(秒)，与冻结对齐
    'poll_interval': 10,                              # run_api_client 轮询间隔(秒)——Redis 慢，放长
    'poll_timeout': 15 * 60,                          # run_api_client 轮询上限(秒)

    # 心跳(防"冻结了但 worker 没在跑")——Redis 慢，间隔/TTL 放长，减少读写频次
    'worker_alive_key': 'mcd:captcha:worker_alive',   # 全局：worker 进程活着(TTL 内)
    'worker_alive_ttl': 30,                           # 全局心跳 TTL(秒)
    'processing_key': 'mcd:captcha:processing:{phone}',  # 按手机号：该账号登录正在进行/排队
    'processing_ttl': 120,                            # 单账号处理心跳 TTL(秒，够一次过滑块)
    'blpop_timeout': 10,                              # worker BLPOP 超时(秒)，兼顾刷心跳频次与空闲时的 Redis 压力
    'beat_min_interval': 5,                           # beat 节流：两次心跳写最小间隔(秒)

    # 麦金卡开通(电商下单)异步任务：与登录共用同一队列(queue_key)+同一 worker，按 payload.type 分发。
    'mcgold_status_key': 'mcd:captcha:mcgold:status:{phone}',  # 开通状态 JSON(queued/processing/done/failed + orderId/payId)
    'mcgold_status_ttl': 15 * 60,                     # 开通状态窗口(秒)
}

# ========== 代理配置 ==========

# 请求超时时间（秒）
PROXY_REQUEST_TIMEOUT = 15

# 代理失败容错配置
PROXY_FAILURE_CONFIG = {
    # 加入观察期的失败次数阈值
    'observation_threshold': 3,

    # 观察期内直接永久换绑的失败次数阈值
    'permanent_switch_threshold': 10,

    # 观察期时长（秒）- 5分钟
    'observation_period': 5 * 60,

    # 失败计数时间窗口（秒）- 10分钟
    # 超过此时间的失败记录会被清除
    'failure_window': 10 * 60,
}

# 代理健康检查配置
PROXY_HEALTH_CHECK_CONFIG = {
    # 全量健康检查间隔（秒）- 12小时
    'full_check_interval': 12 * 3600,

    # 观察期检查间隔（秒）- 5分钟
    'observation_check_interval': 5 * 60,

    # 健康检查超时时间（秒）
    'health_check_timeout': 10,

    # 健康检查缓存TTL（秒）- 避免短时间重复检查同一代理
    'health_check_cache_ttl': 30,

    # 健康检查批次大小（避免瞬间大量请求）
    'batch_size': 10,

    # 批次间隔（秒）
    'batch_delay': 6,
}

# 代理池配置
PROXY_POOL_CONFIG = {
    # 代理状态标记
    'status': {
        'active': 'active',      # 正常可用
        'slow': 'slow',          # 响应慢但可用
        'observation': 'observation',  # 观察期
        'failed': 'failed',      # 失效
        'disabled': 'disabled',  # 手动禁用
    },

    # 响应时间阈值（秒）
    'slow_threshold': 3.0,  # 超过3秒标记为slow

    # 连续失败多少次标记为failed
    'max_fail_count': 5,

    # 单个代理最大账号负载
    'max_accounts_per_proxy': 10,

    # Redis Key 前缀
    'redis_prefix': 'mcd:proxy',
}

# 账号代理绑定配置
ACCOUNT_PROXY_BINDING_CONFIG = {
    # Redis Key
    'redis_key': 'mcd:account_proxy_binding',

    # 绑定关系过期时间（秒）- 0表示永不过期
    'binding_ttl': 0,

    # 负载均衡策略
    'balance_strategy': 'least_bound',  # least_bound: 绑定账号数最少优先
                                        # round_robin: 轮询
                                        # random: 随机
}

# ========== 数美设备身份池配置 ==========
# 设备 = 一套自洽假设备指纹经 app 注册得到的独立 smid(d="B"+smid)。
# 空闲队列用 List 保证"先生成先取"(FIFO);每设备全部参数用 Hash 存,取用不删除只标记账号。
DEVICE_POOL_CONFIG = {
    'free_key': 'mcd:device:free',                  # List: 空闲设备 id 队列(RPUSH 入队, LPOP 领用=FIFO)
    'info_key': 'mcd:device:info',                  # Hash: field=设备id, value=该设备全部参数JSON(单 key,避免 key 膨胀)
    'account_key': 'mcd:device:account:{account}',  # List: 账号领用过的设备 id(一账号可多设备)
    'index_key': 'mcd:device:index',                # Set: 已有 smid(生成时查重,避免重复设备)
    'min_free': 20,                                 # 最小空闲设备数,低于则补足
    'build_batch_cap': 6,                          # 单轮补池上限(防一次造太多/触发风控)
    'check_interval': 15 * 60,                      # 巡检补池间隔(秒)
    'build_mode': 'local',                          # 'frida'=真机frida造 / 'local'=本地纯HTTP造(mcd_shumei_d+注册接口,不要真机)
}

# ========== 神龙短效代理配置 ==========
# 短效代理(提一次用~3分钟就失效,实测上海176s/大连181s),区别于手动 add_proxy 的长效代理。
# 提取接口: http://api.shenlongip.com/ip?key=..&protocol=1&mr=1&pattern=txt&count=1&area=310000&sign=..
#   area=国标6位行政区划码; mr=去重; pattern=txt/json; sign=账户签名(实测不绑area,一个sign通用所有城市)

SHENLONG_EXTRACT_URL = 'http://api.shenlongip.com/ip'

# 多个提取 key: 轮换使用分摊单 key 频率限制,每个 key 配自己的 sign。
SHENLONG_KEYS = [
    {'key': 'nplj5hbg', 'sign': '55cd7d441a3dfaf7498e0ff5d6995037'},
]

# 固定参数(key/sign 由 utils 轮换注入,不放这里)
SHENLONG_EXTRACT_PARAMS = {
    'protocol': 1,   # 1=HTTP/HTTPS
    'mr': 1,         # 去重
    'pattern': 'txt',
}

# 短效代理池(Redis)配置
SHORT_PROXY_CONFIG = {
    'pool_key': 'mcd:proxy:short:{city}',  # (旧,现 get_short_proxy 自行拼 mkt:prod:<商户>:proxy:pool:<源>:<地域>)
    'expire': 180,                         # 代理过期时间(秒);实际池 TTL = expire-20 = 160,与神龙短效(~3min)一致
    # 提取数量由 get_short_proxy(count=) 传参(默认1),不放配置
}

# 神龙支持的节点城市 -> 国标6位行政区划码
# 来源: shenlongip.com/resourceCenter/pptp 节点清单(约70城,此处精选常用的,可按需补全)。
# 注意: 深圳/北京/杭州/武汉等大城市神龙【无节点】,会自动取最近支持城市(见 utils.nearest_supported_city)。

# ---- 代理渠道地域参数映射（2026-11-26，用户确认渠道格式后新增）----
# 星宇（api.xingyuip.com）：province/city 用拼音；神龙（api.shenlongip.com）：area 用国标 city code。
# 注意：渠道通道/套餐须开通「地区定向」才会生效（2026-11-26 实测通道 1275 与神龙 ix5gqccw
# 在未开通状态下参数被忽略，返回全国随机池——星宇固定南京 218.93.x、神龙随机全国）。
# 拼音表：省 + 城市；code 表：城市国标码（省级取 GB 前四位）。
REGION_PINYIN = {
    # 省
    '北京': 'beijing', '上海': 'shanghai', '天津': 'tianjin', '重庆': 'chongqing',
    '广东': 'guangdong', '江苏': 'jiangsu', '浙江': 'zhejiang', '山东': 'shandong',
    '福建': 'fujian', '广西': 'guangxi', '湖北': 'hubei', '湖南': 'hunan',
    '河北': 'hebei', '辽宁': 'liaoning', '四川': 'sichuan', '云南': 'yunnan',
    '吉林': 'jilin', '安徽': 'anhui', '内蒙古': 'neimenggu', '宁夏': 'ningxia',
    '河南': 'henan', '江西': 'jiangxi', '山西': 'shanxi', '陕西': 'shaanxi',
    '甘肃': 'gansu', '贵州': 'guizhou', '海南': 'hainan', '青海': 'qinghai',
    '西藏': 'xizang', '新疆': 'xinjiang', '黑龙江': 'heilongjiang',
    # 市（业务覆盖）
    '广州': 'guangzhou', '韶关': 'shaoguan', '深圳': 'shenzhen', '珠海': 'zhuhai',
    '汕头': 'shantou', '佛山': 'foshan', '江门': 'jiangmen', '湛江': 'zhanjiang',
    '茂名': 'maoming', '肇庆': 'zhaoqing', '惠州': 'huizhou', '梅州': 'meizhou',
    '汕尾': 'shanwei', '河源': 'heyuan', '阳江': 'yangjiang', '清远': 'qingyuan',
    '东莞': 'dongguan', '中山': 'zhongshan', '潮州': 'chaozhou', '揭阳': 'jieyang',
    '云浮': 'yunfu',
    '南京': 'nanjing', '苏州': 'suzhou', '无锡': 'wuxi', '南通': 'nantong',
    '宁波': 'ningbo', '嘉兴': 'jiaxing', '绍兴': 'shaoxing', '济南': 'jinan',
    '烟台': 'yantai', '桂林': 'guilin', '厦门': 'xiamen', '福州': 'fuzhou',
    '泉州': 'quanzhou', '石家庄': 'shijiazhuang', '唐山': 'tangshan',
    '廊坊': 'langfang', '秦皇岛': 'qinhuangdao', '大连': 'dalian',
    '鞍山': 'anshan', '锦州': 'jinzhou', '襄阳': 'xiangyang', '咸宁': 'xianning',
    '益阳': 'yiyang', '郴州': 'chenzhou', '成都': 'chengdu', '绵阳': 'mianyang',
}
REGION_CODE = {
    '北京': '110000', '上海': '310000', '天津': '120000', '重庆': '500000',
    '广东': '440000', '江苏': '320000', '浙江': '330000', '山东': '370000',
    '福建': '350000', '广西': '450000', '湖北': '420000', '湖南': '430000',
    '河北': '130000', '辽宁': '210000', '四川': '510000', '云南': '530000',
    '吉林': '220000', '安徽': '340000', '内蒙古': '150000', '宁夏': '640000',
    '河南': '410000', '江西': '360000', '山西': '140000', '陕西': '610000',
    '甘肃': '620000', '贵州': '520000', '海南': '460000', '青海': '630000',
    '西藏': '540000', '新疆': '650000', '黑龙江': '230000',
    '广州': '440100', '韶关': '440200', '深圳': '440300', '珠海': '440400',
    '汕头': '440500', '佛山': '440600', '江门': '440700', '湛江': '440800',
    '茂名': '440900', '肇庆': '441200', '惠州': '441300', '梅州': '441400',
    '汕尾': '441500', '河源': '441600', '阳江': '441700', '清远': '441800',
    '东莞': '441900', '中山': '442000', '潮州': '445100', '揭阳': '445200',
    '云浮': '445300',
    '南京': '320100', '苏州': '320500', '无锡': '320200', '南通': '320600',
    '宁波': '330200', '嘉兴': '330400', '绍兴': '330600', '济南': '370100',
    '烟台': '370600', '桂林': '450300', '厦门': '350200', '福州': '350100',
    '泉州': '350500', '石家庄': '130100', '唐山': '130200', '廊坊': '131000',
    '秦皇岛': '130300', '大连': '210200', '鞍山': '210300', '锦州': '210700',
    '襄阳': '420600', '咸宁': '421200', '益阳': '430900', '郴州': '431000',
    '成都': '510100', '绵阳': '510700',
}

SHENLONG_SUPPORTED = {
    # 华东
    '上海': '310000', '南京': '320100', '苏州': '320500', '无锡': '320200', '南通': '320600',
    '宁波': '330200', '嘉兴': '330400', '绍兴': '330600', '济南': '370100', '烟台': '370600',
    # 华南
    '广州': '440100', '珠海': '440400', '桂林': '450300',
    '厦门': '350200', '福州': '350100', '泉州': '350500',
    # 华北
    '石家庄': '130100', '唐山': '130200', '廊坊': '131000', '秦皇岛': '130300',
    # 东北
    '大连': '210200', '鞍山': '210300', '锦州': '210700',
    # 华中
    '襄阳': '420600', '咸宁': '421200', '益阳': '430900', '郴州': '431000',
    # 西南
    '成都': '510100', '绵阳': '510700', '重庆': '500000',
    # 海南
    '三亚': '460200',
}

# 城市经纬度(lng, lat) —— 用于"目标城市不支持时取最近支持城市"的距离估算。
# 含支持城市 + 常见不支持大城市(北京/深圳等),市中心近似值即可。
CITY_GEO = {
    # —— 支持城市 ——
    '上海': (121.47, 31.23), '南京': (118.80, 32.06), '苏州': (120.62, 31.32),
    '无锡': (120.30, 31.57), '南通': (120.86, 31.98), '宁波': (121.55, 29.88),
    '嘉兴': (120.76, 30.75), '绍兴': (120.58, 30.03), '济南': (117.00, 36.65),
    '烟台': (121.39, 37.54), '广州': (113.26, 23.13), '珠海': (113.55, 22.27),
    '桂林': (110.29, 25.27), '厦门': (118.09, 24.48), '福州': (119.30, 26.08),
    '泉州': (118.68, 24.87), '石家庄': (114.51, 38.04), '唐山': (118.18, 39.63),
    '廊坊': (116.70, 39.52), '秦皇岛': (119.60, 39.94), '大连': (121.62, 38.92),
    '鞍山': (122.99, 41.11), '锦州': (121.13, 41.10), '襄阳': (112.14, 32.04),
    '咸宁': (114.32, 29.84), '益阳': (112.36, 28.55), '郴州': (113.01, 25.77),
    '成都': (104.07, 30.57), '绵阳': (104.68, 31.47), '重庆': (106.55, 29.56),
    '三亚': (109.51, 18.25),
    # —— 常见不支持大城市(供最近邻定位) ——
    '北京': (116.40, 39.90), '深圳': (114.06, 22.55), '天津': (117.20, 39.13),
    '杭州': (120.15, 30.28), '武汉': (114.30, 30.59), '西安': (108.94, 34.34),
    '郑州': (113.62, 34.75), '长沙': (112.94, 28.23), '青岛': (120.38, 36.07),
    '沈阳': (123.43, 41.80), '哈尔滨': (126.53, 45.80), '长春': (125.32, 43.82),
    '昆明': (102.83, 24.88), '南宁': (108.37, 22.82), '合肥': (117.23, 31.82),
    '南昌': (115.86, 28.68), '太原': (112.55, 37.87), '贵阳': (106.63, 26.65),
    '兰州': (103.84, 36.06), '海口': (110.33, 20.03),
}

# 城市 -> 省份(用于凭证迁移时按 city 补全 province;覆盖神龙支持城市 + 常见大城市)。
# 省份用简称(与下单/发码传参习惯一致);未命中返回 ''(由调用方处理)。
CITY_PROVINCE = {
    # 直辖市
    '上海': '上海', '北京': '北京', '天津': '天津', '重庆': '重庆',
    # 江苏
    '南京': '江苏', '苏州': '江苏', '无锡': '江苏', '南通': '江苏',
    # 浙江
    '宁波': '浙江', '嘉兴': '浙江', '绍兴': '浙江', '杭州': '浙江',
    # 山东
    '济南': '山东', '烟台': '山东', '青岛': '山东',
    # 广东
    '广州': '广东', '珠海': '广东', '深圳': '广东',
    # 广西
    '桂林': '广西', '南宁': '广西',
    # 福建
    '厦门': '福建', '福州': '福建', '泉州': '福建',
    # 河北
    '石家庄': '河北', '唐山': '河北', '廊坊': '河北', '秦皇岛': '河北',
    # 辽宁
    '大连': '辽宁', '鞍山': '辽宁', '锦州': '辽宁', '沈阳': '辽宁',
    # 湖北
    '襄阳': '湖北', '咸宁': '湖北', '武汉': '湖北',
    # 湖南
    '益阳': '湖南', '郴州': '湖南', '长沙': '湖南',
    # 四川
    '成都': '四川', '绵阳': '四川',
    # 海南
    '三亚': '海南', '海口': '海南',
    # 其它常见
    '西安': '陕西', '郑州': '河南', '哈尔滨': '黑龙江', '长春': '吉林',
    '昆明': '云南', '合肥': '安徽', '南昌': '江西', '太原': '山西',
    '贵阳': '贵州', '兰州': '甘肃',
}

# ========== 商户 / 代理源 ==========
# mcd_server 新增 3 个参数的默认值：merchant_id(商户ID)、proxy_source(代理源)、province(省份,无默认,按需传)。
MERCHANT_ID_DEFAULT = '100001'       # 商户ID默认值(mcd_server 不传 merchant_id 时用它)
PROXY_SOURCE_DEFAULT = 'zdtps'       # 默认代理源(站大爷); 可传 proxy_source 覆盖(如 'shenlong')

# 业务 Redis key 模板(按商户隔离)。{merchant_id} 由调用方 format。
CREDENTIALS_KEY_TMPL = 'mkt:prod:{merchant_id}:credentials'  # 登录凭证 Hash(field=手机号)
PROXY_CONFIG_KEY_TMPL = 'mkt:prod:{merchant_id}:proxy'       # 代理源配置 Hash(field=源名, value=该源配置JSON)
# 账号固定代理 Hash(field=凭据 field(手机号/acc_编号), value=固定代理 URL)；空/无字段=默认短效代理
FIXED_PROXY_KEY_TMPL = 'mkt:prod:{merchant_id}:account:fixed_proxy'

# 代理源默认配置：value 形式统一为 {type, ...该源提取/鉴权字段}。
#   首次由 utils.seed_proxy_sources() 写入 Redis(PROXY_CONFIG_KEY_TMPL)；Redis 缺字段时也用作兜底。
#   新增代理源 = 这里加一项 + 在 utils 实现对应 _<type>_extract()。
PROXY_SOURCES_DEFAULT = {
    # 站大爷短效(纯生版): GetIP 提取 + www.zdopen.com 白名单。adr 传 "省,市"(逗号分隔关键词,代码按省+市→仅省回退)。
    # 此 schema 与线上 Redis(mkt:prod:100001:proxy / zdtps)一致,仅作 Redis 不可用时的兜底;utils._zdtps_conn 负责规整。
    'zdtps': {
        'v': 1, 'type': 'zdtps', 'name': '站大爷',
        'url': ('http://s205.zdtps.com:8080/GetIP/?inst_id=202610200944475892&akey=5996ef446b274762'
                '&count=1&adr=%E4%B8%8A%E6%B5%B7&dedup=0&timespan=3&type=1'),  # timespan=3 存活等级(1-5),与神龙~3min一致
        'whitelist': 'http://www.zdopen.com/ShortEdgeProxy/SetIpWhiteList/',
        'need_whitelist': True, 'format': 'txt',
        'params': {'akey': '5996ef446b274762', 'host': 's205.zdtps.com:8080',
                   'inst_id': '202610200944475892', 'path': '/GetIP/'},
    },
    # 讯客代理(星空代理 xkdaili.com，2026-12-09 接入)：apikey+sign 订单级鉴权（sign 不绑参数），
    # area 用国标【省级】码(440000=广东)，调用方出口 IP 自动加白（无需加白接口）。
    # 线上正常走平台后台写入的 Redis 配置，这里只作 Redis 不可用时的兜底。
    'xkdaili': {
        'v': 1, 'type': 'xkdaili', 'name': '讯客代理',
        'extract_url': 'http://api2.xkdaili.com/tools/XApi.ashx',
        'apikey': 'XK5B8ABD2D5129EEF256',
        'sign': '31b087ca5dc41afdee85cb22ff2e3444',
        'format': 'txt', 'split': '2',
        'params': {'apikey': 'XK5B8ABD2D5129EEF256', 'sign': '31b087ca5dc41afdee85cb22ff2e3444',
                   'host': 'api2.xkdaili.com', 'path': '/tools/XApi.ashx'},
    },
    # 神龙短效: 原逻辑(city->国标area码, sign 通用)。沿用上面 SHENLONG_* 常量。
    'shenlong': {
        'type': 'shenlong',
        'extract_url': SHENLONG_EXTRACT_URL,
        'keys': SHENLONG_KEYS,
        'params': dict(SHENLONG_EXTRACT_PARAMS),
    },
}

# 站大爷【历史实例】(只用于「IP 被旧实例占着」时自动解绑，别拿它当提取用)。
# 背景(2026-11-12)：站大爷同一个 IP 只允许绑定一个实例。94 是动态宽带 IP，每次重拨换 IP 后
#   ①新 IP 不在当前实例白名单 → 代理 407 → 所有下单报「代理连接失败」；
#   ②偶尔新 IP 早就被这些历史实例扣着 → AddWhiteIp 直接报「在其他实例(或其他用户)里有绑定」，
#     自动加白此时会失败，必须先从旧实例 Del 掉再 Add。
#   这里列的就是我们自己用过的旧实例(只放自己有权限的，别乱加别人的 inst_id)。
ZDTPS_LEGACY_INSTANCES = [
    {'inst_id': '202610200944475892', 'akey': '5996ef446b274762',
     'note': '2026-10-20 版实例，线上 Redis 已改用 202610242203382231，仅 config 兜底'},
]

# ===== 常驻固定 IP（所有代理白名单都会自动加白，只加不删）=====
# 2026-11-26 老板要求：我们自己的两个固定出口 IP 直接内置，新增/已有白名单配置
# 同步时无条件 ensure 进去，不用商户在后台手填 fixed_ips。
#   - 115.29.237.124  = 平台服务器（阿里云 connorguo.top）
#   - 192.144.156.74  = 过滑块的 captcha 机器（win 浏览器方案，保留兜底）
#   - 43.226.79.159   = 数美 HTTP 打码服务机器（2026-12-22）：它拿 ip= 传的代理去连数美，
#                       对 xingyu/zdtps 白名单制代理，此出口必须放行，否则 407 滑块过不了。
#                       神龙(100017)是 key 鉴权无需白名单，不受影响。
# 注意：只做「加」，任何情况下都不会删这些 IP。
GLOBAL_FIXED_IPS = ['115.29.237.124', '192.144.156.74', '103.107.191.173', '43.143.80.174', '43.226.79.159']  # 常驻出口，只加不删
# ===== D 值池（2026-12-15 老板定）=====
# 背景：D（数美设备指纹）实测「出生 30 秒内必挂 707053、90 秒后正常」，隔天还能用；
# 且与出生 IP 无关（南京造的 D 走天津出口照样过），只跟城市有关。
# 所以改成「造一批存池 → 90 秒后按城市领用 → 老的先用 → 5 天停用 7 天删」。
#
# 参数直接写这里（老板要求：不进环境变量，改完重启 worker/filler 即生效）。
DPOOL = {
    'min_age_sec': 90,      # 出生不满 90 秒不许出池（30s 实测必挂，90s 稳）
    'max_age_days': 5,      # 超过 5 天不再使用
    'purge_days': 7,        # 超过 7 天物理删除
    'claim_ttl_min': 10,    # 领了 10 分钟没回报 → 回 free（worker 崩了不卡池）
    'fail_dead': 2,         # 同一条 D 累计 2 次 707053 判死
    'fill_interval': 15,    # 补池轮询间隔（秒）
    'count_per_req': 5,     # 单次请求造几条（农场 count 参数）
    'max_req_per_round': 10,  # 一轮最多发几个请求（= 上限 50 条）
    'daily_cap': 10000,     # 每日造量上限
}

# 城市分档：A 档重点城市垫底多、B 档常规、其余城市不预造（直接吃全国兜底池）
DPOOL_TIERS = {
    'A': {'cities': ['深圳', '广州', '北京', '上海', '南京', '杭州', '成都', '重庆', '武汉', '苏州'],
          'floor': 60, 'max': 200},
    'B': {'cities': ['天津', '佛山', '东莞', '厦门', '青岛', '济南', '郑州', '长沙', '西安', '合肥',
                     '福州', '昆明', '南宁', '贵阳', '南昌', '沈阳', '大连', '石家庄', '太原', '长春', '哈尔滨'],
          'floor': 15, 'max': 60},
}

# 全国兜底池：任何城市领不到同城 D 都用它
DPOOL_FALLBACK = {'target': 1000}

# 补池器要调的账号平台接口（与 worker 一致：nginx /mkt_api 前缀 + 商户 client_token）
# 直接打本机 account-api（带路径密钥），不走 connorguo.top：平台上没有转发 dpool/* 路由（会 404）。
# token 是商户 100003 的 client_token（platform_merchants.client_token），换商户时改这里。
DPOOL_PLATFORM = {
    'base': 'http://127.0.0.1:5206/ZGGFtjBlo01LuiqxuWIZj8Us',
    'token': '2EIjOq9xFRZ8',
    'supply': '100003',
    'redis_host': 'db.selfmediaai.cn',
    'redis_port': 26379,
    'redis_pwd': '123.456.',
    'env': 'prod',
}

# 城市 → 省份（取代理时路由要省+市一起传，只传城市名匹配不到地域，2026-12-15 实测）
DPOOL_CITY_PROVINCE = {
    '深圳': '广东', '广州': '广东', '佛山': '广东', '东莞': '广东',
    '北京': '北京', '上海': '上海', '天津': '天津', '重庆': '重庆',
    '南京': '江苏', '苏州': '江苏', '杭州': '浙江', '成都': '四川', '武汉': '湖北',
    '厦门': '福建', '福州': '福建', '青岛': '山东', '济南': '山东',
    '郑州': '河南', '长沙': '湖南', '西安': '陕西', '合肥': '安徽',
    '昆明': '云南', '南宁': '广西', '贵阳': '贵州', '南昌': '江西',
    '沈阳': '辽宁', '大连': '辽宁', '石家庄': '河北', '太原': '山西',
    '长春': '吉林', '哈尔滨': '黑龙江',
}
