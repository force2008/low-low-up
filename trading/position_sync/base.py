# -*- coding: utf-8 -*-
"""
PositionSyncManager 基类模块

包含：
- 所有必要的 imports
- PositionSyncManager 类的 __init__ 方法
- 异步通知、交易日管理、持久化状态
- 所有 CTP 回调方法
"""

import json
import os
import threading
import time
from datetime import datetime
from typing import Dict, List, Optional, Tuple

from .constants import PRODUCT_TRADING_SESSIONS, DAY_3SEG
from config.trading_time_config import get_contracts_trading_status

# 把项目根目录加入路径，以便导入 ctp 模块
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in __import__('sys').path:
    __import__('sys').path.insert(0, PROJECT_ROOT)

from ctp.base_tdapi import CTdSpiBase, tdapi

# 行情 API 订阅提供者（交易 API 查不到行情时回退使用）
from .md_provider import MdQuoteProvider

# 飞书通知
from utils.feishu_notifier import FeishuNotifier


# ---------------------------------------------------------------------------
# OrderRef 账户标签（进程内唯一）
# ---------------------------------------------------------------------------
# CTP OrderRef 字段为 char[13]（含结尾 NUL），可用 12 字符：PSM(3)+标签(3)+序号(6)=12。
# 同一进程内多个目标账户各占一个 manager 实例、各自的 _order_ref_seq 都从 1 开始，
# 不区分前缀时 OrderRef 会跨账户碰撞（如 PSM000000001 同时出现在 yq02 / fy0228 的日志里），
# 造成排查混乱。这里为每个账户号分配一个进程内唯一、稳定、尽量可读的 3 字符标签。
_ORDER_REF_TAG_LOCK = threading.Lock()
_ORDER_REF_TAG_REGISTRY: Dict[str, str] = {}


def _make_account_order_ref_tag(user_id) -> str:
    """为账户号分配进程内唯一的 3 字符 OrderRef 标签（大写字母/数字）。

    取账户号去除非字母数字后的前 3 位作为可读缩写；若已被其它账户占用，则改用
    「2 位缩写 + 数字序号」消歧，保证同进程内不同账户的标签互不相同。
    """
    key = "".join(ch for ch in str(user_id or "") if ch.isalnum()).upper() or "NA"
    with _ORDER_REF_TAG_LOCK:
        cached = _ORDER_REF_TAG_REGISTRY.get(key)
        if cached:
            return cached
        used = set(_ORDER_REF_TAG_REGISTRY.values())
        tag = key[:3].ljust(3, "0")
        if tag in used:
            base2 = key[:2].ljust(2, "0")
            for i in range(1, 10):
                if f"{base2}{i}" not in used:
                    tag = f"{base2}{i}"
                    break
            else:
                for i in range(100, 1000):
                    if f"{i:03d}" not in used:
                        tag = f"{i:03d}"
                        break
        _ORDER_REF_TAG_REGISTRY[key] = tag
        return tag


class PositionSyncManagerBase(CTdSpiBase):
    """持仓同步管理器基类：包含初始化、持久化、CTP回调"""

    # CTP 报单状态码
    _OST_ALL_TRADED = tdapi.THOST_FTDC_OST_AllTraded          # '0' 全部成交
    _OST_PART_TRADED = tdapi.THOST_FTDC_OST_PartTradedQueueing  # '1' 部分成交还在队列
    _OST_NO_TRADE = tdapi.THOST_FTDC_OST_NoTradeQueueing      # '3' 未成交还在队列
    _OST_CANCELED = tdapi.THOST_FTDC_OST_Canceled             # '5' 已撤销

    def __init__(
        self,
        hold_std_path: str,
        main_contracts_path: str,
        conf=None,
        env_name: str = None,
        position_ratio: float = 1.0,
        exclude_products=None,
        exclude_contracts=None,
        allow_contract_level=None,
        deny_products=None,
        big_notional_exemption: float = 1_000_000,
        min_qty_hand=None,
        min_notional=None,
        random_delay_enabled: bool = False,
        random_delay_max_ms: int = 3000,
        main_by_product_path: str = None,
        # ---- 跟单 passive 模式（专为套利跟单账户设计）----
        # passive_mode=False(默认)：开仓/普通调仓平仓 全部用 aggressive 主动吃单（尽快成交），撤单重挂按30秒原逻辑
        # passive_mode=True：        开仓/普通调仓平仓 用 passive 排队价（挂买一/卖一排队，不主动吃）；
        #                            挂单后 passive_wait_seconds 内（默认 5分钟=300s）即使价格变化也不撤单重挂，
        #                            超过仍未成交 -> 撤单 -> 以「向对手价方向进 1 tick」的新价重新排队挂，逐档咬盘口；
        #                            exclude 退出平仓 / ratio==0 的全仓清仓 不受 passive 影响，仍按各自策略走。
        passive_mode: bool = False,
        passive_wait_seconds: int = 300,
        # ---- passive「弱队改吃单」阈值（仅 passive_mode=True 时生效）----
        # passive 排队单提交/超时重挂前预判成交前景，命中任一即放弃排队、改用对价吃单：
        #   passive_queue_max：该价位盘口排队量（手）>= 此值 → 改吃单（默认 1000；<=0 关闭该规则）
        #   passive_time_max ：预估成交时间 = 排队量 ÷ 成交速率（手/秒）> 此值 → 改吃单（默认 30 秒；<=0 关闭）
        # 成交速率来自行情累计成交量的滚动窗口（拿不到时只应用排队量硬阈值）。
        passive_queue_max: float = 1000,
        passive_time_max: float = 30.0,
        # ---- 期权跟单开关（默认 False=屏蔽源账户的期权持仓，不跟单）----
        # False：源账户的期权持仓既不跟开、也不参与实际持仓对齐（完全交给用户手工管理）；
        # True ：目标账户配置 allowOption=1 时打开，按普通合约一样跟单期权。
        allow_option: bool = False,
        # ---- 跳过交易时段检查（7x24/simu/--force/--skip-time-check 模式下为 True）----
        # 为 True 时：_do_sync 和 _check_position_diff 不再调用 get_contracts_trading_status 过滤，
        # 非开盘时间（周末/节假日/夜间非连续交易段）也能正常对齐和提交委托，专供测试/仿真环境使用。
        skip_trading_time_check: bool = False,
        # ---- 源账户标识（用于「只跟新增」基准文件名 hold-baseline-{源账户}.json）----
        source_account: str = None,
        # ---- 只跟新增（默认 False=照抄源账户全部持仓）----
        # True：首次启用时自动把源账户当时持仓记为基准并持久化，之后只跟「超出基准的增量」，
        #       源账户之前的历史老仓不跟；目标账户已镜像的老仓会被判为超额并按限价平掉。
        #       重置：删除对应基准文件即可（见下方 follow_new_only_per_target）。
        follow_new_only: bool = False,
        # ---- 【只跟新增】基准粒度 ----
        # False(默认)：hold-baseline-{源账户}.json —— 按源账户共享，其下所有目标账户共用同一基准；
        # True ：hold-baseline-{源账户}__{目标账户}.json —— 每个目标账户各自一份基准，
        #        新接入的目标账户从「自己首轮」起算，不受同源其它账户的基准快照影响。
        follow_new_only_per_target: bool = False,
        # ---- 【套利不跟单】开关 ----
        # False(默认)：命中已识别套利对子两腿时，豁免「非主流通合约」过滤并正常跟单（保持原行为）；
        # True ：命中已识别套利对子两腿时，不跟单 —— 目标持仓剔除这两腿；目标账户若已持老仓，
        #        会被判为「超额」走正常平仓分支平掉，之后永不再跟。
        arb_no_follow: bool = False,
        # ---- 目标账户号（仅 follow_new_only_per_target=True 时用于拼接基准文件名）----
        target_user_id: str = None,
        # ---- 日志记录器（可选）----
        # 必须在构造阶段就注入，否则 CTP 登录（super().__init__ 里的 TD 握手 + 后续 MD 登录）
        # 期间的输出只会写 stdout；定时任务无控制台时会全部丢失，导致「进程启动后静默消亡」无从排查。
        logger=None,
    ):
        # 尽早绑定 logger：super().__init__() 会阻塞式完成 TD 登录，其间的 print 都要能落日志
        self._logger = logger

        # ratio/ration 支持：正数跟单 / 0 清仓 / 负数对冲（任意实数合法，仅 NaN/inf 才报错）
        if position_ratio != position_ratio or position_ratio in (float("inf"), float("-inf")):
            raise ValueError(f"position_ratio 必须是有限实数，当前值: {position_ratio}")
        self._position_ratio = float(position_ratio)

        # 排除品种集合（全大写）：合约代码以前缀命中就不再参与目标持仓/实际持仓比对
        # 用法：exclude_products = {"SC", "FG"} —— 对应合约 SC2501、FG501 等都被忽略
        # 目的：当目标账户不对某些品种跟实时，既不把 hold-std 里的这些仓位当目标开仓，
        #       也不把 CTP 端已有的这些老持仓当"超额"触发强制平仓（用户自己手动管理）。
        def _norm(x):
            return str(x).strip().upper() if x is not None and str(x).strip() else None

        self._exclude_products: set = set()
        if exclude_products:
            normalized = [_norm(x) for x in exclude_products if _norm(x)]
            if normalized:
                self._exclude_products = set(normalized)

        # 排除合约集合（全大写，精确合约代码）：双双跳过 —— 既不跟开、也不比对。
        # 用法：exclude_contracts = {"AO2702", "SH2702"} —— 只有这两个合约被忽略，
        #      同品种的其它月份合约（AO2703 等）不受影响。
        # 场景：近期合约会限仓（临近交割月有持仓限额），按品种 exclude 会误伤同品种远月，
        #       因此支持按「具体合约」精确屏蔽。
        # 【关键】与 exclude 品种不同：excludeContracts 命中的实际老仓也**完全跳过**，
        #       不会被当成「超额」触发自动平仓（交用户手工管理）；而 exclude 品种老仓会被自动平掉。
        self._exclude_contracts: set = set()
        if exclude_contracts:
            normalized_c = [_norm(x) for x in exclude_contracts if _norm(x)]
            if normalized_c:
                self._exclude_contracts = set(normalized_c)

        # ---- 新增：反探单配置 ----
        # 1) allow_contract_level：只跟单的合约级别（main/main2/main3），默认 {"main","main2"}
        if allow_contract_level:
            pieces = {str(x).strip().lower() for x in allow_contract_level if str(x).strip()}
            valid = pieces & {"main", "main2", "main3", "main4"}
            self._allow_contract_level = valid if valid else {"main", "main2"}
        else:
            self._allow_contract_level = {"main", "main2"}

        # 2) deny_products：追加冷门品种黑名单（叠加默认全局 WR/FB/BB… 已由调用方合并后传入）
        self._deny_products: set = set()
        if deny_products:
            self._deny_products = {_norm(x) for x in deny_products if _norm(x)}

        # 3) big_notional_exemption：大单豁免（非主流通合约但成交额 >= 阈值仍放行）
        try:
            self._big_notional_exemption: float = float(big_notional_exemption)
        except (TypeError, ValueError):
            self._big_notional_exemption = 1_000_000.0
        if self._big_notional_exemption < 0:
            self._big_notional_exemption = 0.0

        # 4) min_qty_hand：单合约最低手数
        if min_qty_hand is None:
            self._min_qty_hand = None
        else:
            try:
                v = int(min_qty_hand)
                self._min_qty_hand = v if v > 0 else None
            except (TypeError, ValueError):
                self._min_qty_hand = None

        # 5) min_notional：单合约最低成交额阈值（元）
        if min_notional is None:
            self._min_notional = None
        else:
            try:
                v = float(min_notional)
                self._min_notional = v if v > 0 else None
            except (TypeError, ValueError):
                self._min_notional = None

        # 6) 下单前随机延迟开关
        self._random_delay_enabled = bool(random_delay_enabled)
        try:
            self._random_delay_max_ms: int = int(random_delay_max_ms)
        except (TypeError, ValueError):
            self._random_delay_max_ms = 3000
        if self._random_delay_max_ms < 0:
            self._random_delay_max_ms = 0

        # 7) main_contracts_by_product.json 路径（含 main/main2/main3 与 volume_multiple/price_tick）
        if main_by_product_path:
            self._main_by_product_path = str(main_by_product_path)
        else:
            self._main_by_product_path = os.path.join(
                os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                "data", "contracts", "main_contracts_by_product.json",
            )
        # 主连文件懒加载缓存：首次 _parse_hold_std 调 _load_main_by_product() 时读取
        self._main_by_product_loaded: bool = False
        self._main_by_product: dict = {}             # {ProductID: {main,main2,main3,volume_multiple,price_tick,...}}
        self._allowed_contracts_set: set = set()      # 具体合约代码集合（允许的主/次主/次次主）
        self._product_volume_multiple: dict = {}      # {ProductID: volume_multiple}

        # ------------------------------------------------------------------
        # 8) 跟单 passive 模式（为套利跟单账户设计，详见 __init__ 签名上方的参数：
        # ------------------------------------------------------------------
        self._passive_mode: bool = bool(passive_mode)
        try:
            self._passive_wait_seconds: int = int(passive_wait_seconds)
        except (TypeError, ValueError):
            self._passive_wait_seconds = 300
        if self._passive_wait_seconds < 10:
            self._passive_wait_seconds = 300
        # passive「弱队改吃单」阈值：排队量(手) / 预估成交时间(秒)，<=0 表示关闭该条规则
        try:
            self._passive_queue_max: float = float(passive_queue_max)
        except (TypeError, ValueError):
            self._passive_queue_max = 1000.0
        try:
            self._passive_time_max: float = float(passive_time_max)
        except (TypeError, ValueError):
            self._passive_time_max = 30.0

        # ------------------------------------------------------------------
        # 8.1) 期权跟单开关（默认 False=屏蔽源账户期权持仓）
        # ------------------------------------------------------------------
        self._allow_option: bool = bool(allow_option)

        # ------------------------------------------------------------------
        # 8.2) 源账户标识 + 只跟新增（基准快照，两者配合使用）
        # ------------------------------------------------------------------
        self._source_account: Optional[str] = str(source_account).strip() if source_account else None
        self._follow_new_only: bool = bool(follow_new_only)
        # 基准粒度开关 + 目标账户号：决定 hold-baseline 文件名（见 data._baseline_path）
        self._follow_new_only_per_target: bool = bool(follow_new_only_per_target)
        self._target_user_id: Optional[str] = str(target_user_id).strip() if target_user_id else None
        # 【套利不跟单】：True 时命中已识别套利对子两腿剔除不跟单（详见 __init__ 签名说明）
        self._arb_no_follow: bool = bool(arb_no_follow)

        # ------------------------------------------------------------------
        # 9) 跳过交易时段检查（7x24/simu/--force/--skip-time-check 模式）
        # ------------------------------------------------------------------
        # 两层兜底：
        #  - 显式传入 skip_trading_time_check=True（由入口根据 --force/--skip-time-check/CTP_ENV 组装传入）
        #  - 隐式：env_name 是 simu/7x24 直接强制 True，即使调用方忘记传也能兜住（7x24 仿真环境默认就不受真实交易时段限制）
        env_low = (str(env_name or "") or "").strip().lower()
        _implicit_skip = env_low in ("simu", "7x24")
        self._skip_trading_time_check: bool = bool(skip_trading_time_check) or _implicit_skip

        self.hold_std_path = hold_std_path
        self.main_contracts_path = main_contracts_path
        self.env_name = env_name

        self._hold_std: List[dict] = []
        # 已发布的「最近一次成功查仓」快照（只读读者用它，永不出现「查询中途被清空」的窗口）
        self._actual_positions: List[dict] = []
        # 当前在途查询的局部收集缓冲：回调只写这里，查询成功后原子发布到 _actual_positions。
        # 这样并发查询（15s 巡检 + 异步 5s hold 更新）不会互相清空对方正在读取的数据源。
        self._pos_query_buf: List[dict] = []
        self._pos_query_event = threading.Event()

        # 订单追踪
        self._orders: Dict[str, dict] = {}
        self._order_lock = threading.RLock()  # 使用递归锁，允许同一线程内嵌套获取
        self._order_ref_seq = 0

        # 合约信息缓存: InstrumentID -> dict
        self._contract_info: Dict[str, dict] = {}
        self._instrument_exact_case: Dict[str, str] = {}  # UPPER -> exact case
        self._product_exchange_map: Dict[str, str] = {}  # ProductID -> ExchangeID

        # 撤单等待：key = OrderSysID（_cancel_order_by_sysid）或 OrderRef（cancel_order）
        # _cancel_results[k] = [None|True|False]，与 _cancel_events[k] 配套，避免多线程共用同一槽位互相覆盖
        self._cancel_events: Dict[str, threading.Event] = {}
        self._cancel_results: Dict[str, List] = {}

        # 说明：
        #  - 历史遗留的"_last_align_time（合约级对齐冷却）"与"_last_full_sync_time（2分钟完整对齐冷却）"
        #    从未被读取/更新，已移除避免误读。
        #  - 当前真实的冷却实现：
        #     1. 入口级 SYNC_COOLDOWN=15 秒 (sync.py _do_sync)，距上次同步<15秒直接跳过
        #     2. 1009 拒绝级合约冷却=15 秒 (sync.py _do_sync)，单合约报持仓不足后15秒内不平仓

        # 首次运行标志：只在第一次执行同步时为 True
        self._is_first_run: bool = True

        # B1/B2 脏空拦截连续计数：冷启动场景（actual=0, target>0）下，
        # 前 1 轮拦截防脏空，第 2 轮放行使其能真正开始同步（避免冷启动建仓比源账户慢 30s+）。
        # passive 模式下有在途开仓挂单时直接放行，不参与冷启动计数。
        self._consecutive_b1b2_blocks: int = 0

        # ---------- 持仓实际聚合历史快照环形缓存（F 总闸脏空兜底 + 真清仓放行）----------
        # 用户场景：手动在柜台平掉大部分合约（真清仓）后，同步工具本轮查仓返回的 actual_agg
        # 合约数/手数突然很小（2 合约/6 手），F 总闸（缺额 95%合约/95%手）直接 ABORT，不让后续缺额开仓提交。
        # 设计：每轮 sync_and_trade 成功聚合成 actual_agg 后，写一条到环形缓存，
        #   - 容量默认最近 8 次（可调），60 分钟以上陈腐条目自动丢弃；
        #   - F 总闸命中 abort 前先回看历史：
        #       a) 没历史缓存（冷启动首轮）→ 判 abort 兜底；
        #       b) 历史中"连续 3 次" actual_agg 都≤本次的 1.3 倍（渐进式下降）→ 真清仓放行；
        #       c) 否则 → 找历史中"合约数+手数"最大那次 actual_agg 替换当前脏空 actual，
        #                 重算 missing/excess 再过一遍 F 总闸，脏空就会被修正。
        self._actual_positions_history_capacity: int = 8
        self._actual_positions_history_lock = threading.RLock()
        # 条目结构：(ts, actual_agg_dict, n_contracts, total_hands)，actual_agg 是快照 copy 避免外部突变
        self._actual_positions_history: list = []

        # ---------- 次主力稀疏 tick 行情兜底：永久已知价缓存（磁盘持久化，跨时段/跨日/跨重启保留）----------
        # 次主力合约（SM701、xx701 等）可能 30 分钟以上才有一笔行情，
        # md_provider 3s 超时永远拿不到 tick，导致超仓平仓永久被跳过。
        # 这里保存"历史上曾经成功拿到过的任何一次行情 LastPrice/BidPrice1/AskPrice1"：
        #  - 内存：self._last_known_prices 字典
        #  - 磁盘：PROJECT_ROOT/data/last_known_prices_{env_name}.json（按 env_name 隔离三个实例）
        # 程序分时段重启（8:59/13:00/21:00 三次启动）后，从磁盘文件读回上次的值。
        # 结构：{contract_upper: {"LastPrice": float, "BidPrice1": float, "AskPrice1": float, "_ts": float(time.time())}}
        self._last_known_prices_lock = threading.RLock()
        self._last_known_prices: Dict[str, dict] = self._load_last_known_prices()

        # 持仓查询锁：防止后台线程和用户操作并发查询导致数据错乱
        self._pos_query_lock = threading.Lock()

        # 同步互斥锁：防止并发调用 sync_and_trade
        # 使用阻塞模式，5秒超时，避免重复同步
        self._sync_lock = threading.Lock()

        # 标记当前实例是否正在执行同步（用于进程内快速检查）
        self._is_syncing = False

        # 行情查询（线程安全：按 request_id 隔离，使用递归锁支持重入）
        self._md_lock = threading.RLock()
        self._md_request_id = 0
        self._md_pending: Dict[int, dict] = {}

        # 委托查询（线程安全）
        self._orders_query_event: Optional[threading.Event] = None
        self._orders_raw_query: List[dict] = []

        # 飞书通知
        self._feishu = FeishuNotifier()

        # CTP 报 1006 不存在的合约，记录下来避免重复尝试
        self._invalid_instruments: set = set()

        # 持久化状态文件（程序重启后不丢失）
        # 格式: {trading_day: [id1, id2, ...]}，按交易日隔离，避免跨天 OrderSysID 复用导致漏单
        base_state_dir = os.path.dirname(os.path.abspath(__file__))
        self._PROCESSED_IDS_FILE = os.path.join(base_state_dir, '.processed_ids.json')
        self._PROCESSED_IDS_RETENTION_DAYS = 7

        # 日志记录器（可选，由调用方注入；构造入口已提前绑定，这里仅在缺失时兜底）
        if not hasattr(self, "_logger"):
            self._logger = None

        # 已处理的 signal.json 报单编号，按交易日分组
        self._processed_signal_data: dict = {}
        self._load_processed_ids()

        # 成交回报去重：记录已处理的成交（用于去重，避免一个委托多个成交回报时重复更新hold.json）
        # 格式: {(OrderRef, TradeTime): timestamp}
        self._processed_trades: Dict[Tuple[str, str], float] = {}
        self._processed_trades_lock = threading.Lock()

        # 持仓更新防抖：确保同一个合约方向的成交，只更新一次hold.json
        self._last_hold_update_time: Dict[str, float] = {}
        self._HOLD_UPDATE_DEBOUNCE_SEC = 2.0  # 2秒内只更新一次

        # 异步持仓更新标志（避免重复调度）
        self._hold_update_scheduled = False

        # 先初始化监控线程相关变量（必须在 super().__init__ 之前，因为后者可能阻塞）
        self.ORDER_TIMEOUT_SECONDS = 60
        self.MAX_REPLACE_COUNT = 3
        self._replace_monitor_thread: Optional[threading.Thread] = None
        self._replace_stop_event = threading.Event()

        # CTP 查询健康度：连续超时时主动断线重连
        self._query_health_lock = threading.Lock()
        self._consecutive_query_timeouts = 0
        self._MAX_CONSECUTIVE_QUERY_TIMEOUTS = 3
        self._last_query_timeout_alert = 0.0

        self._ctp_conf = conf

        self.print("[__init__] 准备调用 super().__init__...")
        super().__init__(conf=conf)
        self.print("[__init__] super().__init__ 完成，start_monitor")

        # OrderRef 账户唯一前缀：CTP OrderRef 字段为 char[13]（含结尾 NUL），可用 12 字符。
        # 同进程多目标账户各占一个 manager 实例、序号各自从 1 开始，不区分前缀会导致 OrderRef
        # 跨账户碰撞（PSM000000001 同时出现在 yq02 / fy0228 日志里）。按登录账户号分配唯一标签：
        #   OrderRef = "PSM" + 标签(3) + 序号(6) = 12 字符。
        self._order_ref_tag: str = _make_account_order_ref_tag(
            self._user_id or self._target_user_id
        )
        self.print(
            f"[配置] 报单引用前缀: PSM{self._order_ref_tag}"
            f"（OrderRef 形如 PSM{self._order_ref_tag}000001）"
        )

        self.print(f"[配置] 持仓同步比例: {self._position_ratio}")
        if self._exclude_products:
            self.print(f"[配置] 排除品种（不跟单/不比对）: {sorted(self._exclude_products)}")
        if self._exclude_contracts:
            self.print(f"[配置] 排除合约（不跟单/不比对）: {sorted(self._exclude_contracts)}")
        if self._allow_contract_level:
            self.print(f"[配置] 允许跟单合约级别: {sorted(self._allow_contract_level)}")
        if self._deny_products:
            self.print(f"[配置] 黑名单品种（全局拒绝）: {sorted(self._deny_products)}")
        self.print(f"[配置] 大单豁免阈值: {self._big_notional_exemption:,.0f} 元")
        if self._min_qty_hand:
            self.print(f"[配置] 单合约最低手数: {self._min_qty_hand} 手（低于则跳过）")
        if self._min_notional:
            self.print(f"[配置] 单合约最低成交额: {self._min_notional:,.0f} 元（低于则跳过）")
        self.print(f"[配置] 下单随机延迟: {self._random_delay_enabled}（最大 {self._random_delay_max_ms} ms）")
        if self._allow_option:
            self.print("[配置] 期权跟单: 开启（allowOption=1，期权持仓按普通合约跟单）")
        else:
            self.print("[配置] 期权跟单: 关闭（源账户期权持仓不跟单，实际持仓里的期权也不参与对齐）")

        # 自动撤单重挂监控（未成交开仓委托超时后自动撤单并用最新对手价重挂）
        # 注意：必须在 super().__init__ 之后调用，因为后者会阻塞直到登录成功
        self._start_replace_monitor()
        print("[__init__] 监控线程启动完成")

        # 启动行情 API 订阅提供者作为行情查询回退
        # 部分生产柜台（如融航）不支持通过交易 API 查询深度行情，需要通过行情前置订阅
        #
        # 进程内共享：同一行情前置（md + broker_id）只建立一个行情连接。
        # 多个目标账户的 manager 共享同一个 MdQuoteProvider（引用计数），避免各自
        # 登录同一行情前置互相抢占连接（曾出现 5 实例并发登录 3 成功 2 超时）。
        self._md_provider: Optional[MdQuoteProvider] = None
        md_front = (conf or {}).get("md")
        if md_front:
            try:
                self.print(f"[行情] 获取共享行情API提供者: {md_front}")
                self._md_provider = MdQuoteProvider.get_shared(conf=conf, logger=self._logger)
                if self._md_provider._login_ok:
                    self.print("[行情] 行情API提供者已就绪（共享实例）")
                    # 注意：不要在 __init__ 阶段立刻批量订阅持仓合约，原因：
                    #  1) self._actual_positions 是 CTP 异步回调写入，此处首查大概率还未回调，订阅到的是个空集合；
                    #  2) 开仓需要的合约（target/hold_std 里的新合约）在 __init__ 这一刻根本不在持仓里，订阅不到；
                    #  3) MdQuoteProvider.get_quote 已默认 prefer_cached=True，首次订阅后只要后续收到一笔 tick，
                    #     再调用时就能命中缓存，没有必要在启动时强制批量订阅浪费首查时序和 CPU。
                    # 真正兜底的是两处：md_provider.get_quote prefer_cached=True 永远优先返回历史缓存，
                    # 以及 sync.py 平仓/开仓阶段 md 空时再从原始缓存锁里硬回退一次。
                else:
                    self.print(
                        f"[行情] 共享行情API提供者尚未登录成功: {self._md_provider._login_error}"
                        f"（后台已自动重试，登录成功后可自动恢复）"
                    )
            except Exception as e:
                self.print(f"[行情] 启动行情API提供者异常: {e}")
                import traceback
                self.print(traceback.format_exc())
        else:
            self.print("[行情] 配置中无行情前置地址，跳过行情API提供者")

    # ------------------------------------------------------------------
    # 运行时热更新 target 配置（account_targets.py 修改后动态生效）
    # ------------------------------------------------------------------
    def apply_runtime_target_config(
        self,
        position_ratio=None,
        exclude_products=None,
        exclude_contracts=None,
        allow_contract_level=None,
        deny_products=None,
        min_qty_hand=None,
        min_notional=None,
        random_delay_enabled=None,
        random_delay_max_ms=None,
        passive_mode=None,
        passive_wait_seconds=None,
        allow_option=None,
        follow_new_only=None,
        arb_no_follow=None,
    ) -> dict:
        """运行时动态刷新 target 配置。

        用于热加载：account_targets.py 被修改并 reload 后，
        上层循环（每 10 秒 tick）用这个方法把最新值推给已创建的 manager。
        CTP 连接不会重建，仅更新实例属性。

        参数：传 None 表示保持当前值不变；显式传 0/空 list/bool 会被当成合法值覆盖。
        """
        import time as _t
        def _norm(x):
            return str(x).strip().upper() if x is not None and str(x).strip() else None

        old_ratio = float(self._position_ratio)
        old_exclude = set(self._exclude_products or set())
        old_exclude_contracts = set(getattr(self, '_exclude_contracts', None) or set())
        old_allow = set(self._allow_contract_level or set())
        old_deny = set(self._deny_products or set())
        old_min_qty = self._min_qty_hand
        old_min_not = self._min_notional
        old_rnd_en = bool(self._random_delay_enabled)
        old_rnd_ms = int(self._random_delay_max_ms)
        old_passive_mode = bool(getattr(self, '_passive_mode', False))
        old_passive_wait = int(getattr(self, '_passive_wait_seconds', 300))
        old_allow_option = bool(getattr(self, '_allow_option', False))
        old_follow_new_only = bool(getattr(self, '_follow_new_only', False))
        old_arb_no_follow = bool(getattr(self, '_arb_no_follow', False))

        ratio_status = 'kept'
        exclude_status = 'kept'
        exclude_contracts_status = 'kept'
        allow_status = 'kept'
        deny_status = 'kept'
        min_qty_status = 'kept'
        min_not_status = 'kept'
        rnd_en_status = 'kept'
        rnd_ms_status = 'kept'
        passive_mode_status = 'kept'
        passive_wait_status = 'kept'
        allow_option_status = 'kept'
        follow_new_only_status = 'kept'
        arb_no_follow_status = 'kept'

        # -------- 1. ratio --------
        if position_ratio is not None:
            try:
                r = float(position_ratio)
            except (TypeError, ValueError):
                self.print(f"[热更新] 忽略非法 ratio={position_ratio!r}，保持 {old_ratio}")
            else:
                if r == r and r not in (float('inf'), float('-inf')):
                    if abs(r - old_ratio) > 1e-9 or (r == 0) != (old_ratio == 0):
                        self._position_ratio = r
                        ratio_status = 'changed'
                    else:
                        ratio_status = 'unchanged'

        # -------- 2. exclude --------
        if exclude_products is not None:
            normalized = []
            try:
                iterable = list(exclude_products)
            except Exception:
                iterable = []
            for x in iterable:
                s = _norm(x)
                if s:
                    normalized.append(s)
            new_set = set(normalized)
            if new_set == old_exclude:
                exclude_status = 'unchanged'
            else:
                self._exclude_products = new_set
                exclude_status = 'changed'

        # -------- 2b. exclude_contracts（精确合约屏蔽）--------
        if exclude_contracts is not None:
            normalized = []
            try:
                iterable = list(exclude_contracts)
            except Exception:
                iterable = []
            for x in iterable:
                s = _norm(x)
                if s:
                    normalized.append(s)
            new_set = set(normalized)
            if new_set == old_exclude_contracts:
                exclude_contracts_status = 'unchanged'
            else:
                self._exclude_contracts = new_set
                exclude_contracts_status = 'changed'

        # -------- 3. allow_contract_level --------
        if allow_contract_level is not None:
            try:
                pieces = {str(x).strip().lower() for x in list(allow_contract_level) if str(x).strip()}
                valid = pieces & {"main", "main2", "main3", "main4"}
                if not valid:
                    valid = {"main", "main2"}
            except Exception:
                self.print(f"[热更新] 忽略非法 allow_contract_level={allow_contract_level!r}，保持 {sorted(old_allow)}")
                valid = None
            if valid is not None:
                if valid == old_allow:
                    allow_status = 'unchanged'
                else:
                    self._allow_contract_level = valid
                    # 主连缓存标记需要重算（allow_level 变了 -> 具体允许合约集合变了）
                    self._main_by_product_loaded = False
                    allow_status = 'changed'

        # -------- 4. deny_products --------
        if deny_products is not None:
            try:
                pieces = {_norm(x) for x in list(deny_products) if _norm(x)}
            except Exception:
                pieces = None
                self.print(f"[热更新] 忽略非法 deny_products={deny_products!r}，保持 {sorted(old_deny)}")
            if pieces is not None:
                if pieces == old_deny:
                    deny_status = 'unchanged'
                else:
                    self._deny_products = pieces
                    deny_status = 'changed'

        # -------- 5. min_qty_hand --------
        if min_qty_hand is not None:
            try:
                v = int(min_qty_hand)
                v2 = v if v > 0 else None
            except (TypeError, ValueError):
                v2 = None
                self.print(f"[热更新] 忽略非法 min_qty_hand={min_qty_hand!r}，保持 {old_min_qty}")
            if v2 == old_min_qty:
                min_qty_status = 'unchanged'
            else:
                self._min_qty_hand = v2
                min_qty_status = 'changed'

        # -------- 6. min_notional --------
        if min_notional is not None:
            try:
                v = float(min_notional)
                v2 = v if v > 0 else None
            except (TypeError, ValueError):
                v2 = None
                self.print(f"[热更新] 忽略非法 min_notional={min_notional!r}，保持 {old_min_not}")
            if (v2 is None and old_min_not is None) or (v2 is not None and old_min_not is not None and abs(v2 - old_min_not) < 1e-9):
                min_not_status = 'unchanged'
            else:
                self._min_notional = v2
                min_not_status = 'changed'

        # -------- 7. random_delay_enabled --------
        if random_delay_enabled is not None:
            if isinstance(random_delay_enabled, bool):
                v = random_delay_enabled
            elif isinstance(random_delay_enabled, (int, float)):
                v = bool(random_delay_enabled)
            elif isinstance(random_delay_enabled, str):
                s = random_delay_enabled.strip().lower()
                if s in ("1", "true", "yes", "on", "开启", "启用"):
                    v = True
                elif s in ("0", "false", "no", "off", "关闭", "禁用"):
                    v = False
                else:
                    v = old_rnd_en
            else:
                v = old_rnd_en
            if v == old_rnd_en:
                rnd_en_status = 'unchanged'
            else:
                self._random_delay_enabled = v
                rnd_en_status = 'changed'

        # -------- 8. random_delay_max_ms --------
        if random_delay_max_ms is not None:
            try:
                v = int(random_delay_max_ms)
                if v < 0:
                    v = 0
            except (TypeError, ValueError):
                v = old_rnd_ms
                self.print(f"[热更新] 忽略非法 random_delay_max_ms={random_delay_max_ms!r}，保持 {old_rnd_ms}")
            if v == old_rnd_ms:
                rnd_ms_status = 'unchanged'
            else:
                self._random_delay_max_ms = v
                rnd_ms_status = 'changed'

        # -------- 9. passive_mode --------
        if passive_mode is not None:
            if isinstance(passive_mode, bool):
                v = passive_mode
            elif isinstance(passive_mode, (int, float)):
                v = bool(passive_mode)
            elif isinstance(passive_mode, str):
                s = passive_mode.strip().lower()
                if s in ("1", "true", "yes", "on", "开启", "启用"):
                    v = True
                elif s in ("0", "false", "no", "off", "关闭", "禁用"):
                    v = False
                else:
                    v = old_passive_mode
            else:
                v = old_passive_mode
            if v == old_passive_mode:
                passive_mode_status = 'unchanged'
            else:
                self._passive_mode = v
                passive_mode_status = 'changed'

        # -------- 10. passive_wait_seconds --------
        if passive_wait_seconds is not None:
            try:
                v = int(passive_wait_seconds)
                if v < 10:
                    # 小于 10 秒兜底回 300
                    v2 = 300
                    if v != old_passive_wait:
                        self.print(f"[热更新] passive_wait_seconds={passive_wait_seconds!r} <10s，兜底使用 300s")
                else:
                    v2 = v
            except (TypeError, ValueError):
                v2 = old_passive_wait
                self.print(f"[热更新] 忽略非法 passive_wait_seconds={passive_wait_seconds!r}，保持 {old_passive_wait}")
            if v2 == old_passive_wait:
                passive_wait_status = 'unchanged'
            else:
                self._passive_wait_seconds = v2
                passive_wait_status = 'changed'

        # -------- 11. allow_option（期权跟单开关）--------
        if allow_option is not None:
            if isinstance(allow_option, bool):
                v = allow_option
            elif isinstance(allow_option, (int, float)):
                v = bool(allow_option)
            elif isinstance(allow_option, str):
                s = allow_option.strip().lower()
                if s in ("1", "true", "yes", "on", "开启", "启用"):
                    v = True
                elif s in ("0", "false", "no", "off", "关闭", "禁用"):
                    v = False
                else:
                    v = old_allow_option
            else:
                v = old_allow_option
            if v == old_allow_option:
                allow_option_status = 'unchanged'
            else:
                self._allow_option = v
                allow_option_status = 'changed'

        # -------- 12. follow_new_only（只跟新增）--------
        if follow_new_only is not None:
            if isinstance(follow_new_only, bool):
                v = follow_new_only
            elif isinstance(follow_new_only, (int, float)):
                v = bool(follow_new_only)
            elif isinstance(follow_new_only, str):
                s = follow_new_only.strip().lower()
                if s in ("1", "true", "yes", "on", "开启", "启用"):
                    v = True
                elif s in ("0", "false", "no", "off", "关闭", "禁用"):
                    v = False
                else:
                    v = old_follow_new_only
            else:
                v = old_follow_new_only
            if v == old_follow_new_only:
                follow_new_only_status = 'unchanged'
            else:
                self._follow_new_only = v
                follow_new_only_status = 'changed'

        # -------- 13. arb_no_follow（套利不跟单）--------
        if arb_no_follow is not None:
            if isinstance(arb_no_follow, bool):
                v = arb_no_follow
            elif isinstance(arb_no_follow, (int, float)):
                v = bool(arb_no_follow)
            elif isinstance(arb_no_follow, str):
                s = arb_no_follow.strip().lower()
                if s in ("1", "true", "yes", "on", "开启", "启用"):
                    v = True
                elif s in ("0", "false", "no", "off", "关闭", "禁用"):
                    v = False
                else:
                    v = old_arb_no_follow
            else:
                v = old_arb_no_follow
            if v == old_arb_no_follow:
                arb_no_follow_status = 'unchanged'
            else:
                self._arb_no_follow = v
                arb_no_follow_status = 'changed'

        changed_lst = [s for s in (
            ratio_status, exclude_status, exclude_contracts_status, allow_status, deny_status,
            min_qty_status, min_not_status, rnd_en_status, rnd_ms_status,
            passive_mode_status, passive_wait_status, allow_option_status,
            follow_new_only_status, arb_no_follow_status,
        ) if s == 'changed']
        changed = len(changed_lst) > 0
        if changed:
            lines = [
                f"ratio {old_ratio}->{self._position_ratio} ({ratio_status})",
                f"exclude {sorted(old_exclude)}->{sorted(self._exclude_products)} ({exclude_status})",
                f"exclude_contracts {sorted(old_exclude_contracts)}->{sorted(getattr(self, '_exclude_contracts', set()))} ({exclude_contracts_status})",
                f"allow {sorted(old_allow)}->{sorted(self._allow_contract_level)} ({allow_status})",
                f"deny {sorted(old_deny)}->{sorted(self._deny_products)} ({deny_status})",
                f"min_qty {old_min_qty}->{self._min_qty_hand} ({min_qty_status})",
                f"min_not {old_min_not}->{self._min_notional} ({min_not_status})",
                f"rnd_en {old_rnd_en}->{self._random_delay_enabled} ({rnd_en_status})",
                f"rnd_ms {old_rnd_ms}->{self._random_delay_max_ms} ({rnd_ms_status})",
                f"passive_mode {old_passive_mode}->{getattr(self, '_passive_mode', False)} ({passive_mode_status})",
                f"passive_wait {old_passive_wait}->{getattr(self, '_passive_wait_seconds', 300)} ({passive_wait_status})",
                f"allow_option {old_allow_option}->{getattr(self, '_allow_option', False)} ({allow_option_status})",
                f"follow_new_only {old_follow_new_only}->{getattr(self, '_follow_new_only', False)} ({follow_new_only_status})",
                f"arb_no_follow {old_arb_no_follow}->{getattr(self, '_arb_no_follow', False)} ({arb_no_follow_status})",
            ]
            changed_lines = [ln for ln in lines if '(changed)' in ln]
            self.print(
                f"[热更新] " + "; ".join(changed_lines) +
                f" [ts {_t.strftime('%H:%M:%S')}]"
            )
        return {
            'changed': changed,
            'ratio': (self._position_ratio, old_ratio, ratio_status),
            'exclude': (sorted(self._exclude_products or []), sorted(old_exclude or []), exclude_status),
            'exclude_contracts': (sorted(getattr(self, '_exclude_contracts', set()) or []), sorted(old_exclude_contracts or []), exclude_contracts_status),
            'allow': (sorted(self._allow_contract_level or []), sorted(old_allow or []), allow_status),
            'deny': (sorted(self._deny_products or []), sorted(old_deny or []), deny_status),
            'min_qty': (self._min_qty_hand, old_min_qty, min_qty_status),
            'min_not': (self._min_notional, old_min_not, min_not_status),
            'rnd_en': (self._random_delay_enabled, old_rnd_en, rnd_en_status),
            'rnd_ms': (self._random_delay_max_ms, old_rnd_ms, rnd_ms_status),
            'passive_mode': (getattr(self, '_passive_mode', False), old_passive_mode, passive_mode_status),
            'passive_wait': (getattr(self, '_passive_wait_seconds', 300), old_passive_wait, passive_wait_status),
            'allow_option': (getattr(self, '_allow_option', False), old_allow_option, allow_option_status),
            'follow_new_only': (getattr(self, '_follow_new_only', False), old_follow_new_only, follow_new_only_status),
            'arb_no_follow': (getattr(self, '_arb_no_follow', False), old_arb_no_follow, arb_no_follow_status),
        }

    def _notify_async(self, text: str):
        """异步发送飞书通知，完全不阻塞（CPU 优化：短时间相同内容去重，避免重复创建线程/飞书 HTTP）

        多账户同步时，自动在消息头部加上当前实例的环境标识（env_name），
        以及源账户标识（source_account，组合策略时即组合名），
        以便在飞书消息中区分不同目标账户、以及不同源/组合的同步情况。
        """
        if not text:
            return
        account_label = getattr(self, "env_name", None) or "default"
        # 源账户标识：同一目标账户（env_name 相同）可能同时被「单源」和「组合策略」同步，
        # 仅用 env_name 无法区分消息来自哪个源/组合。这里附加源账户（组合策略时为组合名），
        # 使单源、不同源、组合之间的飞书消息互不混淆。默认单账户模式无源标识，保持原样。
        _src_label = str(getattr(self, "_source_account", None) or "").strip()
        if _src_label and _src_label != "default":
            account_label = f"{account_label} · 源:{_src_label}"
        # 如果消息本身没有以账户标识开头，则自动加上
        if not text.startswith(f"[{account_label}]"):
            text = f"[{account_label}]\n{text}"
        # CPU 优化 1：相同内容 10 秒内去重（巡检/监控哨兵每秒可能重复触发相同的警告）
        try:
            import hashlib
            _now_ns = __import__('time').time_ns() if hasattr(__import__('time'), 'time_ns') else int(__import__('time').time() * 1e9)
            _hash = int.from_bytes(hashlib.blake2b(text.encode("utf-8"), digest_size=8).digest(), "little", signed=False)
            _dedupe = getattr(self, '_notify_dedupe', None) or {}
            _last_ts = int(_dedupe.get(_hash, 0) or 0)
            if _last_ts > 0 and (_now_ns - _last_ts) < 10_000_000_000:
                return  # 10 秒内重复，直接丢弃，不建线程不发 HTTP
            _dedupe[_hash] = _now_ns
            # 懒清理：超过 100 条时删掉 1/2 最旧的，内存无泄漏
            if len(_dedupe) > 100:
                _cutoff = sorted(_dedupe.values())[49] if len(_dedupe) >= 50 else 0
                _dedupe = {k: v for k, v in _dedupe.items() if v > _cutoff}
            try:
                object.__setattr__(self, '_notify_dedupe', _dedupe)
            except Exception:
                self._notify_dedupe = _dedupe
        except Exception:
            pass

        def _send():
            try:
                success = self._feishu.send_text(text)
                if success:
                    self.print(f"[飞书] 通知发送成功")
                else:
                    self.print(f"[飞书] 通知发送失败")
            except Exception as e:
                self.print(f"[飞书] 通知发送异常: {e}")
        threading.Thread(target=_send, daemon=True).start()

    def set_logger(self, logger):
        """注入日志记录器，使 print() 输出到日志文件（供 run_pipeline.py 使用）"""
        self._logger = logger

    def print(self, *args, **kwargs):
        """统一打印：同时输出到 stdout 和日志记录器"""
        # 先输出到 stdout
        msg = " ".join(str(a) for a in args)
        print(msg, **kwargs)
        # 如果有日志记录器，也写入日志
        if self._logger:
            self._logger.info(msg)

    # ------------------------------------------------------------------
    # 持久化状态（重启后不丢失）
    # ------------------------------------------------------------------
    def _get_trading_day(self) -> str:
        """获取当前交易日，优先用 CTP 返回的交易日，否则用系统日期"""
        td = getattr(self, '_trading_day', '')
        if td and len(td) >= 8:
            # CTP 格式: 20260508 -> 2026-05-08
            return f"{td[:4]}-{td[4:6]}-{td[6:8]}"
        return datetime.date.today().isoformat()

    def _load_processed_ids(self):
        """从磁盘加载已处理的 signal ids，按交易日分组
        兼容旧格式（纯 list）自动迁移
        """
        if os.path.exists(self._PROCESSED_IDS_FILE):
            try:
                with open(self._PROCESSED_IDS_FILE, 'r', encoding='utf-8') as f:
                    data = json.load(f)
                    if isinstance(data, dict):
                        self._processed_signal_data = data
                    elif isinstance(data, list):
                        # 旧格式迁移：按当前交易日归入 dict
                        self._processed_signal_data = {self._get_trading_day(): data}
            except Exception:
                self._processed_signal_data = {}

    def _save_processed_ids(self):
        """保存已处理的 signal ids 到磁盘，清理过期数据"""
        if not isinstance(self._processed_signal_data, dict):
            self._processed_signal_data = {}
        # 清理超过保留天数的旧数据
        cutoff = (datetime.date.today() - datetime.timedelta(days=self._PROCESSED_IDS_RETENTION_DAYS)).isoformat()
        self._processed_signal_data = {
            k: v for k, v in self._processed_signal_data.items() if k >= cutoff
        }
        try:
            with open(self._PROCESSED_IDS_FILE, 'w', encoding='utf-8') as f:
                json.dump(self._processed_signal_data, f, ensure_ascii=False)
        except Exception:
            pass

    def wait_login(self, timeout: int = 30):
        """覆盖基类的 wait_login，增加超时保护"""
        for _ in range(timeout):
            time.sleep(1)
            if self.is_login:
                return
        raise TimeoutError(f"CTP 登录超时（{timeout}秒）")

    # ------------------------------------------------------------------
    # CTP 回调
    # ------------------------------------------------------------------
    def _handle_order_rejection(self, pInputOrder, pRspInfo, source: str):
        """统一处理报单拒绝/错误回报"""
        if not pRspInfo or pRspInfo.ErrorID == 0:
            return
        # 尝试多种方式匹配订单
        ref = ""
        inst = (pInputOrder.InstrumentID or "").strip() if pInputOrder else ""
        if pInputOrder:
            ref_raw = str(pInputOrder.OrderRef or "").strip('\x00')
            ref = ref_raw.strip()
            if not ref:
                ref = ref_raw
        err_id = pRspInfo.ErrorID
        err_msg = getattr(pRspInfo, "ErrorMsg", "")
        msg = f"❌ {source}: {inst} Ref={ref} ErrorID={err_id} {err_msg}"
        self.print(msg)
        self._notify_async(msg)

        # ErrorID=1006 合约不存在，记录下来避免后续重复尝试
        if err_id == 1006 and inst:
            self._invalid_instruments.add(inst.upper())
            self.print(f"[警告] 合约 {inst} 被标记为无效（1006），后续将跳过")

        # ErrorID=1009 持仓不足：如果是平仓单，撤掉该合约所有未成交平仓委托，下次重新计算后重试
        if err_id == 1009 and inst:
            # 使用线程异步处理，避免在 CTP 回调中阻塞
            def _handle_1009_async():
                try:
                    with self._order_lock:
                        info = None
                        matched_key = None
                        # 尝试多种方式匹配
                        for key in (ref, ref_raw if ref_raw else "", ref.lstrip() if ref else ""):
                            if key and key in self._orders:
                                info = self._orders.get(key)
                                matched_key = key
                                break
                        # 如果还是找不到，用 instrument + direction 反向查找
                        if not info and inst:
                            for key, oi in self._orders.items():
                                if oi.get("instr", "").upper() == inst.upper():
                                    info = oi
                                    matched_key = key
                                    break

                        if info:
                            offset = info.get("offset_flag", tdapi.THOST_FTDC_OF_Open)
                            if offset != tdapi.THOST_FTDC_OF_Open:
                                dir_label = info.get("direction", "")
                                vol = info.get("volume", 0)
                                # 撤掉该合约所有未成交平仓单
                                pending_refs = self._get_pending_order_refs(inst, dir_label, offset)
                                if pending_refs:
                                    self.print(f"[1009处理] {inst} 平仓被拒绝，撤掉 {len(pending_refs)} 笔未成交平仓委托")
                                    for pending_ref in pending_refs:
                                        try:
                                            # 直接发送撤单请求，不等待响应
                                            self._cancel_order_no_wait(pending_ref)
                                        except Exception as e:
                                            self.print(f"[1009处理] 撤单失败: {e}")
                                # 1009 错误说明持仓不足，很可能是相反方向的开仓委托还没成交
                                # 先撤销相反方向的开仓委托，让下次同步能正确计算
                                opposite_dir = "sell" if dir_label == "buy" else "buy"
                                pending_open_refs = self._get_pending_order_refs(inst, opposite_dir, tdapi.THOST_FTDC_OF_Open)
                                if pending_open_refs:
                                    self.print(f"[1009处理] {inst} 撤销相反方向开仓委托 {len(pending_open_refs)} 笔")
                                    for pending_ref in pending_open_refs:
                                        try:
                                            self._cancel_order_no_wait(pending_ref)
                                        except Exception as e:
                                            self.print(f"[1009处理] 撤单失败: {e}")
                                else:
                                    self.print(f"[1009处理] {inst} 平仓被拒绝，无相反方向开仓委托可撤")
                                # 发送飞书告警
                                d = "多" if dir_label == "buy" else "空"
                                self._notify_async(
                                    f"⚠️ 平仓被拒绝（1009 持仓不足）\n"
                                    f"合约: {inst}\n"
                                    f"方向: {d}\n"
                                    f"手数: {vol}\n"
                                    f"原因: 持仓不足，已撤销相反方向开仓委托\n"
                                    f"下次同步将重新计算"
                                )
                except Exception as e:
                    self.print(f"[1009处理] 异步处理异常: {e}")
                    import traceback
                    traceback.print_exc()

            # 在新线程中异步处理，避免阻塞 CTP 回调
            threading.Thread(target=_handle_1009_async, daemon=True).start()
            return  # 立即返回，不在回调中等待

        with self._order_lock:
            info = None
            matched_key = None
            # 尝试多种方式匹配订单
            for key in (ref, ref_raw if ref_raw else "", ref.lstrip() if ref else ""):
                if key and key in self._orders:
                    info = self._orders.get(key)
                    matched_key = key
                    break
            # 如果还是找不到，用 instrument 查找
            if not info and inst:
                for key, oi in self._orders.items():
                    if oi.get("instr", "").upper() == inst.upper():
                        info = oi
                        matched_key = key
                        break
            if info:
                info["status"] = "rejected"
                info["pending_rejection"] = True  # 标记收到拒绝
                info["event"].set()
                # 触发报单结果事件，通知 _place_order 等待方
                order_result_event = info.get("order_result_event")
                if order_result_event:
                    order_result_event.set()

        self._update_order_file_status(ref, status="rejected")

    def OnRspOrderInsert(
        self,
        pInputOrder: tdapi.CThostFtdcInputOrderField,
        pRspInfo: tdapi.CThostFtdcRspInfoField,
        nRequestID: int,
        bIsLast: bool,
    ):
        """报单录入响应：CTP 接受或拒绝报单"""
        self._handle_order_rejection(pInputOrder, pRspInfo, "报单被服务器拒绝")

    def OnErrRtnOrderInsert(
        self,
        pInputOrder: tdapi.CThostFtdcInputOrderField,
        pRspInfo: tdapi.CThostFtdcRspInfoField,
    ):
        """报单录入错误回报（异步）"""
        self._handle_order_rejection(pInputOrder, pRspInfo, "报单错误回报")

    def OnRtnOrder(self, pOrder: tdapi.CThostFtdcOrderField):
        order_ref_raw = str(pOrder.OrderRef or "").strip('\x00')
        order_ref = order_ref_raw.strip()
        sys_id = str(pOrder.OrderSysID or "").strip().strip('\x00')
        status = str(pOrder.OrderStatus or "").strip().strip('\x00')

        with self._order_lock:
            # 精确匹配
            info = self._orders.get(order_ref)
            if not info:
                # 尝试用原始值（未 strip）匹配
                info = self._orders.get(order_ref_raw)
            if not info:
                # 尝试模糊匹配：去掉前导空格后匹配
                order_ref_lstrip = order_ref_raw.lstrip()
                info = self._orders.get(order_ref_lstrip)
            if not info:
                # 最后尝试：用 sys_id + exchange 组合匹配
                for ref, oi in self._orders.items():
                    if oi.get("sys_id") == sys_id and oi.get("exchange") == str(pOrder.ExchangeID or "").strip():
                        info = oi
                        break
            if not info:
                return

            info["status"] = status
            if sys_id:
                info["sys_id"] = sys_id

        desc = {
            self._OST_ALL_TRADED: "全部成交",
            self._OST_PART_TRADED: "部分成交",
            self._OST_NO_TRADE: "未成交",
            self._OST_CANCELED: "已撤销",
        }.get(status, f"状态={status}")

        self.print(
            f"[回报] {info['instr']} OrderRef={order_ref} "
            f"{desc} SysID={sys_id}"
        )

        if status == self._OST_ALL_TRADED:
            info["event"].set()

        # 触发报单结果事件，通知 _place_order 等待方（如果是未成交或其他状态也需要通知）
        order_result_event = info.get("order_result_event")
        if order_result_event:
            order_result_event.set()

        # 同步状态到文件
        session_id = getattr(pOrder, "SessionID", 0)
        self._update_order_file_status(order_ref, status, sys_id, session_id=session_id)

    def OnRtnTrade(self, pTrade: tdapi.CThostFtdcTradeField):
        order_ref_raw = str(getattr(pTrade, "OrderRef", "") or "").strip('\x00')
        order_ref = order_ref_raw.strip()
        # 安全读取价格/数量（防御性转换，兼容不同 CTP 绑定版本）
        raw_price = getattr(pTrade, "Price", 0.0)
        try:
            trade_price = float(raw_price) if raw_price is not None else 0.0
        except Exception:
            trade_price = 0.0
        raw_volume = getattr(pTrade, "Volume", 0)
        try:
            trade_volume = int(raw_volume) if raw_volume is not None else 0
        except Exception:
            trade_volume = 0
        trade_instr = str(getattr(pTrade, "InstrumentID", "") or "").strip().strip('\x00')
        trade_direction = str(getattr(pTrade, "Direction", "") or "").strip().strip('\x00')
        trade_offset = str(getattr(pTrade, "OffsetFlag", "") or "").strip().strip('\x00')

        # 获取成交时间用于去重
        trade_time = str(getattr(pTrade, "TradeTime", "") or "").strip()
        trade_date = str(getattr(pTrade, "TradeDate", "") or "").strip()
        trade_key = (order_ref, trade_date, trade_time)

        # ========== 成交去重逻辑 ==========
        current_time = time.time()
        should_update_hold = False

        with self._processed_trades_lock:
            if trade_key in self._processed_trades:
                # 重复的成交回报，只打印日志不更新hold.json
                self.print(
                    f"[成交-去重] {trade_instr} OrderRef={order_ref} "
                    f"Volume={trade_volume} (重复回报，已忽略)"
                )
            else:
                # 新的成交
                self._processed_trades[trade_key] = current_time
                should_update_hold = True

                # 清理过期的去重记录（保留最近5分钟）
                expired_keys = [
                    k for k, ts in self._processed_trades.items()
                    if current_time - ts > 300
                ]
                for k in expired_keys:
                    del self._processed_trades[k]

        with self._order_lock:
            # 精确匹配
            info = self._orders.get(order_ref)
            if not info:
                # 尝试用原始值匹配
                info = self._orders.get(order_ref_raw)
            if not info:
                # 尝试模糊匹配
                order_ref_lstrip = order_ref_raw.lstrip()
                info = self._orders.get(order_ref_lstrip)
            if not info:
                # 用 SysID + Exchange 匹配
                trade_sys_id = str(getattr(pTrade, "OrderSysID", "") or "").strip()
                exchange_id = str(getattr(pTrade, "ExchangeID", "") or "").strip()
                for ref, oi in self._orders.items():
                    if oi.get("sys_id") == trade_sys_id and oi.get("exchange") == exchange_id:
                        info = oi
                        break

        instr = info["instr"] if info else trade_instr
        if not instr:
            instr = "未知合约"

        self.print(
            f"[成交] {instr} OrderRef={order_ref} "
            f"Volume={trade_volume} Price={trade_price} "
            f"Dir={trade_direction} Offset={trade_offset}"
        )

        # 合并同合约同方向的成交通知，减少飞书通知数量
        # 使用防抖机制：2秒内同一合约同方向只通知一次
        notify_key = f"{trade_instr}_{trade_direction}"
        last_notify = self._last_hold_update_time.get(notify_key, 0)
        if current_time - last_notify >= self._HOLD_UPDATE_DEBOUNCE_SEC:
            self._last_hold_update_time[notify_key] = current_time
            self._notify_async(
                f"✅ 成交回报\n"
                f"合约：{instr}\n"
                f"成交手数：{trade_volume} 手\n"
                f"成交价格：{trade_price}\n"
                f"OrderRef：{order_ref}"
            )

        # ========== 异步更新 hold.json ==========
        # 移除同步持仓查询，避免阻塞成交回报处理
        # PositionManagerUI 就是这样处理的，批量成交会更快
        # 如果需要更新持仓，应该由单独的线程定时执行，而不是在 OnRtnTrade 中同步查询
        if should_update_hold:
            self._schedule_hold_update()

        # 同步成交手数到文件
        if info:
            # 维护内存委托的「剩余未成交量」：volume 在本地单生命周期内统一表示剩余量，
            # 供撤单重挂（_cancel_and_replace）与在途超时兜底（_pending_orders_from_memory）使用。
            # 仅在非重复回报时扣减，避免把去重丢弃的重复回报也计入。
            if should_update_hold:
                try:
                    with self._order_lock:
                        info["volume"] = max(0, int(info.get("volume", 0) or 0) - int(trade_volume or 0))
                except Exception:
                    pass
            session_id = getattr(pTrade, "SessionID", 0)
            self._update_order_file_status(
                order_ref, status=None, volume_traded=trade_volume, session_id=session_id
            )

    def OnRspQryInvestorPosition(
        self,
        pInvestorPosition: tdapi.CThostFtdcInvestorPositionField,
        pRspInfo: tdapi.CThostFtdcRspInfoField,
        nRequestID: int,
        bIsLast: bool,
    ):
        if pInvestorPosition:
            if pInvestorPosition.Position == 0:
                pass
            else:
                posi_dir = pInvestorPosition.PosiDirection
                if isinstance(posi_dir, bytes):
                    posi_dir = posi_dir.decode().strip().strip('\x00')
                elif not isinstance(posi_dir, str):
                    posi_dir = str(posi_dir) if posi_dir is not None else ""
                posi_dir = posi_dir.strip().strip('\x00')
                try:
                    posi_dir_val = int(posi_dir) if posi_dir else 0
                except (ValueError, TypeError):
                    posi_dir_val = 0

                if posi_dir_val in (2, 3):
                    inst_id_raw = (pInvestorPosition.InstrumentID or "").strip()
                    inst_std = self._standardize_contract(inst_id_raw) if hasattr(self, "_standardize_contract") else inst_id_raw
                    import math as _math_settle
                    def _sv(x):
                        try:
                            fv = float(x)
                            return fv if (_math_settle.isfinite(fv) and 0 <= fv < 1e9) else 0.0
                        except Exception:
                            return 0.0
                    _sp = _sv(getattr(pInvestorPosition, "SettlementPrice", 0))
                    _psp = _sv(getattr(pInvestorPosition, "PreSettlementPrice", 0))
                    _op = _sv(getattr(pInvestorPosition, "OpenPrice", 0))
                    _buf = getattr(self, '_pos_query_buf', None)
                    if _buf is None:
                        _buf = []
                        self._pos_query_buf = _buf
                    _buf.append({
                        "InstrumentID": inst_id_raw.upper(),
                        "PosiDirection": posi_dir_val,
                        "Position": pInvestorPosition.Position,
                        "TodayPosition": pInvestorPosition.TodayPosition,
                        "YdPosition": pInvestorPosition.YdPosition,
                        "ExchangeID": (pInvestorPosition.ExchangeID or "").strip(),
                        "SettlementPrice": _sp,
                        "PreSettlementPrice": _psp,
                        "OpenPrice": _op,
                    })
                    # P3 预暖：从持仓明细 SettlementPrice / PreSettlementPrice / OpenPrice 写永久已知价缓存
                    # 冷启动 + Md/TD 全部断流时，至少能拿结算价/开仓均价兜底平仓定价
                    if hasattr(self, "_update_last_known_prices") and inst_std:
                        try:
                            import math as _math_p3
                            def _p3v(x):
                                try:
                                    fv = float(x)
                                    return fv if (_math_p3.isfinite(fv) and 0 < fv < 1e9) else 0.0
                                except Exception:
                                    return 0.0
                            sp = _p3v(getattr(pInvestorPosition, "SettlementPrice", 0))
                            psp = _p3v(getattr(pInvestorPosition, "PreSettlementPrice", 0))
                            op = _p3v(getattr(pInvestorPosition, "OpenPrice", 0))
                            base = sp or psp or op
                            if base > 0:
                                self._update_last_known_prices(
                                    inst_std,
                                    last_price=base,
                                    bid_price1=base,
                                    ask_price1=base,
                                )
                        except Exception:
                            pass
        if bIsLast:
            self._pos_query_event.set()

    def OnRspQryOrder(
        self,
        pOrder: tdapi.CThostFtdcOrderField,
        pRspInfo: tdapi.CThostFtdcRspInfoField,
        nRequestID: int,
        bIsLast: bool,
    ):
        if pOrder:
            # 统一 Direction 类型（int / bytes / str -> str，兼容 \0 结尾）
            # openctp-ctp 常量如 THOST_FTDC_D_Buy = '0' 为 str，保持与常量类型一致
            direction = pOrder.Direction
            if isinstance(direction, bytes):
                direction_val = direction.decode().strip().strip('\x00')
            elif isinstance(direction, str):
                direction_val = direction.strip().strip('\x00')
            else:
                direction_val = str(direction) if direction is not None else "0"

            # 统一 CombOffsetFlag 类型（int / bytes / str -> str，兼容 \0 结尾）
            # openctp-ctp 常量如 THOST_FTDC_OF_Open = '0' 为 str，保持与常量类型一致
            offset = pOrder.CombOffsetFlag
            if isinstance(offset, bytes):
                offset_val = offset.decode().strip().strip('\x00')
            elif isinstance(offset, str):
                offset_val = offset.strip().strip('\x00')
            else:
                offset_val = str(offset) if offset is not None else "0"

            # 统一 OrderStatus 类型（int / bytes / str -> str，兼容 \0 结尾）
            # CTP OrderStatus 为单字符：'0'~'5'，后续统一按字符串比较
            status = pOrder.OrderStatus
            if isinstance(status, bytes):
                status_val = status.decode().strip().strip('\x00')
            elif isinstance(status, str):
                status_val = status.strip().strip('\x00')
            else:
                status_val = str(status) if status is not None else ""

            self._orders_raw_query.append({
                "InstrumentID": (pOrder.InstrumentID or "").strip(),
                "ExchangeID": (pOrder.ExchangeID or "").strip(),
                "Direction": direction_val,
                "CombOffsetFlag": offset_val,
                "OrderStatus": status_val,
                "VolumeTotalOriginal": pOrder.VolumeTotalOriginal,
                "VolumeTraded": pOrder.VolumeTraded,
                "OrderRef": (pOrder.OrderRef or "").strip(),
                "OrderSysID": (pOrder.OrderSysID or "").strip(),
                "LimitPrice": pOrder.LimitPrice,
                "InsertDate": (pOrder.InsertDate or "").strip(),
                "InsertTime": (getattr(pOrder, "InsertTime", None) or "").strip(),
            })
        if bIsLast:
            if self._orders_query_event:
                self._orders_query_event.set()

    def OnRspQryDepthMarketData(
        self,
        pDepthMarketData: tdapi.CThostFtdcDepthMarketDataField,
        pRspInfo: tdapi.CThostFtdcRspInfoField,
        nRequestID: int,
        bIsLast: bool,
    ):
        with self._md_lock:
            pending = self._md_pending.get(nRequestID)
        if pending:
            if pDepthMarketData:
                pending["data"] = {
                    "InstrumentID": pDepthMarketData.InstrumentID or "",
                    "LastPrice": pDepthMarketData.LastPrice,
                    "BidPrice1": pDepthMarketData.BidPrice1,
                    "AskPrice1": pDepthMarketData.AskPrice1,
                    "UpperLimitPrice": pDepthMarketData.UpperLimitPrice,
                    "LowerLimitPrice": pDepthMarketData.LowerLimitPrice,
                }
            else:
                # 增加诊断日志：CTP 返回空行情时，把错误码打出来
                err_msg = ""
                if pRspInfo and pRspInfo.ErrorID != 0:
                    err_msg = f" ErrorID={pRspInfo.ErrorID} {pRspInfo.ErrorMsg}"
                self.print(f"[行情] 查询返回空: req_id={nRequestID}{err_msg}")
            # 必须等最后一条数据返回，避免 simu 环境返回多条约行情时拿到错误合约
            if bIsLast:
                pending["event"].set()

    def OnRspOrderAction(
        self,
        pInputOrderAction: tdapi.CThostFtdcInputOrderActionField,
        pRspInfo: tdapi.CThostFtdcRspInfoField,
        nRequestID: int,
        bIsLast: bool,
    ):
        order_ref_raw = str(pInputOrderAction.OrderRef or "").strip('\x00') if pInputOrderAction else ""
        order_ref = order_ref_raw.strip() if order_ref_raw else ""
        sys_id_raw = str(getattr(pInputOrderAction, "OrderSysID", "") or "").strip('\x00') if pInputOrderAction else ""
        sys_id = sys_id_raw.strip() if sys_id_raw else ""

        # 撤单请求可能以 OrderRef（cancel_order）或 OrderSysID（_cancel_order_by_sysid）注册等待事件，
        # 回调里对两者都做匹配：否则 OrderSysID 撤单永远匹配不上，每次都要卡满 3s 超时。
        cand_keys = []
        for _k in (
            order_ref,
            order_ref_raw,
            order_ref_raw.lstrip() if order_ref_raw else "",
            sys_id,
            sys_id_raw,
        ):
            if _k and _k not in cand_keys:
                cand_keys.append(_k)

        cancel_key = None
        info = None
        with self._order_lock:
            for key in cand_keys:
                if key in self._cancel_events:
                    cancel_key = key
                    break
            for key in cand_keys:
                if key in self._orders:
                    info = self._orders.get(key)
                    break
            # 兜底：按 OrderSysID 反查本地订单
            if info is None and sys_id:
                for _oi in self._orders.values():
                    if str(_oi.get("sys_id", "")).strip() == sys_id:
                        info = _oi
                        break

        display_ref = order_ref if order_ref else (sys_id if sys_id else "未知")
        err_id = pRspInfo.ErrorID if pRspInfo else 0
        # ErrorID=26「完全成交或已经撤单」：该委托已不在途，撤单目标已达成 → 视为撤单完成
        if err_id != 0 and err_id != 26:
            self.print(f"[撤单失败] OrderRef={display_ref} ErrorID={err_id} {pRspInfo.ErrorMsg}")
            ok = False
        else:
            if err_id == 26:
                self.print(f"[撤单响应] OrderRef={display_ref} ErrorID=26（已成交/已撤单），视为撤单完成")
            else:
                self.print(f"[撤单响应] OrderRef={display_ref}")
            ok = True
            # 撤单成功，更新订单状态为已撤销
            if info:
                info["status"] = self._OST_CANCELED
                info["event"].set()

        with self._order_lock:
            if cancel_key:
                _res = self._cancel_results.get(cancel_key)
                if _res is not None:
                    _res[0] = ok
                _ev = self._cancel_events.pop(cancel_key, None)
                if _ev:
                    _ev.set()

    # ------------------------------------------------------------------
    # 辅助方法
    # ------------------------------------------------------------------
    def _is_order_pending(self, info: dict) -> bool:
        """判断订单是否仍在途中（未最终完结）"""
        status = info.get("status", "")
        if status in ("send_failed", "rejected"):
            return False
        # 统一转成字符串比较（CTP 返回 bytes 或 str）
        s = status.decode("ascii") if isinstance(status, bytes) else str(status)
        # 0=全部成交, 2=部成部撤, 4=已撤单, 5=已撤销
        return s not in ("0", "2", "4", "5")

    def _get_pending_order_refs(
        self, instrument_id: str, direction: str, offset_flag: int
    ) -> List[str]:
        """获取指定合约+方向+开平的未完结委托 OrderRef 列表"""
        inst_upper = instrument_id.upper()
        refs = []
        with self._order_lock:
            for ref, info in self._orders.items():
                # 过滤掉空 ref
                if not ref:
                    continue
                if not self._is_order_pending(info):
                    continue
                if info.get("instr", "").upper() != inst_upper:
                    continue
                if info.get("direction") != direction:
                    continue
                if info.get("offset_flag", tdapi.THOST_FTDC_OF_Open) != offset_flag:
                    continue
                refs.append(ref)
        return refs

    @staticmethod
    def _offset_flag_label(offset_flag: int) -> str:
        return {
            tdapi.THOST_FTDC_OF_Open: "开仓",
            tdapi.THOST_FTDC_OF_Close: "平仓",
            tdapi.THOST_FTDC_OF_CloseToday: "平今",
            tdapi.THOST_FTDC_OF_CloseYesterday: "平昨",
            tdapi.THOST_FTDC_OF_ForceClose: "强平",
        }.get(offset_flag, f"开平={offset_flag}")

    @staticmethod
    def _extract_field(row: dict, candidates: list) -> str:
        """从字典中提取第一个存在的候选字段值"""
        for key in candidates:
            if key in row:
                val = row[key]
                if val is not None and str(val).strip() != "":
                    return str(val).strip()
        return ""

    # ------------------------------------------------------------------
    # 委托持久化（供 UI 跨进程查看）
    # 按环境+日期分文件，避免不同环境/日期的旧委托混在一起
    # ------------------------------------------------------------------
    def _get_orders_file(self) -> str:
        env = getattr(self, "env_name", "unknown")
        date_str = time.strftime("%Y-%m-%d")
        return os.path.join(PROJECT_ROOT, "order-check", f"orders_submitted_{env}_{date_str}.json")

    def _save_order_to_file(self, **kwargs):
        """保存或更新委托到共享文件"""
        order_ref = kwargs.get("order_ref", "")
        session_id = kwargs.get("session_id", 0)
        if not order_ref:
            return
        orders = []
        if os.path.exists(self._get_orders_file()):
            try:
                with open(self._get_orders_file(), "r", encoding="utf-8") as f:
                    orders = json.load(f)
            except Exception:
                orders = []
        # 查找并更新（按 order_ref + session_id 匹配），或追加
        for o in orders:
            if o.get("order_ref") == order_ref and o.get("session_id") == session_id:
                o.update(kwargs)
                break
        else:
            orders.append(kwargs)
        try:
            with open(self._get_orders_file(), "w", encoding="utf-8") as f:
                json.dump(orders, f, ensure_ascii=False, indent=2)
        except Exception as e:
            self.print(f"[警告] 保存委托文件失败: {e}")

    def _update_order_file_status(self, order_ref: str, status, sys_id: str = "", volume_traded: int = 0, session_id: int = 0):
        """更新委托状态到共享文件（按 order_ref + session_id 匹配）"""
        if not os.path.exists(self._get_orders_file()):
            return
        try:
            with open(self._get_orders_file(), "r", encoding="utf-8") as f:
                orders = json.load(f)
            for o in orders:
                if o.get("order_ref") == order_ref and o.get("session_id") == session_id:
                    if status is not None:
                        o["order_status"] = status.decode() if isinstance(status, bytes) else status
                    if sys_id:
                        o["order_sys_id"] = sys_id
                    if volume_traded:
                        o["volume_traded"] = volume_traded
                    break
            with open(self._get_orders_file(), "w", encoding="utf-8") as f:
                json.dump(orders, f, ensure_ascii=False, indent=2)
        except Exception:
            pass

    # ------------------------------------------------------------------
    # 已知价永久缓存（磁盘持久化）
    # 次主力（SM701 等）30+ 分钟才一笔 tick，跨时段/跨日/跨重启必须能保留历史价，
    # 否则每个时段首 30 分钟都会因 md=None 永久平不掉超仓。
    # 按 env_name 单独文件隔离三个实例，防止互串写。
    # ------------------------------------------------------------------
    _LAST_KNOWN_PRICES_EXPIRE_SECONDS = 30 * 24 * 3600  # 30 天陈腐过期（避免几百年前的价永久占坑）

    def _get_last_known_prices_file(self) -> str:
        env = getattr(self, "env_name", "unknown") or "unknown"
        safe_env = "".join(c for c in str(env) if c.isalnum() or c in ("_", "-")) or "unknown"
        data_dir = os.path.join(PROJECT_ROOT, "data")
        os.makedirs(data_dir, exist_ok=True)
        return os.path.join(data_dir, f"last_known_prices_{safe_env}.json")

    def _load_last_known_prices(self) -> Dict[str, dict]:
        """启动时从磁盘读回上次的已知价缓存；文件不存在/损坏/过期条目全跳过。"""
        file_path = self._get_last_known_prices_file()
        if not os.path.exists(file_path):
            return {}
        try:
            with open(file_path, "r", encoding="utf-8") as f:
                raw = json.load(f)
        except Exception as e:
            self.print(f"[已知价缓存] 读取文件失败（自动忽略，本时段重新积累）: {e}")
            return {}
        if not isinstance(raw, dict):
            self.print("[已知价缓存] 文件结构不是 dict，忽略")
            return {}
        import math as _math
        now_ts = time.time()
        cutoff = now_ts - self._LAST_KNOWN_PRICES_EXPIRE_SECONDS
        cleaned: Dict[str, dict] = {}
        skipped_old = 0
        skipped_bad = 0
        for k, v in raw.items():
            if not isinstance(k, str) or not isinstance(v, dict):
                skipped_bad += 1
                continue
            try:
                ts_v = float(v.get("_ts", 0) or 0)
            except Exception:
                ts_v = 0.0
            # 30 天陈腐自动丢弃
            if ts_v > 0 and ts_v < cutoff:
                skipped_old += 1
                continue
            def _ff(x):
                try:
                    fv = float(x); return fv if _math.isfinite(fv) and 0 < fv < 1e9 else None
                except Exception:
                    return None
            lp = _ff(v.get("LastPrice"))
            b1 = _ff(v.get("BidPrice1"))
            a1 = _ff(v.get("AskPrice1"))
            if lp is None and b1 is None and a1 is None:
                skipped_bad += 1
                continue
            base = lp if lp is not None else (b1 if b1 is not None else a1)
            cleaned[str(k).strip().upper()] = {
                "LastPrice": float(base),
                "BidPrice1": float(b1) if b1 is not None else float(base),
                "AskPrice1": float(a1) if a1 is not None else float(base),
                "_ts": float(ts_v) if ts_v > 0 else float(now_ts),
            }
        if skipped_old or skipped_bad or len(cleaned) != len(raw):
            self.print(
                f"[已知价缓存] 读盘完成：读入 {len(raw)} 条 → 清理后 {len(cleaned)} 条"
                f"（陈腐过期丢弃 {skipped_old}、格式异常丢弃 {skipped_bad}）"
            )
        else:
            self.print(f"[已知价缓存] 读盘完成：恢复 {len(cleaned)} 条历史已知价（文件：{os.path.basename(file_path)}）")
        return cleaned

    def _flush_last_known_prices_now(self) -> bool:
        """同步刷盘（仅在 shutdown 退出时调用一次）。
        任何异常都吞掉，绝不影响 shutdown 主流程。
        """
        try:
            with self._last_known_prices_lock:
                snapshot = dict(getattr(self, "_last_known_prices", {}) or {})
            if not snapshot:
                return False
            file_path = self._get_last_known_prices_file()
            tmp_path = file_path + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(snapshot, f, ensure_ascii=False, indent=2)
            os.replace(tmp_path, file_path)
            self.print(f"[已知价缓存] 退出时同步刷盘：写入 {len(snapshot)} 条 → {os.path.basename(file_path)}")
            return True
        except Exception as e:
            try:
                self.print(f"[已知价缓存] 退出刷盘异常（忽略）: {e}")
            except Exception:
                pass
            return False

    def _flush_last_known_prices_async(self) -> None:
        """（保留但不再主动调用）后台线程异步刷盘：仅保留方法体作为兼容入口，不再在行情主线程里触发。
        真正持久化只在 shutdown 退出时走 _flush_last_known_prices_now，避免 tick 密集时频繁 I/O 导致 CPU 上升。
        """
        def _worker():
            try:
                with self._last_known_prices_lock:
                    snapshot = dict(getattr(self, "_last_known_prices", {}) or {})
                if not snapshot:
                    return
                file_path = self._get_last_known_prices_file()
                tmp_path = file_path + ".tmp"
                with open(tmp_path, "w", encoding="utf-8") as f:
                    json.dump(snapshot, f, ensure_ascii=False, indent=2)
                os.replace(tmp_path, file_path)
            except Exception:
                try:
                    self.print("[已知价缓存] 异步刷盘异常（忽略，下次再试）")
                except Exception:
                    pass
        try:
            t = threading.Thread(target=_worker, name="LkpFlush", daemon=True)
            t.start()
        except Exception:
            pass

    def _update_last_known_prices(self, contract: str, last_price=None, bid_price1=None, ask_price1=None, ts: float = None) -> bool:
        """更新一条已知价缓存（仅内存 + RLock 保护，**不触发任何 I/O**）。
        真正的磁盘持久化只在 shutdown() 退出时执行一次 _flush_last_known_prices_now()，
        避免主力合约 tick 密集时每笔都刷盘导致 CPU 上升。
        """
        try:
            import math as _math2
            def _ff(x):
                try:
                    fv = float(x); return fv if _math2.isfinite(fv) and 0 < fv < 1e9 else None
                except Exception:
                    return None
            lp = _ff(last_price)
            b1 = _ff(bid_price1)
            a1 = _ff(ask_price1)
            if lp is None and b1 is None and a1 is None:
                return False
            base = lp if lp is not None else (b1 if b1 is not None else a1)
            key = str(contract or "").strip().upper()
            if not key:
                return False
            ts_now = float(time.time()) if ts is None else float(ts)
            entry = {
                "LastPrice": float(base),
                "BidPrice1": float(b1) if b1 is not None else float(base),
                "AskPrice1": float(a1) if a1 is not None else float(base),
                "_ts": ts_now,
            }
            with self._last_known_prices_lock:
                prev = (getattr(self, "_last_known_prices", None) or {}).get(key)
                if (not prev or
                        abs(float(prev.get("LastPrice", 0) or 0) - float(entry["LastPrice"])) > 1e-9 or
                        abs(float(prev.get("BidPrice1", 0) or 0) - float(entry["BidPrice1"])) > 1e-9 or
                        abs(float(prev.get("AskPrice1", 0) or 0) - float(entry["AskPrice1"])) > 1e-9 or
                        (ts_now - float(prev.get("_ts", 0) or 0)) > 60):  # 1 分钟强制刷新时间戳（防止陈腐 30 天过期），仍不写盘
                    (getattr(self, "_last_known_prices", None) or {})[key] = entry
                    return True
            return False
        except Exception:
            return False

    # ------------------------------------------------------------------
    # 终极兜底：涨跌停超价平仓定价
    #   场景：Md 路由断流 + TD 查询也挂了 + 永久已知价也空，4 层全空时启用。
    #   逻辑：从任意路径（Md缓存/永久已知价/持仓SettlementPrice/合约静态涨跌停板估算）
    #         拿到 UpperLimitPrice / LowerLimitPrice，然后：
    #           - 平空（买入平仓）→ 限价=涨停价（确保排在买一最前，对手方排队优先）
    #           - 平多（卖出平仓）→ 限价=跌停价（确保排在卖一最前）
    #         为了避免「一字板打穿」反效果，再 -2 ticks（平空）或 +2 ticks（平多）保护。
    # ------------------------------------------------------------------

    def _get_limit_price_fallback(self, contract: str, pos_dir: int,
                                   info: dict = None, md: dict = None) -> Tuple[Optional[float], Optional[str]]:
        """获取「涨跌停超价平仓兜底限价」。

        Args:
            contract: 合约代码
            pos_dir: 2=多(需卖平)  3=空(需买平)
            info: _get_contract_info 返回的合约信息（含 PriceTick）
            md: 已有行情 dict（若含 UpperLimitPrice/LowerLimitPrice 直接用）

        Returns:
            (limit_price, note_str)；(None, None) 表示所有路径都拿不到
        """
        try:
            import math as _mfl
            def _fp(x):
                try:
                    v = float(x); return v if (_mfl.isfinite(v) and 0 < v < 1e9) else 0.0
                except Exception:
                    return 0.0

            price_tick = 0.0
            if info and isinstance(info, dict):
                price_tick = _fp(info.get("PriceTick")) or 0.0
            if price_tick <= 0:
                price_tick = 1.0

            # -------- 第 1 路：md dict 里直接带涨跌停价 --------
            upper = _fp(md.get("UpperLimitPrice")) if md and isinstance(md, dict) else 0.0
            lower = _fp(md.get("LowerLimitPrice")) if md and isinstance(md, dict) else 0.0

            # -------- 第 2 路：md_provider._quotes 原始缓存 --------
            if upper <= 0 or lower <= 0:
                _mdp = getattr(self, "_md_provider", None)
                if _mdp is not None:
                    try:
                        _ck = str(contract).strip().upper()
                        with _mdp._quotes_lock:
                            _raw = _mdp._quotes.get(_ck) or {}
                        if isinstance(_raw, dict):
                            if upper <= 0:
                                upper = _fp(_raw.get("UpperLimitPrice"))
                            if lower <= 0:
                                lower = _fp(_raw.get("LowerLimitPrice"))
                    except Exception:
                        pass

            # -------- 第 3 路：query_market_data force_td_fallback=True 走 TD --------
            if upper <= 0 or lower <= 0:
                try:
                    if hasattr(self, "query_market_data"):
                        _md2 = self.query_market_data(
                            contract, timeout=6, max_retries=1,
                            prefer_cached=False, force_td_fallback=True
                        )
                        if isinstance(_md2, dict) and _md2:
                            if upper <= 0:
                                upper = _fp(_md2.get("UpperLimitPrice"))
                            if lower <= 0:
                                lower = _fp(_md2.get("LowerLimitPrice"))
                            # 如果同时拿到了 LastPrice，也顺便回填永久已知价
                            try:
                                _lp = _fp(_md2.get("LastPrice"))
                                _bp = _fp(_md2.get("BidPrice1"))
                                _ap = _fp(_md2.get("AskPrice1"))
                                if _lp > 0 and hasattr(self, "_update_last_known_prices"):
                                    self._update_last_known_prices(
                                        contract, last_price=_lp, bid_price1=_bp, ask_price1=_ap
                                    )
                            except Exception:
                                pass
                except Exception:
                    pass

            note = (
                f"已拿到涨跌停价 UL={upper or 'N/A'} LL={lower or 'N/A'}"
                if upper > 0 and lower > 0 else f"涨跌停价不完整 UL={upper} LL={lower}"
            )

            # -------- 第 4 路：估算——从永久已知价/持仓结算价 × 估算停板比例 --------
            if upper <= 0 or lower <= 0:
                base_price = 0.0
                try:
                    _ck2 = str(contract).strip().upper()
                    _lkt = getattr(self, "_last_known_prices", None) or {}
                    _lk2 = _lkt.get(_ck2) or {}
                    if isinstance(_lk2, dict):
                        base_price = _fp(_lk2.get("LastPrice"))
                except Exception:
                    base_price = 0.0
                if base_price <= 0:
                    # 从持仓 detail 里拿 SettlementPrice / PreSettlementPrice / OpenPrice
                    try:
                        _det = self._get_position_detail(contract, pos_dir)
                        if isinstance(_det, dict):
                            base_price = _fp(_det.get("SettlementPrice")) or _fp(_det.get("PreSettlementPrice")) or _fp(_det.get("OpenPrice"))
                    except Exception:
                        base_price = 0.0
                if base_price > 0:
                    # 商品期权/期货常见停板比例：上期所金/银/铜铝等 10%~12%，保守取 8%
                    product_id = str(contract).strip().upper().rstrip("0123456789")
                    wide_products = {"AG", "AU", "CU", "AL", "ZN", "PB", "SN", "SS", "NI", "RB", "HC", "BU", "RU", "NR", "SP", "FU", "LU"}
                    ratio = 0.12 if product_id in wide_products else 0.10
                    upper = base_price * (1.0 + ratio)
                    lower = base_price * (1.0 - ratio)
                    note = (
                        f"⚠️ 未从接口拿到涨跌停价，基于基价{base_price:.4f}×±{int(ratio*100)}%估算: "
                        f"UL≈{upper:.4f} LL≈{lower:.4f}（误差不超几个tick即可成交）"
                    )

            if upper <= 0 or lower <= 0:
                return None, "所有涨跌停价路径均失败（Md/TD/结算价都空）"

            # ------- 方向映射： -------
            # 平多(pos_dir=2) → sell to close → 限价挂跌停价(LOWER)，确保排队最前，再 +2 tick 让一步
            # 平空(pos_dir=3) → buy to close  → 限价挂涨停价(UPPER)，确保排队最前，再 -2 tick 让一步
            if pos_dir == 2:
                raw = lower
                ticks = 2
                limit = raw + price_tick * ticks
                direction_note = "平多"
            else:
                raw = upper
                ticks = 2
                limit = raw - price_tick * ticks
                direction_note = "平空"

            # 钳位：别算到停板外
            limit = max(lower, min(upper, limit))
            # PriceTick 对齐
            if price_tick > 0:
                limit = round(round(limit / price_tick) * price_tick, 8)

            note_final = f"[涨跌停超价兜底] {direction_note}限价={limit:.4f} ({note})"
            return float(limit), note_final
        except Exception as e:
            try:
                return None, f"涨跌停超价兜底异常: {e}"
            except Exception:
                return None, None

    # ------------------------------------------------------------------
    # 持仓实际聚合历史快照（环形缓存）：F 总闸脏空兜底 + 真清仓放行
    # ------------------------------------------------------------------
    _POSITIONS_HISTORY_STALE_SECONDS = 60 * 60  # 1 小时以上陈腐条目自动丢弃（防止几天前的旧数据误兜）

    def _push_actual_positions_history(self, actual_agg_dict: dict) -> bool:
        """每次 actual_agg 聚合完成后调用，把快照写进环形缓存（CPU 优化：空聚合不遍历）。

        写盘策略：纯内存 RLock 保护，不触发任何 I/O；
        条目结构 (ts, snapshot_copy, n_contracts, total_hands)；
        容量超出时丢弃最旧条目；1 小时以上陈腐条目 append 时顺便清理。
        """
        try:
            now_ts = time.time()
            agg = actual_agg_dict or {}
            if not agg:
                total_hands = 0
                n_contracts = 0
                snap_list = []
            else:
                n_contracts = 0
                total_hands = 0
                snap_rows = []
                for k, v in agg.items():
                    if not isinstance(k, tuple) or len(k) < 2:
                        continue
                    try:
                        vol = int(v or 0)
                    except Exception:
                        vol = 0
                    if vol <= 0:
                        continue
                    vol_safe = int(vol) if vol > 0 else 0
                    if vol_safe <= 0:
                        continue
                    n_contracts += 1
                    total_hands += vol_safe
                    c_raw = k[0]
                    d_raw = k[1]
                    c_str = str(c_raw) if c_raw is not None else ""
                    try:
                        d_int = int(d_raw)
                    except Exception:
                        d_int = 0
                    snap_rows.append([c_str, d_int, vol_safe])
                snap_list = snap_rows
            cutoff = now_ts - self._POSITIONS_HISTORY_STALE_SECONDS
            cap = int(max(3, getattr(self, '_actual_positions_history_capacity', 8) or 8))
            lock = getattr(self, '_actual_positions_history_lock', None)
            if lock is None:
                lock = threading.RLock()
            with lock:
                buf = getattr(self, '_actual_positions_history', None) or []
                if buf:
                    cleaned = []
                    for row in buf:
                        if isinstance(row, (list, tuple)) and len(row) >= 4:
                            try:
                                if float(row[0] or 0) > cutoff:
                                    cleaned.append(row)
                            except Exception:
                                continue
                else:
                    cleaned = []
                if len(cleaned) >= cap:
                    cleaned = cleaned[len(cleaned)-cap+1:]
                cleaned.append((now_ts, snap_list, int(n_contracts), int(total_hands)))
                try:
                    object.__setattr__(self, '_actual_positions_history', cleaned)
                except Exception:
                    self._actual_positions_history = cleaned
            try:
                object.__setattr__(self, '_is_first_run', False)
            except Exception:
                try:
                    self._is_first_run = False
                except Exception:
                    pass
            return True
        except Exception:
            return False

    def _peek_actual_positions_history(self) -> list:
        """返回当前缓存快照的 copy，调用方不会污染内部缓冲区。"""
        try:
            with getattr(self, '_actual_positions_history_lock', None) or threading.RLock():
                buf = getattr(self, '_actual_positions_history', None) or []
                return [list(row) for row in buf]
        except Exception:
            return []

    # ------------------------------------------------------------------
    # 空账号快速跳过（性能优化）：源账号 target 空 + 跟单实际仓位已知空 → 不做查仓/查单
    # 严格对齐用户原话：「如果源账号的持仓为0，他的跟单账号可以不做去做任务操作，如巡检，查询持仓等，
    #                    如果跟单账号有持仓的才去做这个工作」
    # ------------------------------------------------------------------
    def _should_skip_on_source_empty(self, tag: str = "") -> tuple:
        """判断是否满足「源账号0仓+跟单账号已知0仓 → 本轮跳过」。

        Returns:
            (should_skip: bool, skip_reason: str)
        判定逻辑（全部满足才跳，任何一条不满足都走正常查仓/查单，保守不冒翻倍风险）：
          1) 非清仓模式（ratio == 0 模式不跳，真清仓需要精确对齐到 0）；
          2) 冷启动首轮不跳（self._is_first_run=True，至少得先查一次 CTP 把 actual 落到环形缓存里）；
          3) 源账号 target = 空；
          4) 跟单账号 actual = 已知空（最近 60 分钟内环形缓存最新条 total_hands==0）。
        """
        _tag = f"[{tag}]" if tag else ""
        try:
            ratio = float(getattr(self, '_position_ratio', 1.0))
            is_liquidate = abs(ratio) < 1e-9
            if is_liquidate:
                return False, f"{_tag} ratio=0 清仓模式，不启用空账号跳过"
            if bool(getattr(self, '_is_first_run', True)):
                return False, f"{_tag} 冷启动首轮，先查一次 CTP 打底环形缓存，不跳过"
            try:
                if not self._load_hold_std():
                    return False, f"{_tag} _load_hold_std 失败，不跳过（安全兜底走正常流程）"
                target = self._parse_hold_std() or {}
                src_n = len(target)
                if src_n == 0:
                    src_empty = True
                    src_total = 0
                else:
                    src_total = 0
                    for v in target.values():
                        try:
                            src_total += int(max(0, int(v or 0)))
                        except Exception:
                            continue
                    src_empty = src_total <= 0
            except Exception:
                return False, f"{_tag} 解析源标准持仓异常，不跳过（安全兜底）"
            if not src_empty:
                return False, f"{_tag} 源账号有仓位（{src_n}合约，{src_total}手），正常同步/巡检"
            buf = getattr(self, '_actual_positions_history', None) or []
            if not buf:
                return False, f"{_tag} 源空但跟单历史环形缓存为空（未成功查过 CTP），不跳过"
            now_ts = time.time()
            cutoff = now_ts - self._POSITIONS_HISTORY_STALE_SECONDS
            latest = None
            for i in range(len(buf) - 1, -1, -1):
                r = buf[i]
                if isinstance(r, (list, tuple)) and len(r) >= 4:
                    try:
                        if float(r[0] or 0) > cutoff:
                            latest = r
                            break
                    except Exception:
                        continue
            if latest is None:
                return False, f"{_tag} 源空但跟单环形缓存都超 {int(self._POSITIONS_HISTORY_STALE_SECONDS/60)} 分钟陈腐，不跳过"
            try:
                latest_total = int(latest[3]) if len(latest) >= 4 else -1
                latest_n = int(latest[2]) if len(latest) >= 3 else -1
                latest_ts = float(latest[0] or 0)
            except Exception:
                latest_total = -1
                latest_n = -1
                latest_ts = 0.0
            follower_empty = (latest_total <= 0 and latest_n <= 0)
            if not follower_empty:
                return False, f"{_tag} 源空但跟单仍有持仓（{int(latest_n)}合约，{int(latest_total)}手），正常同步/巡检"
            stale_min = (now_ts - latest_ts) / 60.0 if latest_ts > 0 else 0.0
            reason = (f"{_tag} 源账号空仓（{src_n}合约，{src_total}手）"
                      f" + 跟单账号已知空仓（{stale_min:.1f}分钟前真实查仓 0合约/0手），跳过本轮查仓查单")
            return True, reason
        except Exception:
            return False, f"{_tag} 判断异常，不跳过（安全兜底走正常流程）"

    def _fallback_actual_positions_from_history(self, max_stale_seconds: int = 900) -> dict:
        """当 query_positions 超时返回 None 时，从历史环形缓存取最新一条有效 actual_agg。

        返回值：actual_agg_dict（空 dict 表示没有可用 fallback）。
        max_stale_seconds 默认 15 分钟；超过时间的快照不用，防止隔夜或关盘后几小时还在用旧持仓。
        副作用：会把还原出来的持仓列表写回 self._actual_positions（让 _aggregate_actual_positions() 正常聚合），
                 否则聚合会读到空列表，相当于「查超时就当持仓 0」和原来的逻辑一样反而更危险。
        """
        try:
            buf = self._peek_actual_positions_history() or []
            if not buf:
                return {}
            now_ts = time.time()
            cutoff = now_ts - max(60, int(max_stale_seconds or 900))
            # 找最新的一条（时间倒序），时间 > cutoff 就用
            usable = [r for r in buf if isinstance(r, (list, tuple)) and len(r) >= 4 and float(r[0] or 0) > cutoff]
            if not usable:
                return {}
            latest = usable[-1]
            ts = float(latest[0] or 0)
            snap = latest[1] if len(latest) >= 2 else None
            n = int(latest[2]) if len(latest) >= 3 else 0
            v = int(latest[3]) if len(latest) >= 4 else 0
            agg = dict(self._snapshot_list_to_agg(snap) or {})
            if not agg:
                return {}
            # 还原成 self._actual_positions 列表（这样 _aggregate_actual_positions() 能正确读取合约方向和手数）
            restored_rows = []
            try:
                for (contract, direction), vol in agg.items():
                    d_str = "2" if int(direction or 0) == 2 else "3"
                    restored_rows.append({
                        "InstrumentID": str(contract or "").strip().upper(),
                        "PosiDirection": int(d_str),
                        "Position": int(max(0, int(vol or 0))),
                        "TodayPosition": int(max(0, int(vol or 0))),
                        "YdPosition": 0,
                    })
            except Exception:
                restored_rows = []
            if restored_rows:
                try:
                    object.__setattr__(self, '_actual_positions', list(restored_rows))
                except Exception:
                    self._actual_positions = list(restored_rows)
            stale_min = (now_ts - ts) / 60.0 if ts > 0 else 0.0
            _env_h = str(getattr(self, '_env_name', '') or '').strip() or None
            _uid_h = str(getattr(self, '_user_id', '') or '').strip() or None
            _bid_h = str(getattr(self, '_broker_id', '') or '').strip() or None
            _pre_h = "".join([p for p in [f"[{_env_h}]" if _env_h else None, f"[{_uid_h}]" if _uid_h else None] if p])
            _suf_h = f" (BrokerID={_bid_h}, InvestorID={_uid_h})" if (_bid_h or _uid_h) else ""
            _line_h = (
                f"[历史缓存-查仓超时兜底] 本次 query_positions 超时返回 None，用 {stale_min:.1f} 分钟前的历史快照继续执行："
                f"{n} 合约 / {v} 手{_suf_h}"
            )
            if _pre_h:
                _line_h = f"{_pre_h} {_line_h}"
            self.print(_line_h.rstrip())
            return dict(agg)
        except Exception:
            return {}

    @classmethod
    def _snapshot_list_to_agg(cls, snap_list) -> dict:
        """把 snap_list 还原成 actual_agg dict key=(contract, direction): volume"""
        out = {}
        if not snap_list:
            return out
        try:
            for row in snap_list or []:
                if not isinstance(row, (list, tuple)) or len(row) < 3:
                    continue
                c = str(row[0] or "").strip()
                try:
                    d = int(row[1])
                except Exception:
                    d = 0
                try:
                    v = int(max(0, int(row[2] or 0)))
                except Exception:
                    v = 0
                if c and d in (2, 3) and v > 0:
                    out[(c, d)] = v
        except Exception:
            pass
        return out

    # ------------------------------------------------------------------
    # CTP 查询健康度：连续超时后主动断线重连
    # ------------------------------------------------------------------
    def _on_query_timeout(self, source: str = "查询"):
        """查询超时计数器递增，达到阈值后触发 CTP 断线重连

        由 query_positions / query_orders 在检测到 Event.wait 超时时调用。
        线程安全。
        """
        with self._query_health_lock:
            self._consecutive_query_timeouts += 1
            count = self._consecutive_query_timeouts

        msg = f"[警告] {source} 连续超时次数: {count}/{self._MAX_CONSECUTIVE_QUERY_TIMEOUTS}"
        self.print(msg)

        # 第 2 次及以后发送飞书告警，避免首次抖动误报
        now = time.time()
        if count >= 2 and now - self._last_query_timeout_alert > 120:
            self._notify_async(f"⚠️ CTP 查询连续超时 {count} 次，准备断线重连")
            self._last_query_timeout_alert = now

        if count >= self._MAX_CONSECUTIVE_QUERY_TIMEOUTS:
            self.print(f"[错误] CTP 查询连续超时 {count} 次，触发断线重连")
            self._notify_async(f"🚨 CTP 查询连续超时 {count} 次，立即断线重连")
            self._reconnect_ctp()

    def _reset_query_health(self):
        """查询成功后重置超时计数器"""
        with self._query_health_lock:
            if self._consecutive_query_timeouts > 0:
                self.print(f"[恢复] CTP 查询恢复，重置连续超时计数（原 {self._consecutive_query_timeouts}）")
                self._consecutive_query_timeouts = 0

    def _reconnect_ctp(self):
        """主动关闭当前 CTP 连接，等待 5 秒后重建实例

        注意：
        1. 调用方必须先释放 _pos_query_lock 等外部锁，避免死锁。
        2. 旧实例的 shutdown 只停止内部线程；底层 Api.Release 由基类析构完成。
        3. 新实例创建后，通过外部 holder 替换 self。
        """
        self.print("[重连] 开始 CTP 断线重连流程...")
        try:
            self.shutdown()
        except Exception as e:
            self.print(f"[重连] 关闭旧实例异常（继续重连）: {e}")

        try:
            self._api.Release()
        except Exception as e:
            self.print(f"[重连] Release 旧 API 异常（忽略）: {e}")

        self.print("[重连] 等待 5 秒后重建连接...")
        time.sleep(5)

        # 通过同一配置重新初始化，保持当前对象身份以便外部 holder 引用不变
        try:
            self.print("[重连] 重新初始化 CTP...")
            super().__init__(conf=self._ctp_conf)
            # 重新启动监控线程
            self._start_replace_monitor()
            # 行情提供者与交易连接相互独立：行情实例由进程级共享缓存统一管理，
            # 交易断线重连不重建行情实例；仅在缺失时补取共享实例。
            md_front = (self._ctp_conf or {}).get("md")
            if md_front and not getattr(self, "_md_provider", None):
                try:
                    self.print(f"[行情] 重连后获取共享行情API提供者: {md_front}")
                    self._md_provider = MdQuoteProvider.get_shared(conf=self._ctp_conf, logger=self._logger)
                    if self._md_provider._login_ok:
                        self.print("[行情] 重连后共享行情API提供者已就绪")
                    else:
                        self.print(f"[行情] 重连后共享行情API提供者尚未登录成功: {getattr(self._md_provider, '_login_error', '')}")
                except Exception as e:
                    self.print(f"[行情] 重连后获取共享行情API提供者异常: {e}")
            self.print("[重连] CTP 断线重连完成")
            self._notify_async("✅ CTP 断线重连完成")
        except Exception as e:
            import traceback
            self.print(f"[重连异常] 重建 CTP 实例失败: {e}")
            self.print(traceback.format_exc())
            self._notify_async(f"❌ CTP 断线重连失败: {e}")
            raise

    # ------------------------------------------------------------------
    # 自动撤单重挂监控（未成交开仓委托超时后自动撤单并用最新对手价重挂）
    # ------------------------------------------------------------------
    def shutdown(self):
        """关闭管理器，停止后台监控线程"""
        self._stop_replace_monitor()
        # ---------- 已知价缓存仅在退出时刷一次盘（避免主力 tick 密集时频繁 I/O 拉高 CPU）----------
        # 磁盘持久化的目的只是跨时段/跨日/跨重启恢复，
        # 正常时段（8:59/13:00/21:00 三段启动 → 11:30/15:15/02:30 三段正常关闭）都走这里写盘，
        # 极端崩溃/断电场景下最多损失本时段新积累的已知价，下一时段从头再收即可，
        # 不会出任何资金风险，只是极个别次主力合约在"崩溃后首 30 分钟收新 tick 前"可能 md=None skip。
        self._flush_last_known_prices_now()
        if getattr(self, "_md_provider", None):
            try:
                # 共享实例：仅归还引用计数，引用归零时才真正释放底层行情 API，
                # 避免其中一个 manager 退出就把其它 manager 共用的行情连接拆掉。
                self._md_provider.release()
            except Exception as e:
                self.print(f"[行情] 归还行情API提供者异常: {e}")
            self._md_provider = None

    def _start_replace_monitor(self):
        """启动自动撤单重挂监控线程"""
        self.print(f"[监控] 尝试启动监控线程, 当前状态: thread={self._replace_monitor_thread}")
        if self._replace_monitor_thread and self._replace_monitor_thread.is_alive():
            self.print("[监控] 监控线程已在运行，跳过")
            return
        self._replace_stop_event.clear()
        self._replace_monitor_thread = threading.Thread(
            target=self._replace_monitor_loop, daemon=True,
            name="PositionSyncMonitor"
        )
        self._replace_monitor_thread.start()
        self.print("[监控] 自动撤单重挂监控线程已启动")

    def _stop_replace_monitor(self):
        """停止自动撤单重挂监控线程"""
        self._replace_stop_event.set()
        if self._replace_monitor_thread and self._replace_monitor_thread.is_alive():
            self._replace_monitor_thread.join(timeout=3)
        self.print("[监控] 自动撤单重挂监控线程已停止")

    def _replace_monitor_loop(self):
        """监控循环：每 CHECK_INTERVAL 秒做一次仓位对比，发现差异则同步。

        【启动时首轮回调优化】用户 9:00 启动后，不希望等 15 秒才开始第一轮巡检，
        所以改成：先立即跑一轮巡检，等它完成后再进入「wait 15s → 下一轮」的固定节奏。
        这样 9:00 启动 + 登录 3s 就绪，首轮巡检可以在 9:00:04 就完成差异检测。
        """
        self.print("[监控] 监控线程启动，立即执行首轮巡检（不等冷却）")
        CHECK_INTERVAL = 15  # 巡检心跳间隔（秒）；与 SYNC_COOLDOWN=15 配套，减少消息误导
        monitor_tag = f"{CHECK_INTERVAL}秒持仓巡检"
        _first_round_done = False
        while not self._replace_stop_event.is_set():
            # ---------- 首轮：不等，立即执行；后续轮次：按 CHECK_INTERVAL 等 ----------
            if not _first_round_done:
                _first_round_done = True
                # 首轮给个很短的等待（0.5s）：保证 mgr 的 __init__ InitConnect/ReqUserLogin 已经发出，
                # 避免极端情况下 CTP 回调还没回来就立刻查仓 -> 超时
                if not self._replace_stop_event.is_set():
                    self._replace_stop_event.wait(timeout=0.5)
            else:
                self._replace_stop_event.wait(CHECK_INTERVAL)

            if self._replace_stop_event.is_set():
                self.print("[监控] 收到停止信号，退出循环")
                break
            try:
                self.print(f"[监控] 开始{'首轮' if not _first_round_done else '下一轮'}巡检 (间隔 {CHECK_INTERVAL} 秒)")
                # 1. 先检查未成交委托是否需要撤单重挂
                self._check_and_replace_pending_orders()

                # 2. 做一次仓位对比
                self._check_position_diff(CHECK_INTERVAL=CHECK_INTERVAL, monitor_tag=monitor_tag)
                self.print("[监控] 本次巡检完成")
            except Exception as e:
                import traceback
                self.print(f"[监控异常] 监控检查出错: {e}")
                self.print(traceback.format_exc())

    def _check_position_diff(self, CHECK_INTERVAL: int = 15, monitor_tag: str = "持仓巡检"):
        """检查仓位差异，有差异则同步。monitor_tag 用于飞书通知标题，避免硬编码时间。"""
        lock_acquired = False
        # 获取锁，防止与 sync_and_trade 并发
        if self._sync_lock.acquire(blocking=True, timeout=5):
            lock_acquired = True
        else:
            self.print("[监控] 锁被占用，跳过本次检查")
            return

        try:
            # ========== 空账号快速跳过（源0仓+跟0仓 → 不查仓不查单）==========
            _skip_ok, _skip_reason = self._should_skip_on_source_empty("监控")
            _env_m = str(getattr(self, '_env_name', '') or '').strip() or None
            _uid_m = str(getattr(self, '_user_id', '') or '').strip() or None
            _bid_m = str(getattr(self, '_broker_id', '') or '').strip() or None
            _pre_m = "".join([p for p in [f"[{_env_m}]" if _env_m else None, f"[{_uid_m}]" if _uid_m else None] if p])
            _suf_m = f" (BrokerID={_bid_m}, InvestorID={_uid_m})" if (_bid_m or _uid_m) else ""

            def _fmt_m(s: str) -> str:
                if not s:
                    return ""
                body = f"{s}{_suf_m}".rstrip()
                return f"{_pre_m} {body}" if _pre_m else body
            if _skip_ok:
                _log_line = _fmt_m(f"[监控加速] {_skip_reason}") or ""
                if _log_line:
                    self.print(_log_line)
                return
            # ========== 空账号跳过结束 ==========

            # 查询 CTP 实际持仓
            positions = self.query_positions(timeout=15)

            if positions is None:
                # 15 秒巡检：查超时就用历史 15 分钟内快照继续对比，避免「锁被占用 5 秒 + 查询超时 → 连续丢多轮巡检，差异隐瞒不报」
                self.print(_fmt_m("[监控] 持仓查询超时返回 None，尝试用历史实际持仓快照继续对比") or "")
                fallback_agg = dict(self._fallback_actual_positions_from_history(max_stale_seconds=900) or {})
                if not fallback_agg:
                    self.print(_fmt_m("[监控] 无可用历史快照，本次巡检跳过") or "")
                    return
                self._positions_source_tag = "fallback_history_monitor"
            else:
                self._positions_source_tag = "live_monitor"

            # 加载标准持仓
            if not self._load_hold_std():
                self.print("[监控] 加载标准持仓失败")
                return

            # 查询在途委托，用于计算有效持仓
            # 超时从 10s 降到 5s：日志显示查单经常卡满 10s 超时。
            # 超时则跳过本轮巡检：差异检测需要准确的在途数据，内存 _orders 可能有状态延迟
            # （已成交但 OnRtnOrder 未推送），用不准确的数据兜底可能误判。跳过一轮最多延迟 15s，
            # 同步阶段会重新查单，不影响最终对齐。
            ctp_orders = self.query_orders(timeout=5, only_pending=True, today_only=True)
            if ctp_orders is None:
                self.print(_fmt_m("[监控] 在途委托查询超时(5s)，跳过本轮巡检，等下一轮") or "")
                return
            ctp_orders = ctp_orders or []
            pending_map = self._build_pending_map(ctp_orders)

            # 聚合持仓（传入本次查仓返回的快照，保证聚合源与本次查询严格一致；
            #  positions 为 None 的超时兜底分支会自动读 _fallback 还原后的 self._actual_positions）
            actual_agg = self._aggregate_actual_positions(positions)
            target = self._parse_hold_std()

            # 计算有效持仓 = 实际持仓 + 在途开仓委托
            # 🧩 组合单在途（InstrumentID=组合代码）展开到两腿：开仓加、平仓减，
            #    与 _do_sync 步骤8 口径保持一致，避免巡检误判缺额触发重复组合报单。
            combo_legs_pending = self._expand_combo_pending_to_legs(pending_map)
            effective_actual = {}
            for key in set(actual_agg.keys()) | set(target.keys()):
                contract, direction = key
                a_vol = actual_agg.get(key, 0)
                pending_open = pending_map.get((contract.upper(), direction, True), 0)
                combo_open = combo_legs_pending.get((contract.upper(), direction, True), 0)
                combo_close = combo_legs_pending.get((contract.upper(), direction, False), 0)
                effective_actual[key] = a_vol + pending_open + combo_open - combo_close

            # 计算差异（使用有效持仓，避免在途开仓被错误判断）
            # 同时过滤当前非交易时段的合约；_skip_trading_time_check=True（7x24/simu/--force/--skip-time-check）则整段跳过不丢合约。
            all_contracts = set(contract for contract, _ in set(target.keys()) | set(effective_actual.keys()))
            non_trading_contracts = set()
            if not bool(getattr(self, '_skip_trading_time_check', False)):
                trading_status = get_contracts_trading_status(list(all_contracts))
                non_trading_contracts = {c.upper() for c, trading in trading_status.items() if not trading}
            elif all_contracts:
                _line_s = _fmt_m(f"[巡检] _skip_trading_time_check=True：跳过交易时段过滤（7x24/simu/--force），共 {len(all_contracts)} 个合约参与对比") or ""
                if _line_s:
                    self.print(_line_s)

            missing = []
            excess = []
            for key, t_vol in target.items():
                contract, direction = key
                if contract.upper() in non_trading_contracts:
                    continue
                effective_vol = effective_actual.get(key, 0)
                if t_vol > effective_vol:
                    missing.append({
                        "contract": contract,
                        "direction": "buy" if direction == 2 else "sell",
                        "volume": t_vol - effective_vol,
                    })

            for key, effective_vol in effective_actual.items():
                contract, direction = key
                if contract.upper() in non_trading_contracts:
                    continue
                t_vol = target.get(key, 0)
                if effective_vol > t_vol:
                    excess.append({
                        "contract": contract,
                        "direction": direction,
                        "volume": effective_vol - t_vol,
                    })

            skipped_sorted = sorted(non_trading_contracts)

            if missing or excess:
                # 有差异，发送通知并执行同步
                lines = [f"🔄 {monitor_tag}检测到仓位差异，准备同步：{_suf_m}".rstrip()]
                if _pre_m:
                    lines[0] = f"{_pre_m} {lines[0]}"
                if missing:
                    total_missing = sum(mo["volume"] for mo in missing)
                    lines.append(f"📈 缺额开仓 ({len(missing)} 个合约，共 {total_missing} 手):")
                    for mo in missing[:5]:
                        d = "买" if mo["direction"] == "buy" else "卖"
                        lines.append(f"  {mo['contract']} {d} {mo['volume']}手")
                    if len(missing) > 5:
                        lines.append(f"  ... 等共 {len(missing)} 个")
                if excess:
                    total_excess = sum(eo["volume"] for eo in excess)
                    lines.append(f"📉 超额平仓 ({len(excess)} 个合约，共 {total_excess} 手):")
                    for eo in excess[:5]:
                        d = "多" if eo["direction"] == 2 else "空"
                        lines.append(f"  {eo['contract']} {d} {eo['volume']}手")
                    if len(excess) > 5:
                        lines.append(f"  ... 等共 {len(excess)} 个")
                if skipped_sorted:
                    lines.append(f"⏸️ 以下 {len(skipped_sorted)} 个合约当前非交易时段，已跳过对齐：")
                    lines.append(f"  {', '.join(skipped_sorted)}")

                self._notify_async("\n".join(lines))
                self.print((_fmt_m(f"[监控] {monitor_tag} 检测到仓位差异: 缺额 {len(missing)} 个，超额 {len(excess)} 个，跳过 {len(skipped_sorted)} 个") or "").strip())

                # 执行同步（已持有锁，传入 lock_held=True）
                self._do_sync(trade_volume=1, lock_held=True)
            else:
                # 无差异也要发送定期通知，让用户知道系统一直在检查
                # 只统计当前可交易合约的手数，避免非交易时段合约导致误报不一致
                total_target = sum(
                    t for (contract, _), t in target.items()
                    if contract.upper() not in non_trading_contracts
                )
                total_actual = sum(
                    a for (contract, _), a in actual_agg.items()
                    if contract.upper() not in non_trading_contracts
                )
                all_total_target = sum(t for t in target.values())
                all_total_actual = sum(a for a in actual_agg.values())

                if total_target != total_actual:
                    # 逐合约方向列出手数差：diff = 标准 - 实际（负数=实际比标准多，正数=实际比标准少 缺额）
                    # 先统计「可交易合约」的差异：与上面 total_target/total_actual 口径对齐
                    diff_lines = []
                    all_keys = set(target.keys()) | set(actual_agg.keys())
                    for key in sorted(all_keys, key=lambda k: (str(k[0]).upper(), int(k[1]) if isinstance(k, tuple) and len(k) >= 2 else 0)):
                        if not (isinstance(key, tuple) and len(key) >= 2):
                            continue
                        contract, direction = key
                        if str(contract).upper() in non_trading_contracts:
                            continue
                        t_vol = int(target.get(key, 0) or 0)
                        a_vol = int(actual_agg.get(key, 0) or 0)
                        diff = int(t_vol - a_vol)
                        if diff == 0:
                            continue
                        d_tag = "买" if direction == 2 else "卖"
                        diff_lines.append(f"  {contract} {d_tag}: 标准{t_vol} 实际{a_vol} 差{diff:+d}手")
                    diff_preview = ""
                    if diff_lines:
                        MAX_SHOW = 15
                        shown = diff_lines[:MAX_SHOW]
                        rest = len(diff_lines) - MAX_SHOW
                        shown.append(f"  ... 共 {len(diff_lines)} 个合约有差异" if rest > 0 else f"  共 {len(diff_lines)} 个合约有差异")
                        diff_preview = "\n差异明细（可交易，diff=标准-实际，+缺/-超）:\n" + "\n".join(shown)
                    header = f"⚠️ {monitor_tag}{_suf_m}".rstrip()
                    if _pre_m:
                        header = f"{_pre_m} {header}"
                    self._notify_async(
                        f"{header}\n"
                        f"可交易合约: 标准 {total_target} 手, 实际 {total_actual} 手\n"
                        f"全部合约: 标准 {all_total_target} 手, 实际 {all_total_actual} 手\n"
                        f"状态: 手数不一致 ⚠️{diff_preview}"
                    )
                    self.print((_fmt_m(f"[监控] {monitor_tag}: 手数不一致 (可交易标准:{total_target} vs 实际:{total_actual}，差异合约数={len(diff_lines)})") or "").strip())
                else:
                    lines = [
                        f"✅ {monitor_tag}{_suf_m}".rstrip(),
                        f"当前可交易合约: 标准 {total_target} 手, 实际 {total_actual} 手",
                        f"全部合约: 标准 {all_total_target} 手, 实际 {all_total_actual} 手",
                        f"状态: 当前交易时段内仓位一致 ✓",
                    ]
                    if _pre_m:
                        lines[0] = f"{_pre_m} {lines[0]}"
                    if skipped_sorted:
                        lines.append(f"⏸️ 以下 {len(skipped_sorted)} 个合约当前非交易时段，已跳过对齐：")
                        lines.append(f"  {', '.join(skipped_sorted)}")
                    self._notify_async("\n".join(lines))
                    self.print((_fmt_m(f"[监控] {monitor_tag}: 当前交易时段内仓位一致") or "").strip())

        except Exception as e:
            import traceback
            self.print(f"[监控] 检查仓位差异异常: {e}")
            traceback.print_exc()
        finally:
            if lock_acquired:
                self._sync_lock.release()

    def _next_order_ref(self) -> str:
        with self._order_lock:
            self._order_ref_seq += 1
            # OrderRef 上限 12 字符：PSM(3) + 账户唯一标签(3) + 序号(6)；
            # 序号取模保证不超 6 位（>6 位会使总长 >12，赋值 CTP char[13] 字段会抛 TypeError）。
            tag = getattr(self, '_order_ref_tag', '') or "NA0"
            return f"PSM{tag}{self._order_ref_seq % 1000000:06d}"

    # 占位实现：子类(PositionManagerUI / PositionSyncManager) 覆盖真正的撤单重挂逻辑
    def _check_and_replace_pending_orders(self):
        """扫描未成交委托（含开平仓），超时则撤单并用最新对手价重挂。

        passive_mode=True 的开仓委托：
            - 单条挂单 < _passive_wait_seconds（默认 300s）：不撤、不改、不重挂；
            - 超时后才允许撤单，且新价用"逐档咬盘口 +1tick（buy: bid+tick, sell: ask-tick）"而非直接追对手价。
        """
        return

    def _update_hold_json_file(self):
        """使用已查询的持仓数据更新 hold.json 文件"""
        pass

    def _schedule_hold_update(self):
        """安排异步持仓更新（避免阻塞成交回报）"""
        # 使用定时器，延迟 2 秒后执行，给批量成交留出时间
        def _delayed_update():
            try:
                self._update_hold_json_from_ctp_async()
            except Exception:
                pass
        # 只在还没有待执行的更新时安排新任务
        if not getattr(self, '_hold_update_scheduled', False):
            self._hold_update_scheduled = True
            threading.Timer(2.0, _delayed_update).start()

    def _update_hold_json_from_ctp_async(self):
        """从 CTP 异步查询持仓并更新 hold.json（供成交回报调用）"""
        try:
            positions = self.query_positions(timeout=5)
            if positions is None:
                self.print("[异步更新hold] 持仓查询失败")
                return

                # 聚合持仓
                aggregated = {}
                for pos in positions:
                    contract = pos.get("InstrumentID", "")
                    if not contract:
                        continue

                    today_vol = int(pos.get("TodayPosition", 0) or 0)
                    yd_vol = int(pos.get("YdPosition", 0) or 0)
                    total_vol = today_vol + yd_vol
                    if total_vol == 0:
                        continue

                    pos_dir = pos.get("PosiDirection", 0)
                    if pos_dir == 2:
                        direction = "买"
                    elif pos_dir == 3:
                        direction = "卖"
                    else:
                        continue

                    key = (contract, direction)
                    aggregated[key] = aggregated.get(key, 0) + total_vol

                # 转换为 hold.json 格式
                hold_rows = []
                for (contract, direction), volume in aggregated.items():
                    hold_rows.append({
                        "合约ID": contract,
                        "买/卖": direction,
                        "手数": str(volume),
                        "来源": "CTP成交回报"
                    })

                # 写入 hold.json
                hold_json_path = os.path.join(
                    os.path.dirname(os.path.abspath(__file__)),
                    '..', 'order-check', 'hold.json'
                )
                with open(hold_json_path, 'w', encoding='utf-8') as f:
                    json.dump(hold_rows, f, ensure_ascii=False, indent=2)
                self.print(f"[异步更新hold] 已更新（共 {len(hold_rows)} 条）")
        except Exception as e:
            self.print(f"[异步更新hold] 异常: {e}")
        finally:
            self._hold_update_scheduled = False

    def _update_hold_json_from_ctp(self):
        """从 CTP 查询持仓并更新 hold.json（保留用于其他场景）"""
        pass

    def cancel_order(self, order_ref: str) -> bool:
        """撤单 - 子类实现"""
        return False

    def query_market_data(self, instrument_id: str, timeout: int = 5) -> Optional[dict]:
        """查询行情数据 - 子类实现"""
        return None

    def query_positions(self, timeout: int = 10, retries: int = 1, blocking: bool = True) -> Optional[List[dict]]:
        """查询持仓 - 子类实现"""
        return None

    def query_orders(
        self, timeout: int = 10, only_pending: bool = False, today_only: bool = True
    ) -> Optional[List[dict]]:
        """查询委托 - 子类实现"""
        return None