# -*- coding: utf-8 -*-
"""
持仓同步管理器

功能:
- 首次建仓：账户空仓时，按 hold-std.json / initial_positions.json 买入建仓（含30秒超时撤单重发）
- 持仓对比：对比账户实际持仓与 hold-std.json，不一致时自动补单/平仓（默认30分钟冷却，防TTS/线上来回切）
- 委托执行：从 signal.json 读取新增委托，在 CTP 上执行限价单（不自动撤单）
- 支持通过 main_contracts.json 自动查找合约所属交易所及 PriceTick

用法:
    from trading.position_sync.position_sync_manager import PositionSyncManager
    mgr = PositionSyncManager(hold_std_path, main_contracts_path)
    mgr.sync_and_trade()          # 建仓 + 持仓对比（首次建仓后每30分钟执行一次）
    mgr.execute_orders(signal_path)  # 执行委托（仅提交，不撤单）
    del mgr  # 释放CTP连接

模块结构:
- constants.py: 交易时段配置常量
- base.py: CTP基类 + 初始化，包含CTP回调
- data.py: 数据加载（合约信息、持仓标准文件、交易时段判断）
- market.py: 行情持仓查询
- order_ops.py: 订单操作（在途委托处理）
- sync.py: 同步逻辑（主方法、委托执行）
- position_sync_manager.py: 主入口，重新组装所有功能
"""

import os
import sys
import time
import traceback

# 把项目根目录加入路径
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

# 导入各个模块的类
from .base import PositionSyncManagerBase
from .data import PositionSyncManagerData
from .market import PositionSyncManagerMarket
from .order_ops import PositionSyncManagerOrderOps
from .sync import PositionSyncManagerSync


class PositionSyncManager(
    PositionSyncManagerData,
    PositionSyncManagerMarket,
    PositionSyncManagerOrderOps,
    PositionSyncManagerSync,
    PositionSyncManagerBase,
):
    """持仓同步管理器：通过多继承组合各个功能模块

    继承顺序（按优先级，从左到右）：
    1. PositionSyncManagerData - 数据加载
    2. PositionSyncManagerMarket - 行情持仓查询
    3. PositionSyncManagerOrderOps - 订单操作
    4. PositionSyncManagerSync - 同步逻辑
    5. PositionSyncManagerBase - CTP基类、初始化、CTP回调
    """
    pass


# ----------------------------------------------------------------------
# 便捷函数
# ----------------------------------------------------------------------
def run_position_sync(
    hold_std_path: str,
    main_contracts_path: str,
    trade_volume: int = 1,
    timeout: int = 30,
    conf=None,
    env_name: str = None,
    logger=None,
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
    passive_mode: bool = False,
    passive_wait_seconds: int = 300,
    # passive「弱队改吃单」阈值：排队量(手) / 预估成交时间(秒)，<=0 关闭对应规则
    passive_queue_max: float = 1000,
    passive_time_max: float = 30.0,
    # 期权跟单开关：默认 False=屏蔽源账户期权持仓（不跟开、也不参与实际持仓对齐）
    allow_option: bool = False,
    # 源账户标识 + 只跟新增（只跟源账户相对基准快照的新增持仓，老仓不跟）
    source_account: str = None,
    follow_new_only: bool = False,
    # 只跟新增的基准粒度（False=按源账户共享；True=按目标账户各自独立）
    follow_new_only_per_target: bool = False,
    # 套利不跟单：True=命中已识别套利对子两腿时不跟单（剔除并平掉老仓）；False=豁免非主流通过滤并正常跟单
    arb_no_follow: bool = False,
    target_user_id: str = None,
    # 7x24/simu/--force/--skip-time-check：跳过交易时段限制，非开盘时间也能提交委托
    skip_trading_time_check: bool = False,
) -> bool:
    """便捷函数：单次运行持仓同步（同步方式）"""
    mgr = None
    try:
        print(f"[run_position_sync] 创建 PositionSyncManager...")
        print(f"  hold_std_path={hold_std_path}")
        print(f"  main_contracts_path={main_contracts_path}")
        print(f"  position_ratio={position_ratio}")
        if exclude_products:
            print(f"  exclude_products={list(exclude_products)}")
        if exclude_contracts:
            print(f"  exclude_contracts={list(exclude_contracts)}")
        if allow_contract_level:
            print(f"  allow_contract_level={sorted(allow_contract_level)}")
        if deny_products:
            print(f"  deny_products={sorted(deny_products)}")
        print(f"  passive_mode={passive_mode}, passive_wait_seconds={passive_wait_seconds}s")
        print(f"  passive_queue_max={passive_queue_max}手, passive_time_max={passive_time_max}s（弱队改吃单阈值，<=0 关闭）")
        print(f"  source_account={source_account}, follow_new_only={follow_new_only}")
        print(f"  arb_no_follow={arb_no_follow}（True=命中套利对子两腿时不跟单）")
        print(f"  skip_trading_time_check={skip_trading_time_check}（7x24/simu/--force 模式建议=True）")
        mgr = PositionSyncManager(
            hold_std_path=hold_std_path,
            main_contracts_path=main_contracts_path,
            conf=conf,
            env_name=env_name,
            position_ratio=position_ratio,
            exclude_products=exclude_products,
            exclude_contracts=exclude_contracts,
            allow_contract_level=allow_contract_level,
            deny_products=deny_products,
            big_notional_exemption=big_notional_exemption,
            min_qty_hand=min_qty_hand,
            min_notional=min_notional,
            random_delay_enabled=random_delay_enabled,
            random_delay_max_ms=random_delay_max_ms,
            main_by_product_path=main_by_product_path,
            passive_mode=passive_mode,
            passive_wait_seconds=passive_wait_seconds,
            passive_queue_max=passive_queue_max,
            passive_time_max=passive_time_max,
            allow_option=allow_option,
            skip_trading_time_check=skip_trading_time_check,
            source_account=source_account,
            follow_new_only=follow_new_only,
            follow_new_only_per_target=follow_new_only_per_target,
            arb_no_follow=arb_no_follow,
            target_user_id=target_user_id,
            logger=logger,
        )
        if logger:
            mgr.set_logger(logger)
        print(f"[run_position_sync] PositionSyncManager 创建成功，调用 sync_and_trade...")
        result = mgr.sync_and_trade(
            trade_volume=trade_volume, timeout=timeout, position_ratio=position_ratio
        )
        print(f"[run_position_sync] sync_and_trade 返回: {result}")
        return result
    except Exception as e:
        print(f"[异常] 持仓同步过程中出错: {e}")
        traceback.print_exc()
        return False
    finally:
        if mgr is not None:
            try:
                mgr.shutdown()
            except Exception:
                pass
            try:
                del mgr
            except Exception:
                pass


def run_position_sync_loop(
    hold_std_path: str,
    main_contracts_path: str,
    trade_volume: int = 1,
    conf=None,
    env_name: str = None,
    logger=None,
    stop_event=None,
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
    source_account: str = None,
    target_user_id: str = None,
    runtime_config_resolver=None,
    passive_mode: bool = False,
    passive_wait_seconds: int = 300,
    # passive「弱队改吃单」阈值：排队量(手) / 预估成交时间(秒)，<=0 关闭对应规则
    passive_queue_max: float = 1000,
    passive_time_max: float = 30.0,
    # 期权跟单开关：默认 False=屏蔽源账户期权持仓（不跟开、也不参与实际持仓对齐）；
    # 目标账户配置 allowOption=1 时为 True，期权按普通合约跟单。
    allow_option: bool = False,
    # 只跟新增：True=只跟源账户相对基准快照的新增持仓（老仓不跟），可被热加载覆盖
    follow_new_only: bool = False,
    # 只跟新增的基准粒度：False=按源账户共享一份（默认，兼容旧配置）；
    # True=按「源账户+目标账户」各自独立一份基准，新接入的目标账户从自己首轮起算。
    follow_new_only_per_target: bool = False,
    # 套利不跟单：True=命中已识别套利对子两腿时不跟单（剔除并平掉老仓），可被热加载覆盖
    arb_no_follow: bool = False,
    # 7x24/simu/--force/--skip-time-check：跳过交易时段限制，非开盘时间也能提交委托
    skip_trading_time_check: bool = False,
    # 【启动时首轮同步延迟】进程起来后，等多少秒再做首次 sync_and_trade（防止CTP登录还没完成就查仓超时）
    #   - 推荐 9:00 启动 + 2~5s；8:55 启动 + 30~60s；
    #   - 默认 5 秒（保守兜底，登录一般 3s 内完成）
    first_sync_delay_seconds: int = 5,
    # 【CTP 登录就绪等待最长时间】first_sync_delay 到了之后，如果 md/td 登录回调还没回来，
    #   最多再等 max_login_wait_seconds 秒，超时就不卡了直接进入首轮同步（查仓失败会走正常 retry 链路）
    max_login_wait_seconds: int = 20,
) -> bool:
    """持续运行持仓同步循环（保持 CTP 连接，持续接收成交回报）

    逻辑：
    1. 登录 CTP，建立连接
    2. 首次同步：对比 hold-std.json 与实际持仓，提交差异委托
    3. 持续监控：发现 hold-std.json 更新时执行同步
       3a. 在每次 tick 前，按 HOT_RELOAD_INTERVAL 秒调用 runtime_config_resolver(...)
           热加载最新配置（ratio/exclude/allow_level/deny/min_qty/min_notional/random/passive），
           并通过 mgr.apply_runtime_target_config 动态生效
    4. 永不关闭连接：保持长连接直到收到 stop_event

    Args:
        hold_std_path: 标准持仓文件路径
        main_contracts_path: 主力合约配置路径（旧格式 list，main_contracts.json）
        main_by_product_path: 新格式 by_product 路径（main_contracts_by_product.json，含 main/main2/main3 + volume_multiple）
        trade_volume: 交易手数
        conf: CTP 配置
        env_name: 环境名称
        logger: 日志记录器
        stop_event: 停止事件（threading.Event），设为 None 则一直运行
        position_ratio: 持仓同步比例（启动初始值，运行时可被热加载覆盖）
        exclude_products: 初始排除品种（如 {"SC","FG"}，可被热加载覆盖）
        allow_contract_level: 允许跟单的合约级别 {"main","main2"}，可被热加载覆盖
        deny_products: 追加黑名单（叠加全局，可被热加载覆盖）
        big_notional_exemption: 大单豁免阈值（元，非主流通合约>=该值仍放行）
        min_qty_hand: 单合约最低手数阈值（低于跳过，防探单）
        min_notional: 单合约最低成交额阈值（元，低于跳过，防探单）
        random_delay_enabled: 下单前随机延迟开关
        random_delay_max_ms: 随机延迟最大毫秒数
        passive_mode: 被动挂单模式开关（套利跟单账户用，True=排队价挂单，5分钟内不撤）
        passive_wait_seconds: 被动模式下的排队等待窗口秒数（默认300=5分钟）
        passive_queue_max: 被动模式「弱队改吃单」排队量阈值（手，默认1000；<=0 关闭该规则）
        passive_time_max: 被动模式「弱队改吃单」预估成交时间阈值（秒，默认30；<=0 关闭该规则）
        follow_new_only: 只跟新增开关（True=只跟源账户相对基准快照的新增持仓，老仓不跟）
        follow_new_only_per_target: 只跟新增的基准粒度（False=按源账户共享；True=按目标账户各自独立）
        source_account: 源账号，用于热加载定位 + 「只跟新增」基准文件名
        target_user_id: 目标账号，用于热加载定位 + 按目标账户独立时的基准文件名
        runtime_config_resolver: callable(source, user) -> 15-tuple
                                 (ratio, exclude, exclude_contracts, allow_level, deny,
                                  min_qty, min_notional, rnd_enabled, rnd_max_ms,
                                  passive_mode, passive_wait_seconds,
                                  allow_option, follow_new_only, arb_no_follow, matched_target)
                                 返回 None 表示保持当前值不变。
    Returns:
        bool: 是否正常结束
    """
    import threading
    import os
    import time as _t
    mgr = None

    def _log(msg):
        if logger:
            logger.info(msg)
        print(msg)

    try:
        _log(f"[同步] 创建 PositionSyncManager...")
        _log(f"  hold_std_path={hold_std_path}")
        _log(f"  main_contracts_path={main_contracts_path}")
        _log(f"  main_by_product_path={main_by_product_path}")
        _log(f"  position_ratio={position_ratio}")
        _log(f"  big_notional_exemption={big_notional_exemption}")
        _log(f"  source_account={source_account}, target_user_id={target_user_id}")
        _log(f"  runtime_config_resolver={'enabled' if runtime_config_resolver else 'disabled'}")
        if exclude_products:
            _log(f"  exclude_products={list(exclude_products)}")
        if exclude_contracts:
            _log(f"  exclude_contracts={list(exclude_contracts)}")
        if allow_contract_level:
            _log(f"  allow_contract_level={sorted(allow_contract_level)}")
        if deny_products:
            _log(f"  deny_products={sorted(deny_products)}")
        if min_qty_hand:
            _log(f"  min_qty_hand={min_qty_hand}")
        if min_notional:
            _log(f"  min_notional={min_notional}")
        _log(f"  random_delay={random_delay_enabled}@{random_delay_max_ms}ms")
        _log(f"  passive_mode={passive_mode}@{passive_wait_seconds}s")
        _log(f"  passive弱队改吃单阈值: 排队量≥{passive_queue_max}手 或 预估成交>{passive_time_max}s（<=0 关闭对应规则）")
        _log(f"  allow_option={allow_option}（{'跟单期权' if allow_option else '默认屏蔽源账户期权持仓'}）")
        _log(f"  follow_new_only={follow_new_only}（{'只跟新增持仓，源账户老仓不跟' if follow_new_only else '默认照抄源账户全部持仓'}）")
        _log(f"  follow_new_only_per_target={follow_new_only_per_target}（{'基准按目标账户各自独立' if follow_new_only_per_target else '基准按源账户共享'}）")
        _log(f"  skip_trading_time_check={skip_trading_time_check}（7x24/simu/--force 模式=True，非开盘时间仍允许对齐和提交委托）")
        try:
            _first_d_s = int(first_sync_delay_seconds or 0)
        except Exception:
            _first_d_s = 5
        if _first_d_s < 0:
            _first_d_s = 0
        if _first_d_s > 600:
            _first_d_s = 600  # 最多等 10 分钟，防止填错参数卡死
        try:
            _max_login_s = int(max_login_wait_seconds or 0)
        except Exception:
            _max_login_s = 20
        if _max_login_s < 0:
            _max_login_s = 0
        if _max_login_s > 120:
            _max_login_s = 120
        _log(f"  first_sync_delay={_first_d_s}s（首轮同步前的延迟，保证CTP登录完成）")
        _log(f"  max_login_wait={_max_login_s}s（登录就绪最多再补等多少秒，超时直接进）")

        mgr = PositionSyncManager(
            hold_std_path=hold_std_path,
            main_contracts_path=main_contracts_path,
            conf=conf,
            env_name=env_name,
            position_ratio=position_ratio,
            exclude_products=exclude_products,
            exclude_contracts=exclude_contracts,
            allow_contract_level=allow_contract_level,
            deny_products=deny_products,
            big_notional_exemption=big_notional_exemption,
            min_qty_hand=min_qty_hand,
            min_notional=min_notional,
            random_delay_enabled=random_delay_enabled,
            random_delay_max_ms=random_delay_max_ms,
            main_by_product_path=main_by_product_path,
            passive_mode=passive_mode,
            passive_wait_seconds=passive_wait_seconds,
            passive_queue_max=passive_queue_max,
            passive_time_max=passive_time_max,
            allow_option=allow_option,
            skip_trading_time_check=skip_trading_time_check,
            source_account=source_account,
            follow_new_only=follow_new_only,
            follow_new_only_per_target=follow_new_only_per_target,
            arb_no_follow=arb_no_follow,
            target_user_id=target_user_id,
            logger=logger,
        )
        if logger:
            mgr.set_logger(logger)

        _log(f"[同步] PositionSyncManager 创建成功，开始监控...")

        # ============== 【首轮同步前延迟 + CTP 登录就绪等待】==============
        # 说明：PositionSyncManager.__init__ 会做 InitConnect → OnFrontConnected → ReqUserLogin，
        # 这些回调最快 1~2s、慢的融航柜台可能 5~10s 才回来。
        # 先按 first_sync_delay_seconds 等一等（用户可传 --first-sync-delay=2/5/30）；
        # 时间到了之后再看 md 登录是否完成（_md_provider._login_ok），没完成就最多再补等 max_login_wait_seconds。
        # 最后超时还没登录完，也不阻塞，直接进首轮同步（查仓超时会走正常 query_positions 的 retry 链路，最多 attempt=2/3 成功）。
        if _first_d_s > 0:
            _log(f"[同步] 首轮同步等待 {_first_d_s}s（CTP Init + 登录回调中）...")
            for _ in range(max(1, _first_d_s)):
                if stop_event is not None and stop_event.is_set():
                    _log("[同步] 首轮等待期间收到停止信号，退出")
                    return True
                time.sleep(1)
        _md_login_ok = False
        try:
            _md_prov = getattr(mgr, "_md_provider", None)
            if _md_prov is not None:
                _md_login_ok = bool(getattr(_md_prov, "_login_ok", False))
        except Exception:
            _md_login_ok = False
        if (not _md_login_ok) and _max_login_s > 0:
            _log(f"[同步] first_sync_delay 到了，但 md 登录回调还未返回（_login_ok={_md_login_ok}），最多补等 {_max_login_s}s...")
            _total_waited = 0
            while _total_waited < _max_login_s:
                if stop_event is not None and stop_event.is_set():
                    _log("[同步] 登录等待期间收到停止信号，退出")
                    return True
                time.sleep(1)
                _total_waited += 1
                try:
                    _md_prov = getattr(mgr, "_md_provider", None)
                    if _md_prov is not None and bool(getattr(_md_prov, "_login_ok", False)):
                        break
                except Exception:
                    pass
            if _total_waited >= _max_login_s:
                _log(f"[同步] 登录等待已达 max_login_wait={_max_login_s}s 上限，不再等，直接进首轮同步（后续 query_positions 会自动 retry）")
            else:
                _log(f"[同步] CTP md/td 登录回调完成（补等 {_total_waited}s），进入首轮同步")

        # 获取初始文件的修改时间
        last_hold_std_mtime = 0
        if os.path.exists(hold_std_path):
            last_hold_std_mtime = os.path.getmtime(hold_std_path)

        # 首次同步
        _log("[同步] 首次同步...")
        try:
            # position_ratio=None：保留 __init__ 时写入 self._position_ratio 的值
            mgr.sync_and_trade(trade_volume=trade_volume, position_ratio=None)
        except Exception as e:
            _log(f"[同步] 首次同步异常: {e}")
            traceback.print_exc()
            return False

        # 持续监控循环（永不关闭连接）
        # 性能控制：热加载 reload account_targets.py 不是每 2 秒 tick 都跑，单独按 HOT_RELOAD_INTERVAL 秒一次，
        # 避免 2 秒 reload 一次过于频繁（py 编译有开销）。
        HOT_RELOAD_INTERVAL = 10.0
        _last_reload_ts = 0.0

        while True:
            # ------------------------------------------------------------------
            # [热加载] 每 HOT_RELOAD_INTERVAL 秒尝试 reload account_targets.py 并刷新配置
            # ------------------------------------------------------------------
            if runtime_config_resolver is not None and source_account and target_user_id:
                _now = _t.time()
                if _now - _last_reload_ts >= HOT_RELOAD_INTERVAL - 1e-6:
                    _last_reload_ts = _now
                    try:
                        _rr = runtime_config_resolver(source_account, target_user_id)
                        # 解析函数返回 15-tuple (ratio, exclude, exclude_contracts, allow_level,
                        #                      deny, min_qty, min_notional, rnd_enabled, rnd_max_ms,
                        #                      passive_mode, passive_wait_seconds, allow_option,
                        #                      follow_new_only, arb_no_follow, matched)
                        # 任一值为 None 表示保持当前值不变
                        if isinstance(_rr, (tuple, list)) and len(_rr) >= 15:
                            (new_ratio, new_exclude, new_exclude_contracts, new_allow_level, new_deny,
                             new_min_qty, new_min_not, new_rnd_en, new_rnd_ms,
                             new_passive_mode, new_passive_wait_sec,
                             new_allow_option, new_follow_new_only,
                             new_arb_no_follow, _matched) = _rr
                            try:
                                mgr.apply_runtime_target_config(
                                    position_ratio=new_ratio,
                                    exclude_products=new_exclude,
                                    exclude_contracts=new_exclude_contracts,
                                    allow_contract_level=new_allow_level,
                                    deny_products=new_deny,
                                    min_qty_hand=new_min_qty,
                                    min_notional=new_min_not,
                                    random_delay_enabled=new_rnd_en,
                                    random_delay_max_ms=new_rnd_ms,
                                    passive_mode=new_passive_mode,
                                    passive_wait_seconds=new_passive_wait_sec,
                                    allow_option=new_allow_option,
                                    follow_new_only=new_follow_new_only,
                                    arb_no_follow=new_arb_no_follow,
                                )
                            except Exception as _ae:
                                _log(f"[热更新] 应用配置异常: {_ae}")
                    except Exception as _re:
                        # 热加载异常（文件语法错等）不影响主循环，打一条 warning 继续
                        _log(f"[热更新] reload account_targets 异常: {_re}")

            # 检查停止信号
            if stop_event is not None and stop_event.is_set():
                _log("[同步] 收到停止信号，退出")
                break

            # 检查 hold-std.json 是否更新
            if os.path.exists(hold_std_path):
                current_mtime = os.path.getmtime(hold_std_path)
                if current_mtime > last_hold_std_mtime:
                    _log(f"[同步] 检测到 hold-std.json 更新，执行同步...")
                    last_hold_std_mtime = current_mtime
                    try:
                        # 注意：sync_and_trade 内部的 _parse_hold_std() 会读取 self 上最新热加载后的值，
                        # 所以这里不需要传 position_ratio 参数。
                        mgr.sync_and_trade(trade_volume=trade_volume, position_ratio=None)
                    except Exception as e:
                        _log(f"[同步] 同步执行异常: {e}")
                        traceback.print_exc()
                else:
                    # 文件没变，使用 stop_event 等待以便能及时响应退出信号
                    _wait_event = stop_event if stop_event is not None else threading.Event()
                    _wait_event.wait(timeout=0.5)
            else:
                # 文件不存在，使用 stop_event 等待以便能及时响应退出信号
                _wait_event = stop_event if stop_event is not None else threading.Event()
                _wait_event.wait(timeout=0.5)

    except Exception as e:
        _log(f"[异常] 同步循环出错: {e}")
        traceback.print_exc()
        return False
    finally:
        # 退出时关闭连接（只有收到停止信号或异常时才关闭）
        # 注意：finally 里不要写 return，否则会吞掉异常/覆盖前面的 return False，
        # 导致函数永远返回 True。finally 仅负责资源清理，返回值由外层 try/except 之后的语句决定。
        if mgr is not None:
            _log("[同步] 关闭 PositionSyncManager...")
            try:
                mgr.shutdown()
            except Exception:
                pass
            try:
                del mgr
            except Exception:
                pass
        _log("[同步] 同步循环已退出")
    # 正常路径（stop_event 触发 break 跳出循环）才走到这里，返回 True
    return True


# 向后兼容：直接从 position_sync_manager 导入 PositionSyncManager
__all__ = [
    'PositionSyncManager',
    'PositionSyncManagerBase',
    'PositionSyncManagerData',
    'PositionSyncManagerMarket',
    'PositionSyncManagerOrderOps',
    'PositionSyncManagerSync',
    'run_position_sync',
    'run_position_sync_loop',
]


if __name__ == "__main__":
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    hold_std = os.path.join(base_dir, "order-check", "hold-std.json")
    main_contracts = os.path.join(base_dir, "data", "contracts", "main_contracts.json")
    run_position_sync(hold_std, main_contracts, trade_volume=1, timeout=30)