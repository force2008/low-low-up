# -*- coding: utf-8 -*-
"""行情 API 订阅提供者

通过独立的行情前置（MdApi）订阅合约并缓存最新 tick，
供 PositionSyncManager 统一获取行情（无论 simu 还是 online 柜台）。

进程内共享：
    同一行情前置（md 地址 + broker_id）在同一进程里只建立一个行情连接。
    通过 ``MdQuoteProvider.get_shared(conf, logger)`` 取得共享实例，用 ``release()``
    归还；引用计数归零时才真正释放底层 API。这样多个 PositionSyncManager
    不会各自登录同一行情前置、互相抢占连接（曾出现 5 个实例并发登录，3 个成功、
    2 个超时失败，导致对应账户整段拿不到行情）。

登录失败自动重试：
    首次登录超时/失败后不再直接释放 API 放弃，而是启动后台重试线程，周期性
    重建行情 API 直到登录成功；登录成功后自动补订阅此前订阅过的合约。
"""

import os
import shutil
import threading
import time
from collections import deque
from typing import Dict, Optional, Tuple

import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from config import config
from ctp.base_mdapi import CMdSpiBase, mdapi


# 累计成交量历史的每个合约最大保留点数（约 5 分钟 tick，足够估算滚动窗口成交速率）
_VOL_HIST_MAXLEN = 600


class MdQuoteProvider(CMdSpiBase):
    """通过 CTP 行情 API 订阅并缓存最新行情快照（进程内按行情前置共享）"""

    # 进程级共享注册表：key=(md 前置, broker_id) -> MdQuoteProvider
    _registry_lock = threading.Lock()
    _registry: Dict[Tuple[Optional[str], Optional[str]], "MdQuoteProvider"] = {}

    def __init__(self, conf=None, logger=None):
        # 日志出口：构造期（登录）就要能落日志，否则定时任务下行情握手过程全丢
        self._logger = logger

        # 必须先初始化锁和缓存，因为父类初始化会触发回调
        self._quotes_lock = threading.Lock()
        self._quotes: Dict[str, dict] = {}
        # 每合约累计成交量历史 deque[(ts, Volume)]，用于 get_trade_rate 估算实时成交速率
        self._vol_hist: Dict[str, deque] = {}
        self._subscribed: set = set()
        self._login_event = threading.Event()
        self._login_ok = False
        self._login_error = ""

        # 进程内共享 / 引用计数
        self._ref_count = 1
        self._shared_key: Optional[Tuple[Optional[str], Optional[str]]] = None

        # 登录失败自动重试
        self._api_lock = threading.Lock()
        self._retry_lock = threading.Lock()
        self._retry_thread: Optional[threading.Thread] = None
        self._retry_stop_event = threading.Event()
        self._retry_interval = 5      # 两次重试之间的间隔（秒）
        self._retry_wait = 12         # 单次重试内等待登录回调的秒数
        self._shut_down = False

        # 不调用 CMdSpiBase.__init__，自己控制流文件目录，避免多实例冲突
        mdapi.CThostFtdcMdSpi.__init__(self)

        if conf is None:
            conf = config.get_env_config()

        self._front = conf.get("md")
        self._user_id = conf.get("user_id")
        self._password = conf.get("password")
        self._authcode = conf.get("authcode")
        self._appid = conf.get("appid")
        self._broker_id = conf.get("broker_id")
        self._user_product_info = conf.get("user_product_info")

        self._is_login = False
        self._is_last = False
        self._trading_day = ""
        self._front_id = None
        self._session_id = None

        self.print("启动行情Api")
        self.print(f" 行情前置地址: {self._front}")
        self.print(f" 用户: {self._user_id}")

        # 使用带进程 ID 的唯一流文件目录，避免同用户多实例或上次未正常退出时文件锁冲突
        self._flat_dir, self._flat_path = self._build_flat_path()

        if not self._front:
            self._login_error = "配置中无行情前置地址"
            self.print(f"[MdQuoteProvider] {self._login_error}")
            return

        self._api: Optional[mdapi.CThostFtdcMdApi] = mdapi.CThostFtdcMdApi.CreateFtdcMdApi(self._flat_path)
        self.print(f" API版本: {self._api.GetApiVersion()}")

        self._api.RegisterFront(self._front)
        self._api.RegisterSpi(self)
        self._api.Init()
        self.print(" 初始化完成")

        self.wait_login()

        if not self._is_login:
            # 首次登录未成功：不再直接释放 API 放弃，改为后台自动重试，
            # 直到登录成功（成功后自动补订阅此前订阅过的合约）。
            self.print(f"[MdQuoteProvider] 行情登录未成功（{self._login_error}），启动后台自动重试")
            self._ensure_login_retry()

    # ------------------------------------------------------------------
    # 进程内共享实例
    # ------------------------------------------------------------------
    @staticmethod
    def _make_shared_key(conf) -> Tuple[Optional[str], Optional[str]]:
        return (conf.get("md"), conf.get("broker_id"))

    @classmethod
    def get_shared(cls, conf=None, logger=None) -> "MdQuoteProvider":
        """获取（必要时创建）进程内共享的行情实例。

        同一行情前置（md + broker_id）在进程内只保留一个行情连接，引用计数 +1。
        调用方用完务必 ``release()`` 归还，避免引用计数泄漏导致连接不释放。
        """
        if conf is None:
            conf = config.get_env_config()
        key = cls._make_shared_key(conf)
        with cls._registry_lock:
            inst = cls._registry.get(key)
            if inst is not None and not getattr(inst, "_shut_down", False):
                inst._ref_count += 1
                if getattr(inst, "_logger", None) is None and logger is not None:
                    inst._logger = logger
                return inst
            # 新建（或替换已被关闭的僵尸实例）
            inst = cls(conf=conf, logger=logger)
            inst._shared_key = key
            cls._registry[key] = inst
            return inst

    def release(self):
        """归还对共享实例的持有；引用计数归零时才真正释放底层 API。"""
        shut = False
        with MdQuoteProvider._registry_lock:
            self._ref_count = max(0, getattr(self, "_ref_count", 1) - 1)
            if self._ref_count == 0:
                if self._shared_key is not None and MdQuoteProvider._registry.get(self._shared_key) is self:
                    MdQuoteProvider._registry.pop(self._shared_key, None)
                shut = True
        if shut:
            self.shutdown()

    def print(self, *args, **kwargs):
        """覆盖父类的 stdout 打印：同时写入注入的 logger（构造/登录阶段也能落日志）"""
        msg = " ".join(str(a) for a in args)
        print(">>>> ", msg, **kwargs)
        _lg = getattr(self, "_logger", None)
        if _lg is not None:
            try:
                _lg.info(msg)
            except Exception:
                pass

    # ------------------------------------------------------------------
    # 登录 / 重试
    # ------------------------------------------------------------------
    def _build_flat_path(self):
        """构造带进程 ID 的唯一流文件目录路径，并清理旧目录。"""
        pid = os.getpid()
        flat_dir = f"{self._user_id}_md_{pid}"
        if os.path.exists(flat_dir):
            try:
                shutil.rmtree(flat_dir)
            except Exception as e:
                self.print(f"[MdQuoteProvider] 清理旧流目录失败: {e}")
        os.makedirs(flat_dir, exist_ok=True)
        return flat_dir, os.path.join(flat_dir, f"{self._user_id}_{pid}")

    def wait_login(self, timeout: int = 15):
        """覆盖父类的阻塞式 wait_login，增加超时保护"""
        for _ in range(timeout):
            if self._is_login:
                return
            time.sleep(1)
        self._login_error = f"行情登录超时（{timeout}秒）"
        self.print(f"[MdQuoteProvider] {self._login_error}")

    def _ensure_login_retry(self):
        """确保后台登录重试线程在运行（幂等）。"""
        if self._shut_down or not getattr(self, "_front", None):
            return
        with self._retry_lock:
            t = self._retry_thread
            if t is not None and t.is_alive():
                return
            self._retry_stop_event.clear()
            self._retry_thread = threading.Thread(
                target=self._login_retry_loop, daemon=True,
                name="MdLoginRetry",
            )
            self._retry_thread.start()
            self.print("[MdQuoteProvider] 已启动行情登录自动重试线程")

    def _login_retry_loop(self):
        """后台重试：周期性重建行情 API，直到登录成功或实例关闭。"""
        attempt = 0
        while not self._retry_stop_event.is_set():
            if self._is_login or self._shut_down:
                return
            # 退避等待：首次给 CTP 自身重连留机会，后续逐步拉长间隔（上限 30s）降低 churn
            delay = min(self._retry_interval + attempt * 5, 30)
            if self._retry_stop_event.wait(delay):
                return
            if self._is_login or self._shut_down:
                return
            attempt += 1
            self.print(f"[MdQuoteProvider] 行情登录重试第 {attempt} 次...")
            try:
                self._reinit_api()
                self.wait_login(timeout=self._retry_wait)
            except Exception as e:
                self._login_error = f"重试异常: {e}"
                self.print(f"[MdQuoteProvider] 行情登录重试异常: {e}")
            if self._is_login:
                self.print("[MdQuoteProvider] 行情登录重试成功")
                self._resubscribe_all()
                return
        self.print(f"[MdQuoteProvider] 行情登录仍未成功（{self._login_error}），后台重试已停止")

    def _reinit_api(self):
        """释放并重建行情 API（供登录重试使用）。"""
        with self._api_lock:
            old = getattr(self, "_api", None)
            if old is not None:
                try:
                    old.Release()
                except Exception:
                    pass
                self._api = None
            self._is_login = False
            self._login_event.clear()
            # 重新创建前清理旧流文件目录，避免文件锁冲突
            self._flat_dir, self._flat_path = self._build_flat_path()
            self._api = mdapi.CThostFtdcMdApi.CreateFtdcMdApi(self._flat_path)
            self._api.RegisterFront(self._front)
            self._api.RegisterSpi(self)
            self._api.Init()

    def _resubscribe_all(self):
        """登录恢复后重新订阅此前订阅过的合约（重建 API 会丢失订阅）。"""
        with self._quotes_lock:
            subs = list(self._subscribed)
            self._subscribed.clear()
        if not subs:
            return
        try:
            self.subscribe_many(subs)
            self.print(f"[MdQuoteProvider] 登录恢复后重新订阅 {len(subs)} 个合约")
        except Exception as e:
            self.print(f"[MdQuoteProvider] 登录恢复后重新订阅异常: {e}")

    def OnFrontConnected(self):
        """行情前置连接成功：发送登录请求"""
        self.print("行情前置连接成功")
        if not getattr(self, "_api", None):
            return
        req = mdapi.CThostFtdcReqUserLoginField()
        req.BrokerID = self._broker_id
        req.UserID = self._user_id
        req.Password = self._password
        req.UserProductInfo = self._user_product_info
        self._check_req(req, self._api.ReqUserLogin(req, 0))

    def OnFrontDisconnected(self, nReason: int):
        """行情前置连接断开"""
        reason_map = {
            0: "网络读失败/连接被对端关闭",
            4097: "网络读失败",
            4098: "网络写失败",
            8193: "读心跳超时",
            8194: "写心跳超时",
            8195: "收到错误包",
        }
        reason_text = reason_map.get(nReason, f"未知原因({nReason})")
        self.print(f"行情前置连接断开: nReason={nReason} {reason_text}")
        # 标记离线并确保后台重试线程在运行：CTP 自身也会尝试重连，
        # 若其自行恢复登录，重试线程检测到 _is_login 即退出。
        self._is_login = False
        self._login_event.clear()
        try:
            self._ensure_login_retry()
        except Exception:
            pass

    def OnRspUserLogin(self, pRspUserLogin, pRspInfo, nRequestID, bIsLast):
        ok = self._check_rsp(pRspInfo, pRspUserLogin, is_last=bIsLast)
        if not ok:
            if pRspInfo:
                self._login_error = f"ErrorID={pRspInfo.ErrorID} {pRspInfo.ErrorMsg}"
                self.print(f"[MdQuoteProvider] 行情登录失败: {self._login_error}")
            self._login_event.set()
            return

        self._trading_day = pRspUserLogin.TradingDay
        self._front_id = pRspUserLogin.FrontID
        self._session_id = pRspUserLogin.SessionID
        self._is_login = True
        self._login_ok = True
        self._login_event.set()
        self.print("[MdQuoteProvider] 行情登录成功")

    def OnRspError(self, pRspInfo, nRequestID, bIsLast):
        """通用错误回报"""
        if pRspInfo:
            self.print(
                f"[MdQuoteProvider] 收到错误回报: "
                f"ErrorID={pRspInfo.ErrorID}, ErrorMsg={pRspInfo.ErrorMsg}, "
                f"nRequestID={nRequestID}"
            )

    def OnRtnDepthMarketData(self, pDepthMarketData: mdapi.CThostFtdcDepthMarketDataField):
        """行情推送：缓存最新买卖价/量 + 累计成交量（用于估算实时成交速率）"""
        if not pDepthMarketData:
            return
        inst = (pDepthMarketData.InstrumentID or "").strip()
        if not inst:
            return
        key = inst.upper()
        data = {
            "InstrumentID": inst,
            "LastPrice": pDepthMarketData.LastPrice,
            "BidPrice1": pDepthMarketData.BidPrice1,
            "BidVolume1": pDepthMarketData.BidVolume1,
            "AskPrice1": pDepthMarketData.AskPrice1,
            "AskVolume1": pDepthMarketData.AskVolume1,
            "UpperLimitPrice": pDepthMarketData.UpperLimitPrice,
            "LowerLimitPrice": pDepthMarketData.LowerLimitPrice,
            # 累计成交量（手）+ 交易所时间：用于 get_trade_rate 滚动窗口估算成交速率
            "Volume": pDepthMarketData.Volume,
            "UpdateTime": pDepthMarketData.UpdateTime,
        }
        now = time.time()
        with self._quotes_lock:
            self._quotes[key] = data
            try:
                vol = float(pDepthMarketData.Volume or 0)
            except (TypeError, ValueError):
                vol = 0.0
            if vol > 0:
                hist = self._vol_hist.get(key)
                if hist is None:
                    hist = deque(maxlen=_VOL_HIST_MAXLEN)
                    self._vol_hist[key] = hist
                # 日内换日 / 数据重置：累计成交量回退 → 清空历史重新累计
                if hist and vol < hist[-1][1]:
                    hist.clear()
                hist.append((now, vol))

    def get_trade_rate(self, instrument_id: str, window: float = 60.0, min_span: float = 5.0) -> Optional[float]:
        """估算最近 window 秒的成交速率（手/秒）。

        基于累计成交量 Volume 的滑动窗口差分：
            rate = (窗口内最新累计量 − 窗口内最早累计量) / 时间差

        返回：
          · 正常速率（手/秒），窗口内无成交时返回 0.0；
          · None 表示数据不足或行情陈旧（历史点 < 2、时间跨度 < min_span、最新 tick 已超 window），
            调用方据此跳过「预估成交时间」判定，仅保留排队量硬阈值。
        """
        key = (instrument_id or "").strip().upper()
        if not key:
            return None
        with self._quotes_lock:
            hist = self._vol_hist.get(key)
            if not hist or len(hist) < 2:
                return None
            snap = list(hist)
        t_new, v_new = snap[-1]
        now = time.time()
        # 最新 tick 过于陈旧 → 无法反映当前活跃度
        if now - t_new > window:
            return None
        # 找窗口内最早的点（hist 按时间升序，首个落入窗口的即为窗口内最早）
        t_old, v_old = snap[0]
        for t, v in snap:
            if now - t <= window:
                t_old, v_old = t, v
                break
        dt = t_new - t_old
        if dt < min_span or dt <= 0:
            return None
        dv = v_new - v_old
        if dv < 0:
            return None
        return dv / dt

    def subscribe(self, instrument_id: str):
        """订阅指定合约行情（幂等）

        修复 P0 永久黑名单 bug：
        原流程：先加入 _subscribed 集合 → 等登录 → [登录失败就 return] → CTP 订阅永不发起
        新流程：先查集合 → 等登录 → 真正发起 CTP 订阅 ret=0 后 → 才加入 _subscribed
        这样早期登录未就绪时调用 subscribe() 不会把合约锁死在「已订阅」状态里。
        """
        exact_id = instrument_id.strip()
        key = exact_id.upper()
        with self._quotes_lock:
            if key in self._subscribed:
                return

        if not self._is_login:
            self._login_event.wait(timeout=10)
        if not self._is_login:
            self.print(f"[MdQuoteProvider] 行情未登录，本次跳过订阅 {exact_id}（下轮重试）")
            return

        api = getattr(self, "_api", None)
        if api is None:
            self.print(f"[MdQuoteProvider] 行情 API 未就绪，本次跳过订阅 {exact_id}（下轮重试）")
            return

        try:
            encoded = [exact_id.encode("utf-8")]
            ret = api.SubscribeMarketData(encoded, 1)
            if ret == 0:
                with self._quotes_lock:
                    self._subscribed.add(key)
            self.print(f"[MdQuoteProvider] 订阅 {exact_id} ret={ret}")
        except Exception as e:
            self.print(f"[MdQuoteProvider] 订阅 {exact_id} 异常: {e}")

    def subscribe_many(self, instrument_ids: list):
        """批量订阅多个合约行情（幂等，线程安全）

        修复 P0 永久黑名单 bug：真正发起 CTP 订阅 ret=0 后才加入 _subscribed，
        避免登录未就绪时把合约锁进「已订阅」状态但没真正订阅。
        """
        if not instrument_ids:
            return

        # 过滤未订阅的合约
        to_subscribe = []
        with self._quotes_lock:
            for inst in instrument_ids:
                exact_id = inst.strip()
                key = exact_id.upper()
                if key not in self._subscribed:
                    to_subscribe.append(exact_id)

        if not to_subscribe:
            return

        if not self._is_login:
            self._login_event.wait(timeout=10)
        if not self._is_login:
            self.print(f"[MdQuoteProvider] 行情未登录，本次跳过批量订阅 {to_subscribe}（下轮重试）")
            return

        api = getattr(self, "_api", None)
        if api is None:
            self.print("[MdQuoteProvider] 行情 API 未就绪，本次跳过批量订阅（下轮重试）")
            return

        try:
            encoded = [i.encode("utf-8") for i in to_subscribe]
            ret = api.SubscribeMarketData(encoded, len(encoded))
            if ret == 0:
                with self._quotes_lock:
                    for exact_id in to_subscribe:
                        self._subscribed.add(exact_id.upper())
            self.print(f"[MdQuoteProvider] 批量订阅 {len(to_subscribe)} 个合约 ret={ret}")
        except Exception as e:
            self.print(f"[MdQuoteProvider] 批量订阅异常: {e}")

    def get_quote(self, instrument_id: str, timeout: float = 3.0, auto_subscribe: bool = True, prefer_cached: bool = True) -> Optional[dict]:
        """获取指定合约的最新行情快照

        Args:
            instrument_id: 合约代码（大小写不敏感，内部统一按 CTP 返回处理）
            timeout: 等待首次 tick 的最大秒数（仅在没有缓存时生效）
            auto_subscribe: 是否在获取前自动订阅（批量查询时可设为 False）
            prefer_cached: True=如果已有历史缓存直接返回，不等最新 tick（次主力稀疏 tick 场景默认 True）

        Returns:
            dict 或 None
        """
        if not self._is_login:
            self._login_event.wait(timeout=10)
        if not self._is_login:
            return None

        if auto_subscribe:
            self.subscribe(instrument_id)

        key = instrument_id.strip().upper()

        # 次主力/冷门合约 tick 非常稀疏（可能 30 秒以上才一笔）。
        # 平仓定价、对齐调仓等场景对 1tick 误差不敏感，
        # 默认 prefer_cached=True：只要缓存里有就直接返回历史值，不阻塞等最新。
        if prefer_cached:
            with self._quotes_lock:
                data = self._quotes.get(key)
                if data:
                    return dict(data)

        # 只有明确要求 prefer_cached=False 或缓存确实空时才等最新 tick
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self._quotes_lock:
                data = self._quotes.get(key)
                if data:
                    return dict(data)
            time.sleep(0.1)

        # 超时后再查一次缓存（兜底）
        with self._quotes_lock:
            data = self._quotes.get(key)
            if data:
                return dict(data)
        return None

    def shutdown(self):
        """释放行情 API（幂等），并停止后台登录重试线程"""
        self._shut_down = True
        try:
            self._retry_stop_event.set()
        except Exception:
            pass
        with self._api_lock:
            try:
                if getattr(self, "_api", None):
                    self._api.Release()
            except Exception as e:
                self.print(f"[MdQuoteProvider] shutdown 异常: {e}")
            finally:
                self._api = None
