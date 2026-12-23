# -*- coding: utf-8 -*-
"""
订单操作模块

包含：
- place_limit_order, cancel_order, _cancel_order_by_sysid
- _is_order_pending, _get_pending_open_volume, _get_pending_close_volume
- _get_pending_order_refs, _get_pending_orders_by_sysid
- _calc_pending_from_ctp, _sync_ctp_orders_to_memory, _build_pending_map
"""

import math
import os
import threading
import time
from typing import Dict, List, Optional, Tuple

# 把项目根目录加入路径，以便导入 ctp 模块
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in __import__('sys').path:
    __import__('sys').path.insert(0, PROJECT_ROOT)

from ctp.base_tdapi import tdapi


# CTP / TTS 在"合约未订阅 / 无行情"时会把 BidPrice1/AskPrice1 填成 DOUBLE_MAX=1.797...e+308，
# 这里设一个明显合理的价格上界，超过即视为脏数据（同时防 NaN/Inf）。
_INVALID_PRICE_MAX_CAP = 1e9


def _is_valid_positive_price(v) -> bool:
    if v is None:
        return False
    try:
        fv = float(v)
    except (TypeError, ValueError):
        return False
    if not math.isfinite(fv):
        return False
    if fv <= 0:
        return False
    if fv >= _INVALID_PRICE_MAX_CAP:
        return False
    return True


def _is_valid_combo_spread(v) -> bool:
    """组合单价差合法性校验：**允许为负**，仅拦截 NaN/Inf/超天价。"""
    if v is None:
        return False
    try:
        fv = float(v)
    except (TypeError, ValueError):
        return False
    if not math.isfinite(fv):
        return False
    if abs(fv) >= _INVALID_PRICE_MAX_CAP:
        return False
    return True


class PositionSyncManagerOrderOps:
    """持仓同步管理器 - 订单操作部分"""

    # ------------------------------------------------------------------
    # 报单 / 撤单
    # ------------------------------------------------------------------
    def _next_order_ref(self) -> str:
        with self._order_lock:
            self._order_ref_seq += 1
            # OrderRef 上限 12 字符：PSM(3) + 账户唯一标签(3) + 序号(6)；
            # 标签由 base.PositionSyncManagerBase.__init__ 按登录账户号分配（进程内唯一），
            # 序号取模保证不超 6 位（>6 位会使总长 >12，赋值 CTP char[13] 字段会抛 TypeError）。
            tag = getattr(self, '_order_ref_tag', '') or "NA0"
            return f"PSM{tag}{self._order_ref_seq % 1000000:06d}"

    def _maybe_random_delay_before_submit(
        self, exact_id: str, direction: str, volume: int
    ) -> float:
        """下单前可选随机延迟（摧毁时序指纹）。返回实际 sleep 秒数（0=未延迟）。"""
        delay_s = 0.0
        if getattr(self, '_random_delay_enabled', False):
            max_ms = 0
            try:
                max_ms = int(getattr(self, '_random_delay_max_ms', 0))
            except (TypeError, ValueError):
                max_ms = 0
            if max_ms > 0:
                import random as _rnd
                delay_s = _rnd.uniform(0, max_ms) / 1000.0
                if delay_s > 0:
                    time.sleep(delay_s)
                    self.print(
                        f"[随机延迟] {exact_id} {direction} {volume}手，"
                        f"sleep {delay_s:.3f}s (最大 {max_ms}ms)"
                    )
        return delay_s

    def place_limit_order(
        self,
        exchange_id: str,
        instrument_id: str,
        direction: str,
        volume: int,
        limit_price: float,
    ) -> Optional[str]:
        """下限价单，返回 order_ref。在最终调用 CTP 前再做一次价格有效性兜底拦截。"""
        exact_id = self._standardize_contract(instrument_id)
        if exact_id.upper() in self._invalid_instruments:
            self.print(f"[跳过] {exact_id} 在无效合约列表中（1006），跳过报单")
            return None

        if not _is_valid_positive_price(limit_price):
            self.print(f"[价格拦截] {exact_id} {direction} {volume}手，限价无效：limit_price={limit_price!r}，跳过报单")
            self._notify_async(
                f"🛡️ 价格异常拦截（未报单）\n合约：{exact_id}\n方向：{direction}\n"
                f"手数：{volume} 手\n限价：{limit_price!r}\n原因：NaN/Inf/非正/超上限"
            )
            return None

        order_ref = self._next_order_ref()

        req = tdapi.CThostFtdcInputOrderField()
        req.BrokerID = self._broker_id
        req.InvestorID = self._user_id
        req.ExchangeID = exchange_id
        req.InstrumentID = exact_id
        req.OrderRef = order_ref
        req.LimitPrice = limit_price
        req.OrderPriceType = tdapi.THOST_FTDC_OPT_LimitPrice
        req.Direction = (
            tdapi.THOST_FTDC_D_Buy
            if direction == "buy"
            else tdapi.THOST_FTDC_D_Sell
        )
        req.CombOffsetFlag = tdapi.THOST_FTDC_OF_Open
        req.CombHedgeFlag = tdapi.THOST_FTDC_HF_Speculation
        req.VolumeTotalOriginal = volume
        req.IsAutoSuspend = 0
        req.IsSwapOrder = 0
        req.TimeCondition = tdapi.THOST_FTDC_TC_GFD
        req.VolumeCondition = tdapi.THOST_FTDC_VC_AV
        req.ContingentCondition = tdapi.THOST_FTDC_CC_Immediately
        req.ForceCloseReason = tdapi.THOST_FTDC_FCC_NotForceClose

        fill_event = threading.Event()
        with self._order_lock:
            self._orders[order_ref] = {
                "event": fill_event,
                "status": "submitted",
                "sys_id": "",
                "instr": exact_id,
                "exchange": exchange_id,
                "volume": volume,
                "direction": direction,
                "offset_flag": tdapi.THOST_FTDC_OF_Open,
                "submit_time": time.time(),
                "replace_count": 0,
            }

        delay_s = self._maybe_random_delay_before_submit(exact_id, direction, volume)
        ret = self._api.ReqOrderInsert(req, 0)
        if ret != 0:
            self.print(f"[错误] {exact_id} 报单发送失败，返回值={ret}")
            with self._order_lock:
                self._orders[order_ref]["status"] = "send_failed"
            self._notify_async(
                f"❌ 报单发送失败\n合约：{exact_id}\n方向：{direction}\n"
                f"手数：{volume} 手\n限价：{limit_price}\n错误码：{ret}"
            )
            return None

        delay_tag = f" 延迟={delay_s:.3f}s" if delay_s > 0 else ""
        self.print(
            f"[报单] {exact_id} {direction} {volume}手 "
            f"限价={limit_price} OrderRef={order_ref}{delay_tag}"
        )
        self._notify_async(
            f"📤 报单已提交\n合约：{exact_id}\n方向：{direction}\n"
            f"手数：{volume} 手\n限价：{limit_price}\nOrderRef：{order_ref}"
        )
        return order_ref

    def _place_order(
        self,
        exchange_id: str,
        instrument_id: str,
        direction: str,
        volume: int,
        limit_price: float,
        offset_flag: int,
        is_liquidate_mode: bool = False,
        replace_count: int = 0,
    ) -> bool:
        """通用下单方法，支持指定开平标志，返回 True/False。在最终调用 CTP 前做价格有效性兜底拦截。

        replace_count：撤单重挂透传的累计重挂次数。新单必须继承旧单计数，
        否则每次重挂都从 0 重新计数，MAX_REPLACE_COUNT 上限将形同虚设。
        """
        exact_id = self._standardize_contract(instrument_id)
        if exact_id.upper() in self._invalid_instruments:
            self.print(f"[跳过] {exact_id} 在无效合约列表中（1006），跳过报单")
            return False

        if not _is_valid_positive_price(limit_price):
            self.print(f"[价格拦截] {exact_id} {direction} {volume}手(offset={offset_flag})，限价无效：limit_price={limit_price!r}，跳过报单")
            self._notify_async(
                f"🛡️ 价格异常拦截（未报单）\n合约：{exact_id}\n方向：{direction}\n开平：{offset_flag}\n"
                f"手数：{volume} 手\n限价：{limit_price!r}\n原因：NaN/Inf/非正/超上限"
            )
            return False

        order_ref = self._next_order_ref()

        req = tdapi.CThostFtdcInputOrderField()
        req.BrokerID = self._broker_id
        req.InvestorID = self._user_id
        req.ExchangeID = exchange_id
        req.InstrumentID = exact_id
        req.OrderRef = order_ref
        req.LimitPrice = limit_price
        req.OrderPriceType = tdapi.THOST_FTDC_OPT_LimitPrice
        req.Direction = tdapi.THOST_FTDC_D_Buy if direction == "buy" else tdapi.THOST_FTDC_D_Sell
        req.CombOffsetFlag = offset_flag
        req.CombHedgeFlag = tdapi.THOST_FTDC_HF_Speculation
        req.VolumeTotalOriginal = volume
        req.IsAutoSuspend = 0
        req.IsSwapOrder = 0
        req.TimeCondition = tdapi.THOST_FTDC_TC_GFD
        req.VolumeCondition = tdapi.THOST_FTDC_VC_AV
        req.ContingentCondition = tdapi.THOST_FTDC_CC_Immediately
        req.ForceCloseReason = tdapi.THOST_FTDC_FCC_NotForceClose

        fill_event = threading.Event()
        order_result_event = threading.Event()  # 用于等待报单确认（成功或拒绝）
        with self._order_lock:
            self._orders[order_ref] = {
                "event": fill_event,
                "order_result_event": order_result_event,  # 报单结果事件
                "status": "submitted",
                "sys_id": "",
                "instr": exact_id,
                "exchange": exchange_id,
                "volume": volume,
                "direction": direction,
                "offset_flag": offset_flag,
                "submit_time": time.time(),
                "replace_count": int(replace_count or 0),
                "limit_price": limit_price,  # 保存委托价格，用于撤单重挂时对比价格变化
                "pending_rejection": False,  # 标记是否收到拒绝（由回调设置）
                "is_liquidate_mode": is_liquidate_mode,  # ratio==0 清仓模式标记：True=排队价，False=吃单价
                # 跟单 passive 模式戳记：套利跟单账户 passive_mode=True 时提交的委托
                # 撤单重挂逻辑据此判断 5 分钟内不撤、超时逐档进 1 tick 咬盘口
                "is_passive_mode": bool(getattr(self, '_passive_mode', False)),
                "passive_wait_seconds": int(getattr(self, '_passive_wait_seconds', 300) or 300),
            }

        delay_s = self._maybe_random_delay_before_submit(exact_id, direction, volume)
        ret = self._api.ReqOrderInsert(req, 0)
        if ret != 0:
            self.print(f"[错误] {exact_id} 报单发送失败，返回值={ret}")
            with self._order_lock:
                self._orders[order_ref]["status"] = "send_failed"
            order_result_event.set()  # 通知等待方报单失败
            self._notify_async(
                f"❌ 报单发送失败\n合约：{exact_id}\n方向：{direction}\n"
                f"手数：{volume} 手\n限价：{limit_price}\n开平：{offset_flag}\n错误码：{ret}"
            )
            return False

        passive_tag = ""
        if bool(getattr(self, '_passive_mode', False)):
            wait_s = int(getattr(self, '_passive_wait_seconds', 300) or 300)
            passive_tag = f" [PASSIVE wait={wait_s}s]"
        delay_tag = f" 延迟={delay_s:.3f}s" if delay_s > 0 else ""
        self.print(
            f"[报单] {exact_id} {direction} {volume}手 "
            f"限价={limit_price} OrderRef={order_ref}{passive_tag}{delay_tag}"
        )

        # 等待报单确认（最多 3 秒），如果收到拒绝则返回 False
        confirmed = order_result_event.wait(timeout=3)
        with self._order_lock:
            info = self._orders.get(order_ref)
            if info and info.get("pending_rejection"):
                # 收到拒绝
                self.print(f"[拒绝] {exact_id} 报单被服务器拒绝")
                self._notify_async(
                    f"❌ 报单被拒绝\n合约：{exact_id}\n方向：{direction}\n"
                    f"手数：{volume} 手\n限价：{limit_price}"
                )
                return False

        # 报单提交成功
        offset_label = "开仓" if offset_flag == tdapi.THOST_FTDC_OF_Open else "平仓"
        self._notify_async(
            f"📤 报单提交\n合约：{exact_id}\n方向：{direction}（{offset_label}）\n"
            f"手数：{volume} 手\n限价：{limit_price}"
        )
        return True

    def _place_combo_order(
        self,
        combo_code: str,
        exchange_id: str,
        direction: str,
        volume: int,
        limit_price: float,
        offset_flag: int,
        legs: Optional[List[dict]] = None,
        is_liquidate_mode: bool = False,
        is_exclude_exit: bool = False,
        replace_count: int = 0,
    ) -> bool:
        """提交交易所原生组合单（如 CZCE ``SPD MA701&MA702``），返回 True/False。

        与普通 ``_place_order`` 的关键差异：
          · 组合单价差（近月-远月）**允许为负**，因此绕过 ``_is_valid_positive_price``，
            仅拦截 NaN/Inf/超天价；
          · 组合代码不在合约表（instruments.json）里，故不做 ``_invalid_instruments`` 黑名单拦截。

        语义：直接对组合代码 ``ReqOrderInsert``，由交易所原子撮合两腿，两腿等量同步成交、
        不会瘸腿，因此不需要撤单联动/追腿。``IsSwapOrder=0``（非腿间互换），
        ``CombOffsetFlag`` 为统一开平标志（两腿开平方向相同）。
        """
        exact_id = str(combo_code or "").strip()
        if not exact_id:
            return False

        # 组合价差可为负：这里只拦 NaN/Inf/超天价，不做正价校验
        try:
            fp = float(limit_price)
        except (TypeError, ValueError):
            self.print(f"[组合价格拦截] {exact_id} 价差无效：{limit_price!r}")
            return False
        if (not math.isfinite(fp)) or abs(fp) >= _INVALID_PRICE_MAX_CAP:
            self.print(f"[组合价格拦截] {exact_id} 价差无效：{limit_price!r}")
            self._notify_async(
                f"🛡️ 组合单价格异常拦截（未报单）\n组合：{exact_id}\n"
                f"方向：{direction}\n手数：{volume} 手\n价差：{limit_price!r}\n原因：NaN/Inf/超上限"
            )
            return False

        order_ref = self._next_order_ref()

        req = tdapi.CThostFtdcInputOrderField()
        req.BrokerID = self._broker_id
        req.InvestorID = self._user_id
        req.ExchangeID = exchange_id
        req.InstrumentID = exact_id
        req.OrderRef = order_ref
        req.LimitPrice = fp
        req.OrderPriceType = tdapi.THOST_FTDC_OPT_LimitPrice
        req.Direction = tdapi.THOST_FTDC_D_Buy if direction == "buy" else tdapi.THOST_FTDC_D_Sell
        req.CombOffsetFlag = offset_flag
        req.CombHedgeFlag = tdapi.THOST_FTDC_HF_Speculation
        req.VolumeTotalOriginal = volume
        req.IsAutoSuspend = 0
        req.IsSwapOrder = 0
        req.TimeCondition = tdapi.THOST_FTDC_TC_GFD
        req.VolumeCondition = tdapi.THOST_FTDC_VC_AV
        req.ContingentCondition = tdapi.THOST_FTDC_CC_Immediately
        req.ForceCloseReason = tdapi.THOST_FTDC_FCC_NotForceClose

        fill_event = threading.Event()
        order_result_event = threading.Event()
        with self._order_lock:
            self._orders[order_ref] = {
                "event": fill_event,
                "order_result_event": order_result_event,
                "status": "submitted",
                "sys_id": "",
                "instr": exact_id,
                "exchange": exchange_id,
                "volume": volume,
                "direction": direction,
                "offset_flag": offset_flag,
                "submit_time": time.time(),
                "replace_count": int(replace_count or 0),
                "limit_price": fp,
                "pending_rejection": False,
                "is_liquidate_mode": is_liquidate_mode,
                "is_exclude_exit": bool(is_exclude_exit),
                "is_passive_mode": bool(getattr(self, '_passive_mode', False)),
                "passive_wait_seconds": int(getattr(self, '_passive_wait_seconds', 300) or 300),
                # 组合单标记：撤单重挂循环改用组合价差判定（不走单腿行情）
                "is_combo": True,
                "combo_legs": list(legs or []),
            }

        ret = self._api.ReqOrderInsert(req, 0)
        if ret != 0:
            self.print(f"[错误] 组合单 {exact_id} 报单发送失败，返回值={ret}")
            with self._order_lock:
                self._orders[order_ref]["status"] = "send_failed"
            order_result_event.set()
            return False

        # 等待报单确认（最多 3 秒），如收到拒绝则返回 False（调用方降级为两条单腿）
        order_result_event.wait(timeout=3)
        with self._order_lock:
            info = self._orders.get(order_ref)
            if info and info.get("pending_rejection"):
                self.print(f"[拒绝] 组合单 {exact_id} 报单被服务器拒绝")
                return False

        offset_label = "开仓" if offset_flag == tdapi.THOST_FTDC_OF_Open else "平仓"
        self.print(
            f"[组合报单] {exact_id} {direction} {volume}手（{offset_label}）"
            f"价差={fp} OrderRef={order_ref}"
        )
        self._notify_async(
            f"🧩 套利组合单已提交\n组合：{exact_id}\n方向：{direction}（{offset_label}）\n"
            f"手数：{volume} 手\n价差：{fp}"
        )
        return True

    # ------------------------------------------------------------------
    # 🧩 组合单撤单重挂（交易所原生 SPD/SP，按组合价差判定与重报）
    # ------------------------------------------------------------------
    def _combo_group_from_info(self, info: dict) -> Optional[dict]:
        """从组合单订单信息重建「组」描述（供 _calc_combo_spread 复用）。

        组合单落库时已保存 combo_legs 与开平/清仓/剔除退出标记，
        此处按合约尾部年月恢复近月/远月腿序。
        """
        legs = info.get("combo_legs") or []
        if len(legs) < 2:
            return None
        sk = {}
        for lg in legs:
            c = lg.get("contract")
            if not c:
                continue
            k = self._combo_sort_key(c)
            if k is not None:
                sk[c] = k
        if len(sk) < 2:
            return None
        near = min(sk, key=lambda c: sk[c])
        far = max(sk, key=lambda c: sk[c])
        return {
            "near": near,
            "far": far,
            "legs": legs,
            "is_open": info.get("offset_flag", tdapi.THOST_FTDC_OF_Open) == tdapi.THOST_FTDC_OF_Open,
            "is_liquidate_mode": bool(info.get("is_liquidate_mode", False)),
            "is_exclude_exit": bool(info.get("is_exclude_exit", False)),
        }

    def _cancel_and_replace_combo(self, item: dict, market_data_map: dict):
        """组合单撤单重挂：按组合价差（允许为负）重新定价并重报。

        · passive 超时：价差向可成交方向进 1 tick（以 aggressive 价差为上下限）；
        · 非 passive（aggressive）：按最新盘口重算可成交价差；
        重挂失败/无法定价只记录日志，不手动降级——下一轮 sync 会依据目标与实际持仓
        重新识别两腿缺额并再次合成组合单，天然自愈。
        """
        ref = item["ref"]
        info = item["info"]
        combo_code = info.get("instr", "")
        direction = info.get("direction", "")
        offset_flag = info.get("offset_flag", tdapi.THOST_FTDC_OF_Open)
        try:
            volume = int(info.get("volume", 0) or 0)
        except (TypeError, ValueError):
            volume = 0
        if volume <= 0:
            self.print(f"[组合撤单重挂] {combo_code} 剩余未成交量<=0，跳过重挂")
            return
        old_spread = item.get("old_spread", info.get("limit_price", 0))
        is_passive_timeout_replace = bool(item.get("is_passive_timeout_replace", False))

        group = self._combo_group_from_info(info)
        if not group:
            self.print(f"[组合撤单重挂] {combo_code} 无法重建组合腿信息，跳过")
            return
        near = group["near"]
        exchange_id = info.get("exchange", "")

        # 撤单
        order_sys_id = info.get("sys_id", "")
        if order_sys_id:
            self._cancel_order_by_sysid(order_sys_id, exchange_id, combo_code)
        else:
            self.cancel_order(ref)
        time.sleep(0.5)

        # 价差最小变动价位 = 近月腿 PriceTick（同品种两腿一致）
        info_obj = self._get_contract_info(near)
        try:
            price_tick = float(info_obj.get("PriceTick", 1.0)) if info_obj else 1.0
        except (TypeError, ValueError):
            price_tick = 1.0
        if price_tick <= 0:
            price_tick = 1.0

        # 平仓相位：两腿实际持仓取 min 软闸，避免任一条腿持仓不足导致组合平失败
        if offset_flag != tdapi.THOST_FTDC_OF_Open:
            try:
                leg_pos = []
                for lg in group.get("legs", []):
                    pos_dir = 3 if lg.get("order_dir") == "buy" else 2  # 买平=空头(3)；卖平=多头(2)
                    leg_pos.append(int(self._get_actual_position_volume(lg["contract"], pos_dir) or 0))
                min_pos = min(leg_pos) if leg_pos else 0
                if min_pos <= 0:
                    self.print(f"[组合撤单重挂] {combo_code} 两腿实际持仓不足 {leg_pos}，跳过重挂（避免瘸腿）")
                    return
                if min_pos < volume:
                    self.print(f"[组合撤单重挂] {combo_code} 计划{volume}手 → 两腿持仓取min={min_pos}手")
                    volume = min_pos
            except Exception as _e:
                self.print(f"[组合撤单重挂] {combo_code} 两腿持仓检查异常：{_e}，跳过重挂")
                return

        # 计算新价差（组合价差可为负：买组合=买近月+卖远月，越激进价差越大）
        if is_passive_timeout_replace:
            aggr_spread, aggr_note = self._calc_combo_spread(group, market_data_map, use_passive=False)
            if direction == "buy":
                suggested = float(old_spread) + price_tick
                new_spread = min(suggested, float(aggr_spread)) if aggr_spread is not None else suggested
            else:
                suggested = float(old_spread) - price_tick
                new_spread = max(suggested, float(aggr_spread)) if aggr_spread is not None else suggested
            _cap_note = f"（可成交价差={aggr_spread}，{aggr_note}）" if aggr_spread is not None else ""
            self.print(
                f"[组合撤单重挂-passive进1tick] {combo_code} {direction}："
                f"旧价差 {old_spread} → 向可成交方向进 1 tick @{price_tick} → 新价差 {new_spread}{_cap_note}"
            )
        else:
            use_passive = (offset_flag != tdapi.THOST_FTDC_OF_Open) and bool(info.get("is_liquidate_mode", False))
            new_spread, note = self._calc_combo_spread(group, market_data_map, use_passive=use_passive)
            if new_spread is None:
                self.print(f"[组合撤单重挂] {combo_code} 无法定价（{note}），保留原挂单等待自然成交")
                return
            self.print(f"[组合撤单重挂-aggressive] {combo_code} 按最新盘口重定价差 {old_spread} → {new_spread}（{note}）")

        # price_tick 精度对齐（避免浮点误差）
        if price_tick > 0:
            decimals = 0
            try:
                s = f"{price_tick:.10f}".rstrip('0').rstrip('.')
                if '.' in s:
                    decimals = len(s.split('.')[-1])
            except Exception:
                decimals = 4
            new_spread = round(round(new_spread / price_tick) * price_tick, decimals)

        # 组合价差允许为负：仅拦 NaN/Inf/超天价
        if not _is_valid_combo_spread(new_spread):
            self.print(f"[组合撤单重挂] {combo_code} 生成新价差={new_spread!r} 非法，跳过本次撤单重挂（保留原挂单等待自然成交）")
            return

        ok = self._place_combo_order(
            combo_code=combo_code,
            exchange_id=exchange_id,
            direction=direction,
            volume=volume,
            limit_price=new_spread,
            offset_flag=offset_flag,
            legs=group.get("legs"),
            is_liquidate_mode=bool(info.get("is_liquidate_mode", False)),
            is_exclude_exit=bool(info.get("is_exclude_exit", False)),
            replace_count=int(info.get("replace_count", 0) or 0) + 1,
        )
        if ok:
            self._notify_async(
                f"🔄 组合单撤单重挂\n组合：{combo_code}\n方向：{direction}\n"
                f"原价差：{old_spread}\n新价差：{new_spread}\n手数：{volume} 手\n"
                f"模式：{'passive-进1tick' if is_passive_timeout_replace else '价差偏离修正'}"
            )
            self.print(f"[监控] 组合单 {combo_code} 撤单重挂 @价差{new_spread}")
        else:
            self.print(f"[监控] 组合单 {combo_code} 撤单重挂失败（下一轮 sync 将重新识别两腿缺额并再次合成）")

    def cancel_order(self, order_ref: str) -> bool:
        # 模糊匹配：尝试多种方式找到订单
        info = None
        matched_ref = None
        ref_raw = str(order_ref or "").strip('\x00') if order_ref else ""
        ref_stripped = ref_raw.strip()
        ref_lstrip = ref_raw.lstrip() if ref_raw else ""

        with self._order_lock:
            for key in (order_ref, ref_raw, ref_stripped, ref_lstrip):
                if key and key in self._orders:
                    info = self._orders[key]
                    matched_ref = key
                    break
            # 如果还没找到，尝试用 sys_id + exchange 匹配
            if not info:
                for key, oi in self._orders.items():
                    if oi.get("sys_id") == order_ref:
                        info = oi
                        matched_ref = key
                        break

        if not info:
            self.print(f"[撤单] OrderRef={order_ref} 不在订单列表中，尝试从 CTP 查询...")
            # 如果找不到，尝试通过 CTP 查询找到订单信息
            return False

        req = tdapi.CThostFtdcInputOrderActionField()
        req.BrokerID = self._broker_id
        req.InvestorID = self._user_id
        req.UserID = self._user_id
        req.ExchangeID = info["exchange"]
        req.InstrumentID = info["instr"]
        req.ActionFlag = tdapi.THOST_FTDC_AF_Delete

        # 优先使用 OrderSysID 撤单（更可靠）
        if info.get("sys_id"):
            req.OrderSysID = info["sys_id"]
            self.print(f"[撤单] {info['instr']} OrderSysID={info['sys_id']}")
        else:
            req.FrontID = self._front_id or 0
            req.SessionID = self._session_id or 0
            # 使用规范化后的 ref
            req.OrderRef = matched_ref if matched_ref else order_ref
            self.print(f"[撤单] {info['instr']} OrderRef={matched_ref}")

        # 发送撤单通知
        self._notify_async(
            f"📤 撤单请求\n合约：{info['instr']}\n方向：{info['direction']}\n"
            f"手数：{info['volume']} 手"
        )

        cancel_event = threading.Event()
        cancel_result = [None]  # None=未返回, True=成功, False=失败
        cancel_key = matched_ref if matched_ref else order_ref
        sys_id = str(info.get("sys_id", "")).strip()
        with self._order_lock:
            # 双 key 注册同一事件：撤单响应按 OrderRef 或 OrderSysID 回来都能命中
            self._cancel_events[cancel_key] = cancel_event
            self._cancel_results[cancel_key] = cancel_result
            if sys_id and sys_id != cancel_key:
                self._cancel_events[sys_id] = cancel_event
                self._cancel_results[sys_id] = cancel_result

        self._api.ReqOrderAction(req, 0)

        # 等待最多 3 秒，同时检查撤单结果
        timeout = 3
        waited = 0
        while waited < timeout:
            if cancel_event.wait(timeout=0.5):
                break
            waited += 0.5
            # 兜底：撤单成功回报（OnRtnOrder）会把本地订单状态置为「已撤销」
            if str(info.get("status", "")) == self._OST_CANCELED:
                cancel_result[0] = True
                break

        with self._order_lock:
            self._cancel_events.pop(cancel_key, None)
            self._cancel_results.pop(cancel_key, None)
            if sys_id:
                self._cancel_events.pop(sys_id, None)
                self._cancel_results.pop(sys_id, None)

        # 超时或结果已知
        if cancel_result[0] is None:
            # 超时，保守返回 True 让调用者继续
            self.print(f"[撤单] OrderRef={matched_ref} 等待响应超时，保守处理")
            return True
        return cancel_result[0]

    def _cancel_order_no_wait(self, order_ref: str) -> bool:
        """直接发送撤单请求，不等待响应（用于 CTP 回调中的异步撤单）"""
        # 模糊匹配订单
        info = None
        matched_ref = None
        ref_raw = str(order_ref or "").strip('\x00') if order_ref else ""
        ref_stripped = ref_raw.strip()
        ref_lstrip = ref_raw.lstrip() if ref_raw else ""

        with self._order_lock:
            for key in (order_ref, ref_raw, ref_stripped, ref_lstrip):
                if key and key in self._orders:
                    info = self._orders[key]
                    matched_ref = key
                    break
            if not info:
                for key, oi in self._orders.items():
                    if oi.get("sys_id") == order_ref:
                        info = oi
                        matched_ref = key
                        break

        if not info:
            self.print(f"[撤单-无等待] OrderRef={order_ref} 不在订单列表中")
            return False

        req = tdapi.CThostFtdcInputOrderActionField()
        req.BrokerID = self._broker_id
        req.InvestorID = self._user_id
        req.UserID = self._user_id
        req.ExchangeID = info["exchange"]
        req.InstrumentID = info["instr"]
        req.ActionFlag = tdapi.THOST_FTDC_AF_Delete

        # 优先使用 OrderSysID 撤单
        if info.get("sys_id"):
            req.OrderSysID = info["sys_id"]
        else:
            req.FrontID = self._front_id or 0
            req.SessionID = self._session_id or 0
            req.OrderRef = matched_ref if matched_ref else order_ref

        ret = self._api.ReqOrderAction(req, 0)
        self.print(f"[撤单-无等待] {info['instr']} Ref={matched_ref} 返回={ret}")
        return ret == 0

    def _cancel_order_by_sysid(self, order_sys_id: str, exchange_id: str, instrument_id: str) -> bool:
        """通过 OrderSysID 撤单（不依赖 _orders 内存缓存）"""
        self.print(f"[撤单开始] {instrument_id} OrderSysID={order_sys_id} Exchange={exchange_id}")

        # 发送撤单通知
        self._notify_async(
            f"📤 撤单请求\n合约：{instrument_id}\nOrderSysID：{order_sys_id}"
        )

        req = tdapi.CThostFtdcInputOrderActionField()
        req.BrokerID = self._broker_id
        req.InvestorID = self._user_id
        req.UserID = self._user_id
        req.ExchangeID = exchange_id
        req.InstrumentID = instrument_id
        req.OrderSysID = order_sys_id
        req.ActionFlag = tdapi.THOST_FTDC_AF_Delete

        # 按 sys_id 反查本地 OrderRef：
        #  1) 部分柜台撤单响应只回 OrderRef，双 key 注册同一事件可提升命中率；
        #  2) 等待循环里可用本地订单状态（OnRtnOrder 置为「已撤销」）做兜底，
        #     避免响应丢失时每次都卡满 3s 超时（旧逻辑正是因此每单必超时）。
        local_ref = None
        _sid = str(order_sys_id or "").strip()
        with self._order_lock:
            for ref, oi in self._orders.items():
                if str(oi.get("sys_id", "")).strip() == _sid:
                    local_ref = ref
                    break

        cancel_event = threading.Event()
        cancel_result = [None]
        with self._order_lock:
            self._cancel_events[order_sys_id] = cancel_event
            self._cancel_results[order_sys_id] = cancel_result
            if local_ref:
                self._cancel_events[local_ref] = cancel_event
                self._cancel_results[local_ref] = cancel_result

        self.print(f"[撤单] 发送请求: {instrument_id} OrderSysID={order_sys_id}")
        ret = self._api.ReqOrderAction(req, 0)
        self.print(f"[撤单] ReqOrderAction 返回值: {ret}")

        timeout = 3
        waited = 0
        while waited < timeout:
            if cancel_event.wait(timeout=0.5):
                break
            waited += 0.5
            # 兜底：撤单成功回报（OnRtnOrder）会把本地订单状态置为「已撤销」
            if local_ref:
                with self._order_lock:
                    _oi = self._orders.get(local_ref)
                    _st = str(_oi.get("status", "")) if _oi else ""
                if _st == self._OST_CANCELED:
                    cancel_result[0] = True
                    break

        result = cancel_result[0]
        with self._order_lock:
            self._cancel_events.pop(order_sys_id, None)
            self._cancel_results.pop(order_sys_id, None)
            if local_ref:
                self._cancel_events.pop(local_ref, None)
                self._cancel_results.pop(local_ref, None)
        self.print(f"[撤单结果] OrderSysID={order_sys_id} result={result} waited={waited}s")
        if result is None:
            self.print(f"[撤单] OrderSysID={order_sys_id} 等待响应超时，保守处理")
            return True
        return result

    # ------------------------------------------------------------------
    # 订单状态查询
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

    def _get_pending_open_volume(self, instrument_id: str, pos_direction: int) -> int:
        """获取指定合约+持仓方向的未成交开仓委托总量"""
        # pos_direction: 2=多, 3=空
        # 多头开仓 direction_label="buy", 空头开仓 direction_label="sell"
        expected_dir = "buy" if pos_direction == 2 else "sell"
        inst_upper = instrument_id.upper()
        total = 0
        with self._order_lock:
            for info in self._orders.values():
                if not self._is_order_pending(info):
                    continue
                if info.get("instr", "").upper() != inst_upper:
                    continue
                if info.get("direction") != expected_dir:
                    continue
                if info.get("offset_flag", tdapi.THOST_FTDC_OF_Open) == tdapi.THOST_FTDC_OF_Open:
                    total += info.get("volume", 0)
        return total

    def _get_pending_close_volume(self, instrument_id: str, pos_direction: int) -> int:
        """获取指定合约+持仓方向的未成交平仓委托总量"""
        # pos_direction: 2=多, 3=空
        # 多头平仓 direction_label="sell", 空头平仓 direction_label="buy"
        expected_dir = "sell" if pos_direction == 2 else "buy"
        inst_upper = instrument_id.upper()
        total = 0
        with self._order_lock:
            for info in self._orders.values():
                if not self._is_order_pending(info):
                    continue
                if info.get("instr", "").upper() != inst_upper:
                    continue
                if info.get("direction") != expected_dir:
                    continue
                offset = info.get("offset_flag", tdapi.THOST_FTDC_OF_Open)
                if offset != tdapi.THOST_FTDC_OF_Open:
                    total += info.get("volume", 0)
        return total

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

    def _get_pending_orders_by_sysid(
        self, instrument_id: str, direction: str, offset_flag: int, ctp_orders: List[dict]
    ) -> List[dict]:
        """从 CTP 查询结果中直接获取指定合约+方向+开平的未成交委托列表（按 OrderSysID 匹配）"""
        if not ctp_orders:
            return []
        inst_upper = instrument_id.upper()
        expected_dir = tdapi.THOST_FTDC_D_Buy if direction == "buy" else tdapi.THOST_FTDC_D_Sell
        pending = []
        for o in ctp_orders:
            status = str(o.get("OrderStatus", "")).strip()
            if status not in ("1", "3"):
                continue
            if o.get("InstrumentID", "").upper() != inst_upper:
                continue
            if str(o.get("Direction", "")).strip() != str(expected_dir).strip():
                continue
            offset_val = str(o.get("CombOffsetFlag", "")).strip()
            if offset_val != str(offset_flag).strip():
                continue
            pending.append(o)
        return pending

    def _calc_pending_from_ctp(
        self, ctp_orders: List[dict], contract: str, pos_direction: int, is_open: bool
    ) -> int:
        """从 CTP 委托查询结果计算指定合约+方向的未成交委托量

        pos_direction: 2=多, 3=空
        is_open=True:  多开=Buy(0), 空开=Sell(1)
        is_open=False: 多平=Sell(1), 空平=Buy(0)
        只统计状态为 1(部分成交还在队列) 或 3(未成交还在队列) 的委托
        """
        if not ctp_orders:
            return 0
        inst_upper = contract.upper()
        if is_open:
            expected_dir = (
                tdapi.THOST_FTDC_D_Buy if pos_direction == 2 else tdapi.THOST_FTDC_D_Sell
            )
        else:
            expected_dir = (
                tdapi.THOST_FTDC_D_Sell if pos_direction == 2 else tdapi.THOST_FTDC_D_Buy
            )

        total = 0
        for o in ctp_orders:
            status = str(o.get("OrderStatus", "")).strip()
            if status not in ("1", "3"):
                continue
            if o.get("InstrumentID", "").upper() != inst_upper:
                continue
            if str(o.get("Direction", "")).strip() != str(expected_dir).strip():
                continue

            offset_val = str(o.get("CombOffsetFlag", "")).strip()
            if is_open:
                if offset_val != str(tdapi.THOST_FTDC_OF_Open).strip():
                    continue
            else:
                if offset_val == tdapi.THOST_FTDC_OF_Open:
                    continue

            vol_total = o.get("VolumeTotalOriginal", 0)
            vol_traded = o.get("VolumeTraded", 0)
            total += max(0, vol_total - vol_traded)
        return total

    def _sync_ctp_orders_to_memory(self, ctp_orders: List[dict]):
        """把 CTP 查询到的未成交委托同步到 _orders，使自动撤单重挂能处理历史/外部委托"""
        if not ctp_orders:
            return
        synced = 0
        with self._order_lock:
            existing_refs = set(self._orders.keys())
            for o in ctp_orders:
                status = str(o.get("OrderStatus", "")).strip()
                if status not in ("1", "3"):
                    continue
                ref = o.get("OrderRef", "")
                ref_raw = str(ref or "").strip('\x00') if ref else ""
                ref_stripped = ref_raw.strip()
                ref_lstrip = ref_raw.lstrip() if ref_raw else ""

                # 模糊匹配：尝试多种方式找到已存在的 ref
                actual_ref = None
                if ref and ref in existing_refs:
                    actual_ref = ref
                elif ref_raw and ref_raw in existing_refs:
                    actual_ref = ref_raw
                elif ref_stripped and ref_stripped in existing_refs:
                    actual_ref = ref_stripped
                elif ref_lstrip and ref_lstrip in existing_refs:
                    actual_ref = ref_lstrip
                else:
                    # 用 OrderSysID + ExchangeID 组合匹配
                    sys_id = o.get("OrderSysID", "")
                    exchange_id = o.get("ExchangeID", "") or self._guess_exchange(o.get("InstrumentID", ""))
                    for existing_ref in existing_refs:
                        existing_info = self._orders.get(existing_ref, {})
                        if existing_info.get("sys_id") == sys_id and existing_info.get("exchange") == exchange_id:
                            actual_ref = existing_ref
                            break

                if actual_ref is not None:
                    continue
                # 不存在，添加到 _orders
                instrument_id = o.get("InstrumentID", "")
                exchange_id = o.get("ExchangeID", "") or self._guess_exchange(instrument_id)
                direction_val = str(o.get("Direction", "")).strip()
                direction_label = "buy" if direction_val == str(tdapi.THOST_FTDC_D_Buy).strip() else "sell"
                vol_total = o.get("VolumeTotalOriginal", 0)
                vol_traded = o.get("VolumeTraded", 0)
                remain = max(0, vol_total - vol_traded)
                if remain <= 0:
                    continue
                offset_flag = str(o.get("CombOffsetFlag", "")).strip()
                # 设置 submit_time 为较早时间，让监控线程尽快触发撤单重挂
                fake_submit_time = time.time() - self.ORDER_TIMEOUT_SECONDS - 10
                key_ref = ref_stripped if ref_stripped else ref_lstrip if ref_lstrip else ref_raw if ref_raw else "ext"
                self._orders[key_ref] = {
                    "event": threading.Event(),
                    "status": status,
                    "sys_id": o.get("OrderSysID", ""),
                    "instr": instrument_id,
                    "exchange": exchange_id,
                    "volume": remain,
                    "direction": direction_label,
                    "offset_flag": offset_flag,
                    "submit_time": fake_submit_time,
                    "replace_count": 0,
                    "from_ctp_sync": True,
                    "limit_price": o.get("LimitPrice", 0),  # 保存委托价格，用于撤单重挂时对比价格变化
                    # 从 CTP 同步的历史委托：按当前 manager 的全局 passive_mode 兜底填充
                    # passive_mode=True 时老的未成交也按被动模式处理（5 分钟窗口+逐档咬）
                    "is_passive_mode": bool(getattr(self, '_passive_mode', False)),
                }
                existing_refs.add(key_ref)
                synced += 1
        if synced:
            self.print(f"[同步] 已将 {synced} 条 CTP 未成交委托同步到内存，等待自动撤单重挂")

    def _build_pending_map(self, ctp_orders: List[dict]) -> Dict[Tuple[str, int, bool], int]:
        """从 CTP 委托列表一次性构建 (合约, 持仓方向, 是否开仓) -> 未成交量 映射，避免 O(N×M) 遍历"""
        result: Dict[Tuple[str, int, bool], int] = {}
        OF_OPEN = str(tdapi.THOST_FTDC_OF_Open).strip()
        D_BUY = str(tdapi.THOST_FTDC_D_Buy).strip()
        for o in ctp_orders:
            status = str(o.get("OrderStatus", "")).strip()
            if status not in ("1", "3"):
                continue
            instrument_id = o.get("InstrumentID", "").upper()
            direction = str(o.get("Direction", "")).strip()
            offset = str(o.get("CombOffsetFlag", "")).strip()
            is_open = offset == OF_OPEN
            if is_open:
                pos_dir = 2 if direction == D_BUY else 3
            else:
                # 平仓方向同方向：空头平仓(买平)→空头方向(3)，多头平仓(卖平)→多头方向(2)
                pos_dir = 3 if direction == D_BUY else 2
            vol_total = o.get("VolumeTotalOriginal", 0)
            vol_traded = o.get("VolumeTraded", 0)
            remain = max(0, vol_total - vol_traded)
            if remain <= 0:
                continue
            key = (instrument_id, pos_dir, is_open)
            result[key] = result.get(key, 0) + remain
        return result

    def _expand_combo_pending_to_legs(self, pending_map: Dict[Tuple[str, int, bool], int]) -> Dict[Tuple[str, int, bool], int]:
        """把 pending_map 中以「组合代码」为 key 的在途委托展开到两腿。

        组合单（交易所原生 SPD/SP）落库与 CTP 查单的 InstrumentID 都是**组合代码**
        （形如 ``SPD MA701&MA702``），与 target / effective_actual 使用的**两腿合约** key
        不匹配；若不展开，组合在途量对缺额/超额完全不可见，会导致每轮重复合成并重复
        报组合单（叠加报单）。

        组合代码形态 ``{SPD|SP} {近月}&{远月}``：买组合 = 买近月 + 卖远月，组合方向即
        近月腿方向，远月腿方向相反。开/平相位由 key 的 is_open 决定，腿的方向码与
        ``_build_pending_map`` 编码完全对称（开仓：买=2/卖=3；平仓：买平=3(空头)/卖平=2(多头)）。

        返回：{(腿合约(大写), 持仓方向, is_open): 在途量}，供 effective_actual 计算：
        开仓在途累加、平仓在途扣减，避免重复补开/重复平仓。
        """
        out: Dict[Tuple[str, int, bool], int] = {}
        for key, vol in (pending_map or {}).items():
            try:
                if not (isinstance(key, tuple) and len(key) >= 3):
                    continue
                inst, pos_dir, is_open = key[0], key[1], bool(key[2])
                v = int(vol or 0)
            except (TypeError, ValueError, IndexError):
                continue
            if v <= 0:
                continue
            code = str(inst or "").strip().upper()
            if "&" not in code:
                continue
            # 组合代码 = "{前缀} {近月}&{远月}"：取空格后的部分
            body = code.split(" ", 1)[-1]
            if "&" not in body:
                continue
            near, far = body.split("&", 1)
            near = near.strip()
            far = far.strip()
            if not near or not far or near == far:
                continue
            # 组合方向（由 pos_dir + 相位反推，与 _build_pending_map 对称）
            if is_open:
                combo_dir = "buy" if pos_dir == 2 else "sell"
            else:
                combo_dir = "buy" if pos_dir == 3 else "sell"
            for leg, leg_dir in ((near, combo_dir), (far, "sell" if combo_dir == "buy" else "buy")):
                if is_open:
                    leg_pos = 2 if leg_dir == "buy" else 3
                else:
                    leg_pos = 3 if leg_dir == "buy" else 2
                leg_key = (leg, leg_pos, is_open)
                out[leg_key] = out.get(leg_key, 0) + v
        return out

    def _pending_orders_from_memory(self) -> List[dict]:
        """把内存 self._orders 中的未成交委托转换成与 CTP 委托查询结果同构的 dict 列表。

        用途：柜台查单超时（融航 0268 偶发高频超时）时作为兜底数据源——本进程提交的委托
        不受柜台超时影响，用它兜底可避免「在途开仓被漏算 → 缺额被高估 → 重复补开 → 超仓 →
        开平仓振荡」。

        volume 字段在本地单生命周期内始终表示「剩余未成交量」：
        · _place_order 写入原始委托量；
        · 每笔成交（OnRtnTrade）对 volume 做扣减；
        · 从 CTP 同步进来的委托写入时即为剩余量。
        故这里直接取 info['volume'] 作为剩余量，VolumeTraded 置 0。
        """
        D_BUY = str(tdapi.THOST_FTDC_D_Buy).strip()
        D_SELL = str(tdapi.THOST_FTDC_D_Sell).strip()
        result: List[dict] = []
        with self._order_lock:
            snapshot = list(self._orders.items())
        for ref, info in snapshot:
            try:
                if not self._is_order_pending(info):
                    continue
                remain = int(info.get("volume", 0) or 0)
                if remain <= 0:
                    continue
                direction = info.get("direction", "")
                result.append({
                    "OrderRef": ref,
                    "OrderSysID": info.get("sys_id", ""),
                    "ExchangeID": info.get("exchange", ""),
                    "InstrumentID": info.get("instr", ""),
                    "Direction": D_BUY if direction == "buy" else D_SELL,
                    "CombOffsetFlag": str(info.get("offset_flag", tdapi.THOST_FTDC_OF_Open)),
                    "VolumeTotalOriginal": remain,
                    "VolumeTraded": 0,
                    "OrderStatus": "1",
                })
            except Exception:
                continue
        return result

    # ------------------------------------------------------------------
    # 自动撤单重挂监控（每 30 秒检查一次）
    # ------------------------------------------------------------------
    def _check_and_replace_pending_orders(self):
        """扫描未成交委托，检查是否需要撤单重挂"""
        # 获取所有未成交的委托（组合单与非组合单分开处理）
        pending_orders = []
        combo_orders = []
        with self._order_lock:
            for ref, info in self._orders.items():
                if not self._is_order_pending(info):
                    continue
                if info.get("is_combo"):
                    # 组合单走「组合价差」专用判定（下方 _cancel_and_replace_combo）
                    combo_orders.append((ref, info))
                else:
                    pending_orders.append((ref, info))

        if not pending_orders and not combo_orders:
            return

        # 先查询持仓和标准持仓，找出缺额合约
        positions = self.query_positions(timeout=10)
        if not positions:
            if pending_orders:
                self.print("[监控] 持仓查询失败，跳过检查")
                return
        else:
            self._actual_positions = positions
        actual_agg = self._aggregate_actual_positions(positions or [])
        target = self._parse_hold_std()

        # 计算缺额合约
        missing_contracts = set()
        for key, t_vol in target.items():
            contract, direction = key
            a_vol = actual_agg.get(key, 0)
            if t_vol > a_vol:
                missing_contracts.add((contract.upper(), direction))

        self.print(f"[监控] 检查 {len(pending_orders)} 个未成交委托，缺额合约: {[c[0] for c in missing_contracts]}")

        # 按合约分组查询行情
        contracts_to_query = set()
        for ref, info in pending_orders:
            contracts_to_query.add(info.get("instr", "").upper())
        for contract, _ in missing_contracts:
            contracts_to_query.add(contract.upper())

        # 批量查询行情
        market_data_map = {}
        for contract in contracts_to_query:
            md = self.query_market_data(contract, timeout=3, max_retries=2)
            if md:
                market_data_map[contract.upper()] = md

        # 检查每个委托（所有委托都检查，包括开仓和平仓）
        cancel_list = []
        now_ts = time.time()
        passive_wait = int(getattr(self, '_passive_wait_seconds', 300))
        if passive_wait < 10:
            passive_wait = 300

        for ref, info in pending_orders:
            contract = info.get("instr", "").upper()
            md = market_data_map.get(contract)
            if not md:
                continue

            last_price = info.get("limit_price", 0) or info.get("last_md_price", 0)
            direction = info.get("direction", "")
            offset_flag = info.get("offset_flag", tdapi.THOST_FTDC_OF_Open)
            is_passive_mode = bool(info.get("is_passive_mode", False))
            submit_ts = info.get("submit_time", 0) or 0
            elapsed = now_ts - submit_ts if submit_ts > 0 else float('inf')

            # 开仓残余单保护：已部分成交的开仓单，剩余未成交量（info['volume']）不足品种
            # 最小开仓手数或非 open_step 整数倍时（如 PS 需 5 的整数倍，20 手成交 17 手剩 3 手），
            # 撤了也无法合法重报（会被交易所按限仓规则拒单），保留原挂单反而更可能自然成交。
            if offset_flag == tdapi.THOST_FTDC_OF_Open:
                try:
                    _left = int(info.get("volume", 0) or 0)
                except (TypeError, ValueError):
                    _left = 0
                _step, _min_open = self._get_open_lot_rule_by_contract(contract)
                if _left > 0 and (_left < _min_open or (_step > 1 and _left % _step != 0)):
                    self.print(
                        f"[监控-残余保留] {contract} 开仓剩余{_left}手 < min_open({_min_open}) "
                        f"或非 open_step({_step}) 整数倍，保留不撤等自然成交"
                    )
                    continue

            # ------------------------------------------------------------------
            # 分支 1：passive 模式订单（套利跟单账户，赚滑点优先）
            #   · elapsed < passive_wait（默认 5 分钟内）：即使盘口偏离也不撤，让排队价自然成交
            #   · elapsed >= passive_wait 仍未成交：触发撤单，并在 item 中打标，
            #     _cancel_and_replace 会按「旧 passive 排队价 + 向对手盘方向进 1 tick」重挂，逐档咬盘口
            # ------------------------------------------------------------------
            if is_passive_mode:
                if elapsed < passive_wait:
                    # 5 分钟窗口内：即使价格偏离也跳过（给足排队时间自然成交）
                    remain = int(max(0, passive_wait - elapsed))
                    self.print(
                        f"[监控-passive-等待] {contract} 挂单 {int(elapsed)}s < {passive_wait}s，"
                        f"剩余 {remain}s 不撤单继续排队 @{last_price}"
                    )
                    continue
                # 已超时：触发撤单，交给 _cancel_and_replace 做「向对手盘方向进 1 tick」重挂
                replace_count = info.get("replace_count", 0)
                if replace_count >= self.MAX_REPLACE_COUNT:
                    self.print(f"[监控] {contract} 已达到最大重挂次数 {self.MAX_REPLACE_COUNT}，跳过")
                    continue
                self.print(
                    f"[监控-passive-超时] {contract} 挂单 {int(elapsed)}s >= {passive_wait}s 仍未成交，"
                    f"撤单重挂（逐档向对手盘进 1 tick）"
                )
                cancel_list.append({
                    "ref": ref,
                    "info": info,
                    "old_price": last_price,
                    "new_price": last_price,  # 新价在 _cancel_and_replace 按进 1 tick 计算
                    "is_passive_timeout_replace": True,
                })
                continue

            # ------------------------------------------------------------------
            # 分支 2：非 passive 模式订单（默认 aggressive，成交时间优先）
            #   · 价格偏离 < 2 个 price_tick 时保留原排队单；偏离 ≥2 个 tick 才撤单重挂（30 秒循环一次）
            # ------------------------------------------------------------------
            # 仅在 ratio==0 清仓模式下的平仓单才用 passive 排队价（多赚滑点）
            # 其余所有情况（对齐开仓、对齐平仓）都用 aggressive 吃单价（快速成交）
            use_passive_close = (offset_flag != tdapi.THOST_FTDC_OF_Open) and bool(info.get("is_liquidate_mode", False))

            if direction == "buy":
                if use_passive_close:
                    current_price = md.get("BidPrice1", 0) or md.get("LastPrice", 0)
                else:
                    current_price = md.get("AskPrice1", 0) or md.get("LastPrice", 0)
            else:
                if use_passive_close:
                    current_price = md.get("AskPrice1", 0) or md.get("LastPrice", 0)
                else:
                    current_price = md.get("BidPrice1", 0) or md.get("LastPrice", 0)

            if not current_price or current_price <= 0:
                continue

            # ===== 🛡️ 哨兵值过滤：防止 7x24/simu 环境 MD 返回 float_max / 超天价 误触发撤单重挂死循环 =====
            # 合法正价：>0 且 有限 且 <1e9（任何商品期货/股指都不可能超过 1e9/手）
            def _sane_price(v):
                try:
                    fv = float(v)
                    return bool(fv > 0 and math.isfinite(fv) and fv < 1e9)
                except Exception:
                    return False
            if not _sane_price(current_price):
                self.print(f"[监控-哨兵拦截] {contract} 当前价={current_price!r} 非法（float_max/NaN/超天价），跳过本次价格偏离判断，保留原挂单等待成交")
                continue
            if not _sane_price(last_price):
                # 原挂单价存的就是乱的 sentinel，也不触发价格偏离重挂，只继续保留原挂单
                continue

            # 获取 price tick
            info_obj = self._get_contract_info(contract.lower())
            price_tick = info_obj.get("PriceTick", 1.0) if info_obj else 1.0


            # 检查价格变化：排队价没变（偏离 < 2 个 tick）时保留原挂单，避免在同一价位反复
            # 撤单重报、永远排在队尾成交不了；只有盘口偏离 ≥2 个 tick 才撤单重挂。
            if last_price > 0 and abs(current_price - last_price) >= 2 * price_tick - 1e-9:

                replace_count = info.get("replace_count", 0)
                if replace_count >= self.MAX_REPLACE_COUNT:
                    self.print(f"[监控] {contract} 已达到最大重挂次数 {self.MAX_REPLACE_COUNT}，跳过")
                    continue

                self.print(f"[监控] {contract} 价格变化 {last_price}->{current_price}，撤单重挂")
                cancel_list.append({
                    "ref": ref,
                    "info": info,
                    "old_price": last_price,
                    "new_price": current_price,
                })

        # 执行撤单和重挂
        if cancel_list:
            self.print(f"[监控] 发现 {len(cancel_list)} 个委托需要撤单重挂")
            for item in cancel_list:
                self._cancel_and_replace(item, market_data_map)

        # ------------------------------------------------------------------
        # 🧩 组合单撤单重挂判定（按组合价差，不走单腿行情）
        #   · passive 账户组合单：等待 passive_wait 秒，超时后价差向可成交方向进 1 tick；
        #   · 其余（aggressive）：组合价差相对首次委托偏离 ≥2 个 tick 时撤单重报。
        # ------------------------------------------------------------------
        combo_cancel_list = []
        for ref, info in combo_orders:
            combo_code = info.get("instr", "")
            offset_flag = info.get("offset_flag", tdapi.THOST_FTDC_OF_Open)
            is_passive_mode = bool(info.get("is_passive_mode", False))
            submit_ts = info.get("submit_time", 0) or 0
            elapsed = now_ts - submit_ts if submit_ts > 0 else float('inf')
            last_spread = info.get("limit_price", None)
            if last_spread is None:
                continue
            replace_count = info.get("replace_count", 0)
            if replace_count >= self.MAX_REPLACE_COUNT:
                self.print(f"[监控] {combo_code} 已达到最大重挂次数 {self.MAX_REPLACE_COUNT}，跳过")
                continue

            # 分支 1：passive 账户组合单 —— 时间驱动（与单腿 passive 分支一致）
            if is_passive_mode:
                if elapsed < passive_wait:
                    remain = int(max(0, passive_wait - elapsed))
                    self.print(
                        f"[监控-组合passive等待] {combo_code} 挂单 {int(elapsed)}s < {passive_wait}s，"
                        f"剩余 {remain}s 不撤单继续排队 @价差{last_spread}"
                    )
                    continue
                self.print(
                    f"[监控-组合passive-超时] {combo_code} 挂单 {int(elapsed)}s >= {passive_wait}s 仍未成交，"
                    f"撤单重挂（价差向可成交方向进 1 tick）"
                )
                combo_cancel_list.append({
                    "ref": ref,
                    "info": info,
                    "old_spread": last_spread,
                    "is_passive_timeout_replace": True,
                })
                continue

            # 分支 2：非 passive（aggressive）—— 价差偏离驱动
            group = self._combo_group_from_info(info)
            if not group:
                continue
            use_passive = (offset_flag != tdapi.THOST_FTDC_OF_Open) and bool(info.get("is_liquidate_mode", False))
            cur_spread, _note = self._calc_combo_spread(group, market_data_map, use_passive=use_passive)
            if cur_spread is None:
                continue
            info_obj = self._get_contract_info(group["near"])
            try:
                price_tick = float(info_obj.get("PriceTick", 1.0)) if info_obj else 1.0
            except (TypeError, ValueError):
                price_tick = 1.0
            if price_tick <= 0:
                continue
            if abs(float(cur_spread) - float(last_spread)) >= 2 * price_tick - 1e-9:
                self.print(
                    f"[监控-组合] {combo_code} 价差变化 {last_spread}->{cur_spread}（≥2 tick），撤单重挂"
                )
                combo_cancel_list.append({
                    "ref": ref,
                    "info": info,
                    "old_spread": last_spread,
                    "new_spread": cur_spread,
                })

        if combo_cancel_list:
            self.print(f"[监控] 发现 {len(combo_cancel_list)} 个组合单需要撤单重挂")
            for item in combo_cancel_list:
                self._cancel_and_replace_combo(item, market_data_map)

    def _cancel_and_replace(self, item: dict, market_data_map: dict):
        """撤单并重挂"""
        ref = item["ref"]
        info = item["info"]
        contract = info.get("instr", "")
        direction = info.get("direction", "")
        offset_flag = info.get("offset_flag", tdapi.THOST_FTDC_OF_Open)
        # volume 在本地单生命周期内即「剩余未成交量」（成交回报 OnRtnTrade 已扣减）：
        # 撤单重挂按剩余量重报，避免部分成交后仍按原始委托量重挂导致超仓放大。
        try:
            volume = int(info.get("volume", 0) or 0)
        except (TypeError, ValueError):
            volume = 0
        if volume <= 0:
            self.print(f"[撤单重挂] {contract} 剩余未成交量<=0（原始委托已全部成交/撤销），跳过重挂")
            return
        old_price = item["old_price"]
        new_price = item.get("new_price", old_price)
        is_passive_timeout_replace = bool(item.get("is_passive_timeout_replace", False))

        # 检查冷却机制：如果是平仓委托且在1009冷却期内，跳过重挂
        if offset_flag != tdapi.THOST_FTDC_OF_Open:
            current_time = time.time()
            last_rejected = getattr(self, '_last_1009_reject', {}).get(contract.upper(), 0)
            if current_time - last_rejected < 30:
                self.print(f"[撤单重挂] {contract} 在1009冷却期内（30秒），跳过重挂")
                return

        # 撤单
        order_sys_id = info.get("sys_id", "")
        exchange_id = info.get("exchange", "")
        if order_sys_id:
            self._cancel_order_by_sysid(order_sys_id, exchange_id, contract)
        else:
            self.cancel_order(ref)
        time.sleep(0.5)

        # 获取 price_tick 与 最新盘口
        info_obj = self._get_contract_info(contract.lower())
        price_tick = float(info_obj.get("PriceTick", 1.0)) if info_obj else 1.0
        md = market_data_map.get(contract.upper())

        # 重新获取行情 & 计算重挂价
        if is_passive_timeout_replace:
            # ------------------------------------------------------------------
            # 先判定「弱队」：盘口排队太厚 / 预估成交太慢 → 超时后直接改对价吃单，不再逐档咬
            # ------------------------------------------------------------------
            _weak_take = False
            if md:
                try:
                    _weak_take = bool(self._should_fallback_passive_to_take(md, direction, contract, tag="超时重挂"))
                except Exception as _pf_e:
                    self.print(f"[警告] {contract} passive 超时降级判定异常: {_pf_e}")
            if _weak_take:
                # 改对价吃单：买方向取卖一 AskPrice1，卖方向取买一 BidPrice1（兜底 LastPrice）
                if direction == "buy":
                    _take = md.get("AskPrice1", 0)
                    if not _is_valid_positive_price(_take):
                        _take = md.get("LastPrice", 0)
                else:
                    _take = md.get("BidPrice1", 0)
                    if not _is_valid_positive_price(_take):
                        _take = md.get("LastPrice", 0)
                if _is_valid_positive_price(_take):
                    current_price = float(_take)
                    self.print(
                        f"[撤单重挂-passive改对价] {contract} {direction}：排队太慢/太厚 → 直接对价 {current_price}"
                    )
                else:
                    # 对价不可用：退回逐档咬盘口
                    current_price = float(old_price) + (price_tick if direction == "buy" else -price_tick)
                    self.print(
                        f"[撤单重挂-passive改对价] {contract} {direction} 对价不可用 → 退回逐档兜底 {current_price}"
                    )
            # ------------------------------------------------------------------
            # passive 模式超时重挂：旧排队价 + 向对手盘方向进 1 tick（逐档咬盘口）
            # 计算规则：
            #   direction=buy（买方向：买开/买平）：
            #       原挂的是买一 BidPrice1 排队 → 向对手 Ask 方向进 1 tick
            #       → 新价 = old_price + price_tick
            #       上限：不超过当前盘口卖一 AskPrice1（避免一步跨到涨停/太激进），但至少要加 1 tick
            #   direction=sell（卖方向：卖开/卖平）：
            #       原挂的是卖一 AskPrice1 排队 → 向对手 Bid 方向进 1 tick
            #       → 新价 = old_price - price_tick
            #       下限：不低于当前盘口买一 BidPrice1（避免一步跨到跌停/太激进），但至少要减 1 tick
            # ------------------------------------------------------------------
            elif direction == "buy":
                suggested = float(old_price) + price_tick
                if md and float(md.get("AskPrice1", 0) or 0) > 0:
                    cap = float(md["AskPrice1"])
                    current_price = min(suggested, cap)
                else:
                    current_price = suggested
                self.print(
                    f"[撤单重挂-passive-进1tick] {contract} 买方向："
                    f"旧排队价 {old_price} → 向 Ask 进 1 tick @{price_tick} → 新价 {current_price}"
                )
            else:  # direction == "sell"
                suggested = float(old_price) - price_tick
                if md and float(md.get("BidPrice1", 0) or 0) > 0:
                    floor = float(md["BidPrice1"])
                    current_price = max(suggested, floor)
                else:
                    current_price = suggested
                self.print(
                    f"[撤单重挂-passive-进1tick] {contract} 卖方向："
                    f"旧排队价 {old_price} → 向 Bid 进 1 tick @{price_tick} → 新价 {current_price}"
                )
            # price_tick 精度对齐（避免浮点误差）
            if price_tick > 0:
                decimals = 0
                try:
                    s = f"{price_tick:.10f}".rstrip('0').rstrip('.')
                    if '.' in s:
                        decimals = len(s.split('.')[-1])
                except Exception:
                    decimals = 4
                current_price = round(round(current_price / price_tick) * price_tick, decimals)
        else:
            # 非 passive 超时：保持原逻辑，按最新盘口价重挂（aggressive 吃单价）
            if md:
                # 仅在 ratio==0 清仓模式下的平仓单才用 passive 排队价（多赚滑点）
                # 其余所有情况（对齐开仓、对齐平仓）都用 aggressive 吃单价（快速成交）
                use_passive_close = (offset_flag != tdapi.THOST_FTDC_OF_Open) and bool(info.get("is_liquidate_mode", False))
                if direction == "buy":
                    if use_passive_close:
                        current_price = md.get("BidPrice1", 0) or md.get("LastPrice", 0)
                    else:
                        current_price = md.get("AskPrice1", 0) or md.get("LastPrice", 0)
                else:
                    if use_passive_close:
                        current_price = md.get("AskPrice1", 0) or md.get("LastPrice", 0)
                    else:
                        current_price = md.get("BidPrice1", 0) or md.get("LastPrice", 0)
            else:
                current_price = new_price

        # ===== 🛡️ 重挂限价 sentinel 兜底：任何分支生成的 current_price 必须合法才能重挂 =====
        # 任何乱价（float_max / NaN / 非正 / 超 1e9 天价）都直接 return，不撤单也不重挂，保留原挂单等待
        def _rp_valid(v):
            try:
                fv = float(v)
                return bool(fv > 0 and math.isfinite(fv) and fv < 1e9)
            except Exception:
                return False
        if not _rp_valid(current_price):
            self.print(f"[监控-重挂限价无效] {contract} 生成重挂限价={current_price!r} 非法，跳过本次撤单重挂（保留原挂单等待自然成交）")
            return
        try:
            from trading.position_sync.order_ops import _is_valid_positive_price
            if not bool(_is_valid_positive_price(current_price)):
                self.print(f"[监控-重挂限价无效] {contract} 生成重挂限价={current_price!r} 未通过订单价格闸，跳过本次撤单重挂（保留原挂单等待自然成交）")
                return
        except Exception:
            pass

        # 获取交易所
        if info_obj:
            exchange_id = info_obj.get("ExchangeID", exchange_id)

        # 重挂
        # 如果是平仓委托（不是开仓），重挂前先检查持仓是否足够
        if offset_flag != tdapi.THOST_FTDC_OF_Open:
            # 平仓委托，检查持仓是否足够
            pos_direction = 2 if direction == "sell" else 3  # 卖平对应多头，买平对应空头
            pos_vol = self._get_actual_position_volume(contract, pos_direction)
            if pos_vol <= 0:
                self.print(f"[撤单重挂] {contract} 已是空仓，跳过重挂（避免1009）")
                return
            # 如果持仓小于委托量，按实际持仓重挂
            if pos_vol < volume:
                self.print(f"[撤单重挂] {contract} 持仓变化 {volume}->{pos_vol}，调整委托量")
                volume = pos_vol

        # 重挂计数：新单必须继承「旧单计数 + 1」，否则每次重挂归零，MAX_REPLACE_COUNT 失效
        _new_replace_count = int(info.get("replace_count", 0) or 0) + 1
        ok = self._place_order(
            exchange_id=exchange_id,
            instrument_id=contract,
            direction=direction,
            volume=volume,
            limit_price=current_price,
            offset_flag=offset_flag,
            is_liquidate_mode=bool(info.get("is_liquidate_mode", False)),
            replace_count=_new_replace_count,
        )

        if ok:
            # 更新计数（旧单已撤，仅保留最新计数便于监控显示）
            with self._order_lock:
                if ref in self._orders:
                    self._orders[ref]["replace_count"] = _new_replace_count

            # 发送通知
            d = "买" if direction == "buy" else "卖"
            self._notify_async(
                f"🔄 撤单重挂\n"
                f"合约: {contract}\n"
                f"方向: {d}\n"
                f"原价格: {old_price}\n"
                f"新价格: {current_price}\n"
                f"手数: {volume} 手\n"
                f"模式: {'passive-逐档进1tick' if is_passive_timeout_replace else '价格偏离修正'}"
            )
            self.print(f"[监控] {contract} 撤单重挂 @{current_price}")
        else:
            self.print(f"[监控] {contract} 撤单重挂失败")