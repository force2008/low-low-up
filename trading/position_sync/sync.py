# -*- coding: utf-8 -*-
"""
同步逻辑模块 - 快速同步版本

核心设计：2-3分钟内完成所有委托提交
- 第一阶段：并行查询所有行情（无等待）
- 第二阶段：串行提交开仓委托（0.2秒间隔，与 PositionManagerUI.py 一致）
- 第三阶段：串行提交平仓委托（0.2秒间隔，与 PositionManagerUI.py 一致）
"""

import json
import math
import os
import sys
import threading
import time
from typing import Dict, List, Optional, Tuple

# 把项目根目录加入路径，以便导入 ctp 模块
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in __import__('sys').path:
    __import__('sys').path.insert(0, PROJECT_ROOT)

from ctp.base_tdapi import tdapi
from config.trading_time_config import get_contracts_trading_status


# CTP / TTS 仿真接口在"合约未订阅 / 无行情"时，会把 BidPrice1/AskPrice1/LastPrice 等字段
# 填充为 IEEE754 双精度最大值 = sys.float_info.max = 1.7976931348623157e+308。
# 若不拦截，会直接以"双精度最大值"下限价单 → 服务器报单被拒绝，
# 因此设定一个明显合理的上界（目前商品期货单价最高 ~ 1e6 量级足够），
# 超过该上界一律视为脏数据，等同 <= 0 处理。
_INVALID_PRICE_MAX_CAP = 1e9


def _is_valid_positive_price(v) -> bool:
    """判断一个行情价格字段是否为有效正数。

    同时拦截：None / 非数值 / NaN / ±Inf / 负数 / 零 / sys.float_info.max 等 CTP 脏数据。
    """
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


def _safe_price(v, fallback=0.0) -> float:
    return float(v) if _is_valid_positive_price(v) else float(fallback)


def _safe_volume(v) -> int:
    """把盘口量字段安全转成非负整数手数（None/非数值/负值/脏数据一律按 0）。"""
    try:
        fv = float(v)
    except (TypeError, ValueError):
        return 0
    if not math.isfinite(fv) or fv <= 0:
        return 0
    return int(fv)


def _passive_queue_and_rate(md: Optional[dict], direction: str, md_provider, contract: str):
    """返回 (排队量手数, 成交速率手/秒 或 None)。

    排队量 = 本方被动挂单价位上的盘口挂单量（我们挂上去后排在队尾，前面已有这么多手）：
      buy  → BidVolume1（挂买一排队）
      sell → AskVolume1（挂卖一排队）
    成交速率来自行情 API 的累计成交量滚动窗口差分（拿不到返回 None）。
    """
    q = 0
    if md:
        q = _safe_volume(md.get("BidVolume1", 0)) if direction == "buy" else _safe_volume(md.get("AskVolume1", 0))
    rate = None
    if md_provider is not None and contract:
        try:
            rate = md_provider.get_trade_rate(contract)
        except Exception:
            rate = None
    return q, rate


def _clamp_price_within_limits(price: float, md: Optional[dict]) -> float:
    """若 md 中带涨跌停价，将价格钳位在 (停板价±2tick) 之内，避免越界报单被拒。"""
    if not _is_valid_positive_price(price):
        return price
    if not md:
        return price
    upper = _safe_price(md.get("UpperLimitPrice", 0))
    lower = _safe_price(md.get("LowerLimitPrice", 0))
    if upper > 0 and price > upper:
        return upper
    if lower > 0 and price < lower:
        return lower
    return price


def _ctp_order_elapsed_seconds(o: dict, now: Optional[float] = None) -> float:
    """用订单 InsertDate+InsertTime 估算已挂单秒数；缺失时按 0 处理（保守允许撤单）。"""
    if now is None:
        now = time.time()
    d = str(o.get("InsertDate", "") or "").strip()
    t = str(o.get("InsertTime", "") or "").strip()
    if len(d) < 8:
        return 0.0
    # InsertTime 常见格式：HH:MM:SS / HHMMSS / HH:MM:SS.mmm
    tt = t.replace(":", "")
    if len(tt) >= 6:
        tt = tt[:6]
    else:
        return 0.0
    try:
        struct = time.strptime(f"{d} {tt}", "%Y%m%d %H%M%S")
    except ValueError:
        return 0.0
    return max(0.0, now - time.mktime(struct))


def _passive_next_tick_price(
    direction: str,
    current_order_price: float,
    md: dict,
    price_tick: float,
) -> Tuple[float, str]:
    """passive 模式下逐档咬盘口：向对手价方向"前进一步"重挂，但不超过对手价。
    - buy 方向：当前挂 bid(买一) → 若 ask <= bid+tick 则直接吃 ask；否则挂 bid+tick。
    - sell 方向：当前挂 ask(卖一) → 若 bid >= ask-tick 则直接吃 bid；否则挂 ask-tick。
    返回 (new_price, 说明tag)
    """
    bid = _safe_price(md.get("BidPrice1", 0))
    ask = _safe_price(md.get("AskPrice1", 0))
    last = _safe_price(md.get("LastPrice", 0))
    tick = float(price_tick) if price_tick > 0 else 1.0
    if direction == "buy":
        anchor = bid or current_order_price or last or 0.0
        if not _is_valid_positive_price(anchor):
            return float(current_order_price), "invalid-anchor(keep)"
        proposed = anchor + tick
        # 若 proposed 已触及卖一(ask)或以上：直接用 ask，一次吃到位
        if ask and proposed >= ask:
            return ask, "passive-step-reach-ask"
        return proposed, "passive-step-bid+1tick"
    else:  # sell
        anchor = ask or current_order_price or last or 0.0
        if not _is_valid_positive_price(anchor):
            return float(current_order_price), "invalid-anchor(keep)"
        proposed = anchor - tick
        if bid and proposed <= bid:
            return bid, "passive-step-reach-bid"
        return proposed, "passive-step-ask-1tick"


def _should_keep_pending_order(
    self,
    o: dict,
    SYNC_COOLDOWN: int,
) -> Tuple[bool, str]:
    """判断一条 CTP 在途委托在 sync 入口阶段是否跳过撤销。

    返回 (keep=True 不撤, 原因字符串)。
    · ratio=0 清仓模式：在途委托都是排队价平仓单，挂单时长 < passive_wait 时保留；
    · passive 模式下，开仓/平仓挂单统一按「挂单时长 < passive_wait」保留（与监控线程
      _check_and_replace_pending_orders 的被动分支保持一致）；
    · 超过 wait 或非上述两种模式一律可撤。
    """
    use_passive = bool(getattr(self, '_passive_mode', False))
    wait_s = int(getattr(self, '_passive_wait_seconds', 300) or 300)
    offset_flag_raw = str(o.get("CombOffsetFlag", "") or "").strip()
    is_open = offset_flag_raw in (
        str(tdapi.THOST_FTDC_OF_Open),
        chr(tdapi.THOST_FTDC_OF_Open) if isinstance(tdapi.THOST_FTDC_OF_Open, int) else "",
        "0",
    )
    offset_label = "开仓" if is_open else "平仓"

    # 开仓残余单保护：若开仓在途单已部分成交，剩余未成交量 left 不足品种最小开仓手数
    # 或不是 open_step 的整数倍（如 PS 需 5 的整数倍，20 手成交 17 手剩 3 手），
    # 撤掉后也无法合法重报（会被交易所按限仓规则拒单），且原价挂着反而更可能自然成交，
    # 因此直接保留不撤（与找不到缺额、反复报单被拒的死循环解耦）。
    if is_open:
        try:
            _total = int(o.get("VolumeTotalOriginal", 0) or 0)
            _traded = int(o.get("VolumeTraded", 0) or 0)
        except (TypeError, ValueError):
            _total, _traded = 0, 0
        left = _total - _traded
        if left > 0:
            step, min_open = self._get_open_lot_rule_by_contract(str(o.get("InstrumentID", "")))
            if left < min_open or (step > 1 and left % step != 0):
                return True, (
                    f"开仓残余{left}手(原始{_total}/已成交{_traded}) "
                    f"< min_open({min_open}) 或非 open_step({step}) 整数倍，保留不撤等自然成交"
                )

    # ratio=0 清仓模式：目标全部置 0，所有在途委托都是「排队价平仓单」（赚滑点、不急成交）。
    # 这类挂单必须保留，否则 15s 同步入口每轮都会把排队单撤掉重报，单子永远排在队尾成交不了。
    # 价格偏离由 30s 监控线程按「≥2 个 tick 才撤单重挂」统一处理；超过 passive_wait 仍未成交
    # 才放回同步入口处理（避免挂单永久滞留）。
    try:
        _ratio = float(getattr(self, '_position_ratio', 1.0))
    except (TypeError, ValueError):
        _ratio = 1.0
    if abs(_ratio) < 1e-9:
        elapsed = _ctp_order_elapsed_seconds(o, time.time())
        if elapsed < wait_s:
            return True, f"liquidate-{offset_label} keep ({elapsed:.0f}s < {wait_s}s)"

    # passive 模式下开仓/平仓挂单都要保留：若只保留开仓而撤平仓，同步入口每轮都会把
    # 排队中的平仓限价单撤掉重挂，单子永远排在队尾、等不到成交（复现：20424 平仓挂单 16s 即被撤）
    if not use_passive:
        return False, "not-passive-mode"

    elapsed = _ctp_order_elapsed_seconds(o, time.time())
    if elapsed < wait_s:
        return True, f"passive-{offset_label} keep ({elapsed:.0f}s < {wait_s}s, cooldown={SYNC_COOLDOWN}s)"
    return False, f"passive-{offset_label} expired ({elapsed:.0f}s >= {wait_s}s)"


def _calc_limit_price(
    direction: str,
    md: dict,
    mode: str,
    contract: str = "",
    price_tick: float = 1.0,
    logger=None,
) -> Tuple[float, str]:
    """统一定价入口，返回 (limit_price, pricing_note)。

    Args:
        direction: "buy" 或 "sell"
        md:        行情 dict（含 LastPrice/BidPrice1/AskPrice1/UpperLimitPrice/LowerLimitPrice）
        mode:      "aggressive" 主动吃单（优先对手价）｜ "passive" 排队挂单（优先本方价）
        contract:  仅用于日志
        price_tick:合约最小变动价位，用于日志
        logger:    回调 logger（调用 .print(msg) 即可，传 PositionSyncManager self）
    """
    last = _safe_price(md.get("LastPrice", 0))
    bid = _safe_price(md.get("BidPrice1", 0))
    ask = _safe_price(md.get("AskPrice1", 0))

    note_parts: List[str] = [f"L={last:.4f}" if last else "L=None",
                             f"B={bid:.4f}" if bid else "B=None",
                             f"A={ask:.4f}" if ask else "A=None"]

    def _pick_buy():
        # buy 方向：对手价=ask(卖一)，本方价=bid(买一)
        if mode == "aggressive":
            pri = ask or bid or last
            tag = "A" if ask else ("B" if bid else "L")
        else:
            pri = bid or ask or last
            tag = "B" if bid else ("A" if ask else "L")
        tag_mode = "agg" if mode == "aggressive" else "pas"
        return pri, f"[{contract}] buy {tag_mode} -> {tag}"

    def _pick_sell():
        # sell 方向：对手价=bid(买一)，本方价=ask(卖一)
        if mode == "aggressive":
            pri = bid or ask or last
            tag = "B" if bid else ("A" if ask else "L")
        else:
            pri = ask or bid or last
            tag = "A" if ask else ("B" if bid else "L")
        tag_mode = "agg" if mode == "aggressive" else "pas"
        return pri, f"[{contract}] sell {tag_mode} -> {tag}"

    if direction == "buy":
        price, note = _pick_buy()
    else:  # sell
        price, note = _pick_sell()

    if not _is_valid_positive_price(price):
        price = 0.0
        note = f"{note} **PRICE_INVALID** ({','.join(note_parts)})"
    else:
        price = _clamp_price_within_limits(price, md)
        note = f"{note} => {price:.4f} (tick={price_tick})"

    if logger is not None:
        try:
            logger.print(f"[定价] {note}")
        except Exception:
            pass
    return float(price), note


class PositionSyncManagerSync:
    """持仓同步管理器 - 同步逻辑部分"""

    # ------------------------------------------------------------------
    # passive「弱队改吃单」判定
    #   passive 排队单在提交/超时重挂前，先预判成交前景：
    #   若该价位排队太厚、或按当前成交速率预估要很久才能轮到，则放弃排队，改用对价吃单。
    # ------------------------------------------------------------------
    def _should_fallback_passive_to_take(self, md, direction: str, contract: str, tag: str = "报单") -> bool:
        """判断 passive 排队单是否应放弃排队、改用 aggressive 对价吃单。

        阈值（均可在 account_targets.py 按账户覆盖；<=0 表示关闭该条规则）：
          · passive_queue_max（默认 1000 手）：该价位盘口排队量 >= 此值 → 放弃排队；
          · passive_time_max （默认 30 秒）：预估成交时间 = 排队量 ÷ 成交速率 > 此值 → 放弃排队。
        返回 True=改吃单，False=继续排队；命中时打印原因。
        """
        try:
            qmax = float(getattr(self, '_passive_queue_max', 1000) or 0)
        except (TypeError, ValueError):
            qmax = 1000.0
        try:
            tmax = float(getattr(self, '_passive_time_max', 30.0) or 0)
        except (TypeError, ValueError):
            tmax = 30.0

        queue, rate = _passive_queue_and_rate(
            md, direction, getattr(self, '_md_provider', None), contract
        )
        reasons = []
        # 规则 1：盘口排队量硬阈值
        if qmax > 0 and queue >= qmax:
            reasons.append(f"盘口排队量{queue}手≥阈值{int(qmax)}手")
        # 规则 2：预估成交时间 = 排队量 ÷ 成交速率
        if tmax > 0 and rate is not None and queue > 0:
            if rate <= 0:
                reasons.append(f"窗口内无成交(速率{rate:.1f}手/s)，预估无法成交≥阈值{tmax:.0f}s")
            else:
                est = queue / rate
                if est > tmax:
                    reasons.append(
                        f"预估成交{est:.0f}s>阈值{tmax:.0f}s(排队{queue}手÷速率{rate:.1f}手/s)"
                    )
        if reasons:
            self.print(
                f"[passive降级吃单][{tag}] {contract} {direction}："
                + "；".join(reasons) + " → 放弃排队，改用对价"
            )
            return True
        return False

    # ------------------------------------------------------------------
    # 风控公共闸口（B1+B2 + 数据一致性双端校验）
    #   凡是"持仓查询结果已经拿到、actual_agg 也聚合好了、target 也解析好了"
    #   的任何入口，都必须先调用本方法，任何一个条件命中都直接 return False abort。
    # ------------------------------------------------------------------
    def _guard_post_query_positions(
        self,
        positions: list,
        actual_agg: dict,
        target: dict,
        hold_mtime: float,
        sync_mode_tag: str,
        passive_mode: bool = False,
        has_pending_open_orders: bool = False,
    ) -> bool:
        """B1+B2 硬闸 + 双端一致性校验。返回 True=安全可继续、False=命中拦截需 abort。
        B1：positions 查询返回 0 条 但 target 有合约 → 脏空拦截
        B2：actual 总手=0 但 target 总手>0（非清仓模式）→ 脏空/脏0拦截
        B3：positions 返回条数 与 self._actual_positions 当前缓存长度 差>1 且两边非 0 →
            说明查询返回对象和聚合用的不是同一份数据（重试乱序/竞态污染），同样判脏

        放行规则（避免冷启动/passive 模式下永远被拦）：
          1) passive_mode=True 且 has_pending_open_orders=True → 直接放行（在途挂单排队中）；
          2) 连续命中 B1/B2 达 1 次后，第 2 次放行（冷启动场景：源有仓、跟单空仓，
             前 1 轮防脏空兜底，第 2 轮必须让同步真正执行，否则冷启动建仓比源账户慢 30s+）。
        """
        _env = str(getattr(self, '_env_name', '') or '').strip() or None
        _uid = str(getattr(self, '_user_id', '') or '').strip() or None
        _bid = str(getattr(self, '_broker_id', '') or '').strip() or None
        _acct_parts = []
        if _env:
            _acct_parts.append(f"[{_env}]")
        if _uid:
            _acct_parts.append(f"[{_uid}]")
        _acct_prefix = "".join(_acct_parts)
        _acct_suffix = (
            f" (BrokerID={_bid}, InvestorID={_uid})" if (_bid or _uid) else ""
        )
        n_pos_rows = len(positions) if positions is not None else 0
        n_cache_rows = len(getattr(self, '_actual_positions', []) or [])
        n_target_contracts = len(target or {})
        total_target_hands = sum((target or {}).values())
        total_actual_hands = sum((actual_agg or {}).values())
        _raw_ratio = float(getattr(self, '_position_ratio', 1.0))
        is_liquidate_mode = abs(_raw_ratio) < 1e-9

        b1_hit = (n_pos_rows == 0 and n_target_contracts > 0)
        b2_hit = (total_actual_hands == 0 and total_target_hands > 0 and not is_liquidate_mode)
        _big_gap = abs(n_pos_rows - n_cache_rows) > 1 and n_pos_rows > 0 and n_cache_rows > 0
        b3_hit = _big_gap and n_target_contracts > 0

        if not (b1_hit or b2_hit or b3_hit):
            # 未命中拦截，重置连续拦截计数
            try:
                object.__setattr__(self, '_consecutive_b1b2_blocks', 0)
            except Exception:
                self._consecutive_b1b2_blocks = 0
            return True

        # ============== 放行规则：避免冷启动 / passive 模式下永远被拦 ==============
        # 规则 1：passive 模式 + 有在途开仓挂单 → 直接放行（挂单排队等待成交，actual 还没回填是正常的）
        if passive_mode and has_pending_open_orders:
            _env_r = str(getattr(self, '_env_name', '') or '').strip() or None
            _uid_r = str(getattr(self, '_user_id', '') or '').strip() or None
            _bid_r = str(getattr(self, '_broker_id', '') or '').strip() or None
            _pre_r = "".join([p for p in [f"[{_env_r}]" if _env_r else None, f"[{_uid_r}]" if _uid_r else None] if p])
            _suf_r = f" (BrokerID={_bid_r}, InvestorID={_uid_r})" if (_bid_r or _uid_r) else ""
            _l_r = (f"[放行][passive在途] B1/B2 命中但 passive 模式存在在途开仓挂单，"
                    f"actual={total_actual_hands}手/target={total_target_hands}手，"
                    f"挂单排队等待成交中，本轮放行不拦截{_suf_r}")
            if _pre_r:
                _l_r = f"{_pre_r} {_l_r}"
            self.print(_l_r.rstrip())
            try:
                object.__setattr__(self, '_consecutive_b1b2_blocks', 0)
            except Exception:
                self._consecutive_b1b2_blocks = 0
            return True

        # 规则 2：连续命中 B1/B2 达 1 次后，第 2 次放行（冷启动场景）
        _cur_blocks = int(getattr(self, '_consecutive_b1b2_blocks', 0) or 0)
        _cur_blocks += 1
        try:
            object.__setattr__(self, '_consecutive_b1b2_blocks', _cur_blocks)
        except Exception:
            self._consecutive_b1b2_blocks = _cur_blocks
        if _cur_blocks > 1:
            _env_c = str(getattr(self, '_env_name', '') or '').strip() or None
            _uid_c = str(getattr(self, '_user_id', '') or '').strip() or None
            _bid_c = str(getattr(self, '_broker_id', '') or '').strip() or None
            _pre_c = "".join([p for p in [f"[{_env_c}]" if _env_c else None, f"[{_uid_c}]" if _uid_c else None] if p])
            _suf_c = f" (BrokerID={_bid_c}, InvestorID={_uid_c})" if (_bid_c or _uid_c) else ""
            _l_c = (f"[放行][冷启动] 连续 {_cur_blocks} 轮 B1/B2 脏空拦截后放行（actual={total_actual_hands}手/"
                    f"target={total_target_hands}手），冷启动场景下让同步真正执行，避免永远追不上标准仓{_suf_c}")
            if _pre_c:
                _l_c = f"{_pre_c} {_l_c}"
            self.print(_l_c.rstrip())
            try:
                object.__setattr__(self, '_consecutive_b1b2_blocks', 0)
            except Exception:
                self._consecutive_b1b2_blocks = 0
            return True

        hold_tag = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(hold_mtime)) if hold_mtime > 0 else "N/A"
        detail_lines = []
        if b1_hit:
            detail_lines.append("  B1(返回0条且标准仓非空)=✅命中")
        if b2_hit:
            detail_lines.append("  B2(实际总手=0且标准总手>0)=✅命中")
        if b3_hit:
            detail_lines.append(
                f"  B3(查询返回条数={n_pos_rows} 与 缓存条数={n_cache_rows} 严重不一致)=✅命中"
            )
        _header = "🛡️ 持仓查询脏空拦截（硬闸已触发，本轮对齐已终止）"
        if _acct_prefix:
            _header = f"{_acct_prefix} {_header}"
        msg_lines = [
            f"{_header}：{_acct_suffix}".rstrip(),
            f"  模式：{sync_mode_tag}",
            *detail_lines,
            f"  持仓查询返回条数={n_pos_rows}，缓存聚合源条数={n_cache_rows}",
            f"  标准仓合约数={n_target_contracts}，标准总仓={total_target_hands}手",
            f"  实际聚合合约数={len(actual_agg or {})}，实际总仓={total_actual_hands}手",
            f"  hold-std写入时刻={hold_tag}",
            f"  连续拦截计数={_cur_blocks}/1（第2轮将冷启动放行）",
            f"  -> 拒绝本轮任何开/平仓，避免用脏数据对齐导致翻倍超仓或平过头。",
        ]
        msg = "\n".join(msg_lines)
        self.print(msg)
        try:
            self._notify_async(msg)
        except Exception:
            pass
        return False

    # ------------------------------------------------------------------
    # F 总闸：最终提交前的绝对数学不可能成立拦截
    #   就算 B1~B3 + C1/C2 + D1/D2 + Fix3 全部漏过（极不可能），
    #   只要「账户已经有实际持仓 + 本次缺额覆盖目标合约≥50% + 缺额手数≈目标总手」
    #   就直接 abort：数学上已持仓的账户不可能突然又缺全仓，只能是 actual 被脏空/脏低。
    #   独立于所有上游计算逻辑，纯靠外部事实判断。
    # ------------------------------------------------------------------
    def _guard_final_total_missing(
        self,
        missing_orders: list,
        excess_orders: list,
        target: dict,
        actual_agg: dict,
        pending_map: dict,
        # ---- 新增 3 个上下文参数：命中后回看历史缓存 → 重算 missing/excess 二次校验 ----
        non_trading_contracts=None,
        effective_actual: dict = None,
        cooling_contracts=None,
    ) -> tuple:
        """F 总闸：返回 (ok_to_continue, rewritten_actual_agg, rewritten_missing_orders, rewritten_excess_orders)。

        ok_to_continue=True：下游继续执行同步（安全或已被放行）；
        ok_to_continue=False：下游 ABORT 全弃（兜底最后一道）。
        当 ok_to_continue=True 且 rewritten_* 非 None 时，下游必须用 rewritten 的 actual/missing/excess 替换自己的局部变量
        （表示本次 actual 被判定为脏空、已用历史缓存替换）。

        2026-09-21 升级（承接用户反馈）：
            之前的 F 总闸直接把「actual 突然很小（2合约/6手）+ target 很大（37合约/122手）」判 abort，
            但用户在非交易时段手动在柜台平掉了 35 个合约（真清仓），这属于「actual 真变小，不是脏空」，
            不应该把正常缺额补开（对齐到 hold-std.json）拦掉，不然同步永远追不上最新标准仓。
        新逻辑：
            1) 先跑原 3 条 F 总闸条件，判定是否命中；
            2) 没命中 → 直接 return(True,None,None,None)（保持原逻辑安全兜底）；
            3) 命中 → 进入【历史缓存二次判定】：
                a) 没历史缓存（冷启动首轮）→ 判 abort 兜底（避免启动首轮真脏空漏拦）；
                b) 历史中「连续 3 次」actual_agg 合约数/总手数 都 ≤ 本次的 1.3 倍（渐进式下降）
                   → 真清仓放行；
                c) 否则（历史上存在 至少 1 次 ≥ 本次 1.5 倍 + 2，陡降 → 脏空特征）
                   → 取历史中「合约数×5+总手数」最大那次 actual_agg 替换当前 actual，
                     重算 missing_orders/excess_orders → 再次跑 F 总闸原条件；
                     第二次没命中 → 放行（脏空被修正，返回 rewritten）；
                     第二次仍命中 → 真 abort（兜底最后一道）。
        """
        target = target or {}
        actual_agg = actual_agg or {}
        pending_map = pending_map or {}
        missing_orders = missing_orders or []
        excess_orders = excess_orders or []

        # 账号前缀（F 总闸 2 类日志 + 决策日志 全加，多账号排查直接看首段）
        _env_f = str(getattr(self, '_env_name', '') or '').strip() or None
        _uid_f = str(getattr(self, '_user_id', '') or '').strip() or None
        _bid_f = str(getattr(self, '_broker_id', '') or '').strip() or None
        _acct_prefix_f = "".join([p for p in [f"[{_env_f}]" if _env_f else None, f"[{_uid_f}]" if _uid_f else None] if p])
        _acct_suffix_f = (
            f" (BrokerID={_bid_f}, InvestorID={_uid_f})" if (_bid_f or _uid_f) else ""
        )

        def _calc_stats(t: dict, a: dict, mis: list, exc: list):
            n_target_contracts = len(t)
            total_target_hands = sum(t.values())
            total_actual_hands = sum(a.values())
            total_missing_vol = sum(int(mo.get("volume", 0) or 0) for mo in (mis or []))
            n_missing_contracts = len(mis or [])
            return n_target_contracts, total_target_hands, total_actual_hands, total_missing_vol, n_missing_contracts

        def _check_f_hit(t: dict, a: dict, mis: list, exc: list):
            """返回 (hit_f: bool, reason: str, stats: tuple)。hit_f=True 代表这组参数会触发 F 总闸 abort。"""
            n_target_contracts, total_target_hands, total_actual_hands, total_missing_vol, n_missing_contracts = _calc_stats(t, a, mis, exc)
            hit_f = False
            reason = ""
            if total_actual_hands > 0 and n_target_contracts > 0 and total_missing_vol > 0:
                coverage_ratio = n_missing_contracts / max(1, n_target_contracts)
                missing_frac = total_missing_vol / max(1, total_target_hands)
                if coverage_ratio >= 0.5 and missing_frac >= 0.8:
                    hit_f = True
                    reason = (
                        f"已持仓账户({total_actual_hands}手)突然缺 {n_missing_contracts}/{n_target_contracts}="
                        f"{coverage_ratio*100:.0f}% 合约，缺手 {total_missing_vol}/{total_target_hands}="
                        f"{missing_frac*100:.0f}%，数学上不可能成立"
                    )
            if not hit_f and total_missing_vol > 0 and total_target_hands > 0:
                if total_missing_vol > total_target_hands * 1.1 + 2:
                    hit_f = True
                    reason = (
                        f"缺额总手({total_missing_vol}) > 目标总手({total_target_hands}) × 1.1 + 2，"
                        f"数学上不可能成立（maximum missing = target - actual ≤ target）"
                    )
            if not hit_f and n_target_contracts >= 5 and n_missing_contracts == n_target_contracts:
                missing_frac = total_missing_vol / max(1, total_target_hands)
                is_first_run = bool(getattr(self, '_is_first_run', True))
                if missing_frac >= 0.95 and not is_first_run:
                    hit_f = True
                    reason = (
                        f"非首次启动(已跑过多轮)却出现「全合约缺额」：缺{n_missing_contracts}/{n_target_contracts}="
                        f"100%合约，缺手{total_missing_vol}/{total_target_hands}="
                        f"{missing_frac*100:.0f}%。非冷启动场景 mathematical impossible，"
                        f"必为 CTP query_positions 脏空（actual 被读成 0）"
                    )
            return hit_f, reason, (n_target_contracts, total_target_hands, total_actual_hands, total_missing_vol, n_missing_contracts)

        def _recompute_missing_and_excess(t: dict, a: dict, pm: dict, non_trading: set, cooling: set, is_liq_mode: bool = False):
            """用 t/a/pm/non_trading/cooling 重算 missing_orders/excess_orders（F 总闸命中后用「历史缓存 actual」重算差异用）"""
            mis = []
            exc = []
            t = dict(t or {})
            a = dict(a or {})
            pm = dict(pm or {})
            non_trading = set(str(c).strip().upper() for c in (non_trading or set()))
            cooling = set(str(c).strip().upper() for c in (cooling or set()))
            # effective_actual = a + pending_open
            effective = {}
            for key in set(a.keys()) | set(t.keys()):
                contract, direction = key
                p_open = pm.get((str(contract).upper(), direction, True), 0) if direction in (2, 3) else 0
                effective[key] = a.get(key, 0) + int(p_open or 0)
            # missing
            for key, t_vol in t.items():
                contract, direction = key
                if direction not in (2, 3):
                    continue
                if str(contract).upper() in non_trading:
                    continue
                eff = effective.get(key, 0)
                if t_vol > eff:
                    a_check = a.get(key, 0)
                    p_check = pm.get((str(contract).upper(), direction, True), 0) if direction in (2, 3) else 0
                    if int(a_check or 0) + int(p_check or 0) >= t_vol:
                        # C1 开软闸：actual+pending_open 已覆盖 target，不重复补开（与 _do_sync 主流程一致）
                        continue
                    # 限仓/整数倍校验：开仓手数须为 open_step 整数倍且 >= min_open，否则会被交易所拒单。
                    _r_vol = int(t_vol - eff)
                    _r_step, _r_min = self._get_open_lot_rule_by_contract(contract)
                    if _r_step > 1 and _r_vol % _r_step != 0:
                        _r_vol = (_r_vol // _r_step) * _r_step
                    if _r_vol < _r_min:
                        continue
                    mis.append({
                        "contract": contract,
                        "direction": "buy" if direction == 2 else "sell",
                        "volume": _r_vol,
                    })
            # excess
            for key, eff in effective.items():
                contract, direction = key
                if direction not in (2, 3):
                    continue
                if str(contract).upper() in non_trading:
                    continue
                t_vol = t.get(key, 0)
                vol_to_close = eff - t_vol
                if vol_to_close > 0:
                    real_avail = a.get(key, 0)
                    if real_avail <= 0:
                        continue
                    if vol_to_close > real_avail:
                        vol_to_close = real_avail
                    if vol_to_close <= 0:
                        continue
                    if str(contract).upper() in cooling:
                        continue
                    is_exclude_exit = bool(getattr(self, '_is_contract_excluded', lambda c: False)(contract))
                    exc.append({
                        "contract": contract,
                        "direction": direction,
                        "volume": int(vol_to_close),
                        "is_liquidate_mode": bool(is_liq_mode),
                        "is_exclude_exit": bool(is_exclude_exit),
                    })
            return mis, exc

        # ---- 阶段 1：先跑原 F 总闸，判定是否命中 ----
        first_hit, first_reason, first_stats = _check_f_hit(target, actual_agg, missing_orders, excess_orders)
        if not first_hit:
            return (True, None, None, None)

        # ---- 阶段 2：命中了 → 进入【历史缓存二次判定】----
        n_target_contracts0, total_target_hands0, total_actual_hands0, total_missing_vol0, n_missing_contracts0 = first_stats
        is_liquidate_mode = bool(getattr(self, '_is_liquidate_mode', False))
        _f2_rewrite = None  # (容器) 脏空替换成功后：存放 actual_agg/missing_orders/excess_orders 重算结果

        # 2a) 先拿历史缓存（copy 出来，避免锁内耗）
        history_rows = []
        try:
            history_rows = list(self._peek_actual_positions_history() or [])
        except Exception:
            history_rows = []
        # history_rows 里每条是 [ts, snap_list, n_contracts, total_hands]（由 _push_actual_positions_history 写）
        # 去掉当前刚写入的本轮快照（避免「本轮陡降但历史里最新一条=本轮」的假阳性，把本条去掉后再回看 N-1 条）
        # 去重：如果 history_rows 最后一条 total/合约数 与本次完全一致，视为「本轮刚写进的」，去掉它
        hist_for_review = list(history_rows or [])
        if hist_for_review:
            last_row = hist_for_review[-1]
            try:
                if int(last_row[2]) == int(total_actual_hands0 * 0 + len(actual_agg)) and int(last_row[3]) == int(total_actual_hands0):
                    hist_for_review = hist_for_review[:-1]
            except Exception:
                pass

        # 2b) 没历史缓存（冷启动首轮）→ 真 abort 兜底
        if not hist_for_review:
            _should_abort = True
            _f2_decision_tag = "F总闸-无历史缓存-按脏空兜底 abort"
        else:
            # 2c) 回看 hist_for_review，判断「连续 3 次小幅度下降（真清仓）」
            latest_3 = list(hist_for_review[-3:])
            cur_n = int(len(actual_agg))
            cur_v = int(total_actual_hands0)

            def _within_130(row):
                # 历史某条的合约数/总手数 都 ≤ 本次的 1.3 倍 + 2（都处于同一量级，不是陡降）
                try:
                    h_n = int(row[2]); h_v = int(row[3])
                except Exception:
                    return False
                n_ok = (h_n <= max(2, int(cur_n * 1.3 + 2))) or h_n <= cur_n
                v_ok = (h_v <= max(4, int(cur_v * 1.3 + 2))) or h_v <= cur_v
                return n_ok and v_ok

            if len(latest_3) >= 3 and all(_within_130(r) for r in latest_3):
                # 真清仓：连续 3 轮 actual 都处于同一小量级 → 放行
                _should_abort = False
                _f2_decision_tag = "F总闸-真清仓放行（连续3轮实际持仓处于同一小量级，非陡降脏空）"
            else:
                # 2d) 否则（陡降特征）→ 找历史最大 actual 替换当前 actual_agg 重算
                # 打分：合约数 * 5 + 总手数（避免手数大合约少/合约多手数少互相抵消），取最大那条
                def _score(row):
                    try:
                        return int(row[2]) * 5 + int(row[3])
                    except Exception:
                        return -1
                best_row = max(hist_for_review, key=_score)
                best_snap_list = best_row[1] if len(best_row) >= 2 else []
                best_n = int(best_row[2]) if len(best_row) >= 3 else 0
                best_v = int(best_row[3]) if len(best_row) >= 4 else 0
                # 安全门槛：只有当 best 至少比本次大到「≥ 本次 × 1.5 + 2」时才认定脏空并替换，
                # 避免「历史上某次真清仓」被误当成脏空（大一点点的噪声不替换）。
                _n_big_enough = best_n >= int(max(1, cur_n) * 1.5 + 2)
                _v_big_enough = best_v >= int(max(1, cur_v) * 1.5 + 2)
                if not (_n_big_enough or _v_big_enough):
                    # 历史也没有足够大的 actual 证明是脏空 → 保守：维持 abort（等下一轮刷新）
                    _should_abort = True
                    _f2_decision_tag = f"F总闸-历史缓存也无大actual兜底 abort（best={best_n}合约/{best_v}手，本次={cur_n}/{cur_v}，陡降特征弱→保守）"
                else:
                    # 替换：用 best_snap_list 还原 actual_agg_dict2
                    actual_agg2 = dict(self._snapshot_list_to_agg(best_snap_list) or {})
                    # 重算 missing_orders2 / excess_orders2
                    missing2, excess2 = _recompute_missing_and_excess(
                        target, actual_agg2, pending_map,
                        non_trading=set(non_trading_contracts or set()),
                        cooling=set(cooling_contracts or set()),
                        is_liq_mode=is_liquidate_mode,
                    )
                    # 第二次跑 F 总闸原条件
                    hit2, _reason2, _stats2 = _check_f_hit(target, actual_agg2, missing2, excess2)
                    if not hit2:
                        _should_abort = False
                        _f2_decision_tag = (
                            f"F总闸-已用历史缓存替换脏空actual重算-放行 "
                            f"(best={best_n}合约/{best_v}手 替换 本次={cur_n}/{cur_v}；"
                            f"重算后缺额={len(missing2)}合约/{sum(int(m.get('volume',0) or 0) for m in missing2)}手，"
                            f"F 总闸二次条件未命中 → 认为本次 actual 为脏空被修正)"
                        )
                        # ✅ 关键副作用：把重算后的 missing2/excess2/actual_agg2 回写到当前 _fast_sync 的同名变量，
                        # 下游并行查询行情 / 提交委托会用新的 missing2，不会再把「脏空替换后仍需补的 0 合约」误提交。
                        _f2_rewrite = {
                            "actual_agg": actual_agg2,
                            "missing_orders": missing2,
                            "excess_orders": excess2,
                        }
                    else:
                        _should_abort = True
                        _f2_decision_tag = (
                            f"F总闸-替换脏空actual二次校验仍命中 abort（best={best_n}合约/{best_v}手；"
                            f"二次校验仍触发: {_reason2}）"
                        )

        # ---- 阶段 3：未 abort → 返回 (True, rewrite?)；abort → 照旧打印通知并 return(False,...) ----
        if not _should_abort:
            _line = f"[F总闸-决策] {_f2_decision_tag}：放行，继续执行同步{_acct_suffix_f}"
            if _acct_prefix_f:
                _line = f"{_acct_prefix_f} {_line}"
            self.print(_line.rstrip())
            if _f2_rewrite:
                return (True, _f2_rewrite.get("actual_agg"), _f2_rewrite.get("missing_orders"), _f2_rewrite.get("excess_orders"))
            return (True, None, None, None)

        # 原 abort 路径照旧（打印通知 + 飞书）
        pending_open_hands = sum(
            v for k, v in pending_map.items()
            if len(k) >= 3 and k[2] and v > 0
        )
        _header_f = "🛡️ 最终提交总闸拦截（F 总闸已触发，本次缺额全部弃单）"
        if _acct_prefix_f:
            _header_f = f"{_acct_prefix_f} {_header_f}"
        msg_lines = [
            f"{_header_f}：{_acct_suffix_f}".rstrip(),
            f"  首次判定原因：{first_reason}",
            f"  二次决策：{_f2_decision_tag}",
            f"  标准合约={n_target_contracts0}个，标准总手={total_target_hands0}手",
            f"  实际聚合={len(actual_agg)}个合约/{total_actual_hands0}手",
            f"  在途开仓={pending_open_hands}手，在途映射条数={len(pending_map)}",
            f"  缺额计划={n_missing_contracts0}个合约/共{total_missing_vol0}手：",
        ]
        for i, mo in enumerate((missing_orders or [])[:20]):
            d = "买" if mo.get("direction") == "buy" else "卖"
            msg_lines.append(f"    #{i+1:02d} {mo.get('contract','')} {d} {mo.get('volume',0)}手")
        if len(missing_orders or []) > 20:
            msg_lines.append(f"    ... 剩余 {len(missing_orders)-20} 个合约省略")
        if excess_orders:
            ex_vol = sum(int(eo.get("volume",0) or 0) for eo in (excess_orders or []))
            msg_lines.append(f"  超额计划={len(excess_orders)}个合约/共{ex_vol}手（同样弃单）")
        msg_lines.append("  -> 本轮完全 ABORT，不提交任何委托，等待下一轮用干净数据重算。")
        msg = "\n".join(msg_lines)
        self.print(msg)
        try:
            self._notify_async(msg)
        except Exception:
            pass
        return (False, None, None, None)

    # ------------------------------------------------------------------
    # 核心流程：持仓对比 + 快速同步
    # ------------------------------------------------------------------
    def sync_and_trade(
        self,
        trade_volume: int = 1,
        timeout: int = 30,
        position_ratio: float = None,
    ) -> bool:
        # 获取线程锁，防止并发调用
        if not self._sync_lock.acquire(blocking=True, timeout=5):
            self.print("[跳过] 同步被锁定，跳过本次同步")
            return False

        self._is_syncing = True
        try:
            # 在拿到锁之后、进入 _do_sync 之前，先检查 hold-std 有没有更新。
            #
            # 因为 sync_and_trade 有两个来源：
            #   A) run_position_sync_loop 明确感知 hold 文件 mtime 触发 → 这时 hold 文件肯定有变更；
            #   B) _check_position_diff 定时巡检 → 这时 hold 文件不一定变不变。
            # 只有 B 的情况下"同一份 hold 配置如果 15s 内反复触发，才需要 SYNC_COOLDOWN 拦住（CTP 持仓查询本身有刷新延迟）；
            # A 的情况下，hold 文件一旦有变更，必须立刻放行，否则就会出现“源账户下单 → 等 15s 才同步”这种 37s 级滑点。
            hold_std_path = getattr(self, "hold_std_path", None)
            hold_mtime_now = 0.0
            if hold_std_path and os.path.exists(str(hold_std_path)):
                try:
                    hold_mtime_now = os.path.getmtime(str(hold_std_path))
                except OSError:
                    hold_mtime_now = 0.0
            hold_changed = False
            last_hold_mtime = getattr(self, "_last_sync_hold_mtime", 0.0)
            if hold_mtime_now > 0 and last_hold_mtime > 0 and hold_mtime_now > last_hold_mtime:
                hold_changed = True
            # 记住本次看到的 mtime，作为下次比较基线（哪怕这次被 cooldown 跳过，也不更新，保证下一轮 hold 变了还能判断“又变过”）
            object.__setattr__(self, "_last_sync_hold_mtime_seen", hold_mtime_now)
            return self._do_sync(
                trade_volume, timeout, position_ratio=position_ratio, lock_held=True,
                _hold_mtime=hold_mtime_now, _hold_changed=hold_changed,
            )
        finally:
            self._is_syncing = False
            self._sync_lock.release()

    def _do_sync(self, trade_volume: int = 1, timeout: int = 30, position_ratio: float = None, lock_held: bool = False,
                 _hold_mtime: float = 0.0, _hold_changed: bool = False) -> bool:
        """执行同步：加载数据 -> 对比 -> 快速同步

        position_ratio 参数语义（2026-09-11 升级后）：
          - None（默认）：保持实例已有的 self._position_ratio，不覆盖。
            热加载 ration/ratio 后（可能 0 清仓、正数跟单、负数对冲），这里不动它。
          - 非 None：
              · 浮点数非法（NaN / inf） → 忽略，保持现有 ratio 不变
              · 合法实数：覆盖 self._position_ratio，可能 >0 跟单 =0 清仓 <0 对冲

        _hold_mtime/_hold_changed：
          仅在 sync_and_trade 调用时注入；用于区分“真的有新 hold 文件”和“定时巡检/关键时点的重复触发”。
        """
        if position_ratio is not None:
            try:
                r = float(position_ratio)
            except (TypeError, ValueError):
                self.print(f"[ratio] 传入的 position_ratio={position_ratio!r} 不是有效数字，忽略并保持 {self._position_ratio}")
            else:
                if r == r and r not in (float('inf'), float('-inf')):
                    self._position_ratio = r
                else:
                    self.print(f"[ratio] 传入的 position_ratio={position_ratio!r} 是非有限浮点数，忽略并保持 {self._position_ratio}")

        self.print("=" * 60)
        self.print("【持仓同步开始】")
        self.print(f"【持仓比例】{self._position_ratio}")
        self.print("=" * 60)

        # 冷却门：
        #   · hold 文件有变更 → 立即放行（哪怕上次同步才几秒钟前）；
        #   · 如果上一轮同步对应的 target 是空/0 条（典型场景：进程刚启动 hold 还没生成，
        #     首轮 sync_and_trade 记了 last_sync 但没干活），本轮 target 非空 → 立即放行；
        #   · 否则用同一份 hold 配置在 15 秒内被重复调用 → 保留 15 秒冷却（防 CTP 昨/今仓刷新延迟导致的重复下单）。
        current_time = time.time()
        last_sync = getattr(self, '_last_sync_time', 0)
        SYNC_COOLDOWN = 15  # 同一份配置连续触发时的冷却（秒数；hold有变则完全绕过）
        bypass_reason = ""
        if _hold_changed and _hold_mtime > 0:
            cooldown_skip = True
            bypass_reason = f"hold-std changed (hold_mtime=%.3f vs last=%.3f)" % (_hold_mtime, getattr(self, "_last_sync_hold_mtime", 0.0))
        elif last_sync <= 0:
            cooldown_skip = True
        else:
            # 额外兜底：上一轮 sync 对应的 target 是空（0 合约 / 0 手），本轮 target 非空 → 立刻放行。
            # 这解决"进程刚启动还没生成 hold-std 时，首轮 sync 已经把 last_sync 记上了，
            # 导致真正 hold 生成后被 SYNC_COOLDOWN 拦 15 秒"的问题（也是"1分30秒后才真正同步"的主因）。
            _last_target_n = int(getattr(self, "_last_sync_target_n_contracts", 0) or 0)
            _last_target_h = int(getattr(self, "_last_sync_target_total_hands", 0) or 0)
            _last_target_empty = ((_last_target_n <= 0 and _last_target_h <= 0) or
                                  bool(getattr(self, "_last_sync_target_was_empty", False)))
            # 快速估计本轮 target 是否非空（后面 _parse_hold_std 会再精确算一次，这里先快估）
            _cur_target_nonempty_est = False
            try:
                if self._load_hold_std():
                    _t_tmp = self._parse_hold_std()
                    if _t_tmp:
                        _n_tmp = int(len(_t_tmp))
                        _h_tmp = 0
                        for _vv in _t_tmp.values():
                            try: _h_tmp += int(_vv or 0)
                            except Exception: continue
                        if _n_tmp > 0 and _h_tmp > 0:
                            _cur_target_nonempty_est = True
            except Exception:
                _cur_target_nonempty_est = False
            if _last_target_empty and _cur_target_nonempty_est:
                cooldown_skip = True
                bypass_reason = (f"last_sync target 为空({_last_target_n}合约/{_last_target_h}手)，"
                                 f"本轮 target 非空(快估) → 跳过 {SYNC_COOLDOWN}s 冷却")
            else:
                cooldown_skip = False
        if not cooldown_skip and current_time - last_sync < SYNC_COOLDOWN:
            self.print(f"[跳过] 距离上次同步仅 {current_time - last_sync:.0f} 秒，冷却中（{SYNC_COOLDOWN}秒）")
            return False
        sync_entry_ts = time.time()
        self._last_sync_time = sync_entry_ts
        if _hold_mtime > 0:
            object.__setattr__(self, "_last_sync_hold_mtime", _hold_mtime)
        if bypass_reason:
            self.print(f"[同步加速] 绕过冷却（{bypass_reason}），立即同步")
        # 埋点：hold-std 写入时刻 → sync 真正开工的延迟，用于拆分“导出阶段耗时”和“同步阶段耗时”
        if _hold_mtime > 0:
            import datetime as _dt
            write_dt_str = _dt.datetime.fromtimestamp(_hold_mtime).strftime("%H:%M:%S")
            lag_hold_to_sync = sync_entry_ts - _hold_mtime
            self.print(
                f"[链路埋点] hold-std 写入时刻={write_dt_str}，写入→sync启动延迟={lag_hold_to_sync:.1f}s"
            )

        t_phase = time.time()
        try:
            _env_s = str(getattr(self, '_env_name', '') or '').strip() or None
            _uid_s = str(getattr(self, '_user_id', '') or '').strip() or None
            _bid_s = str(getattr(self, '_broker_id', '') or '').strip() or None
            _pre_s = "".join([p for p in [f"[{_env_s}]" if _env_s else None, f"[{_uid_s}]" if _uid_s else None] if p])
            _suf_s = f" (BrokerID={_bid_s}, InvestorID={_uid_s})" if (_bid_s or _uid_s) else ""
            def _fmt_s(msg: str) -> str:
                if not msg:
                    return ""
                body = f"{msg}{_suf_s}".rstrip()
                return f"{_pre_s} {body}" if _pre_s else body

            # ========== 空账号快速跳过（源0仓+跟0仓 → 不查仓不查单，性能优化）==========
            # 仅在 hold 没变（_hold_changed=False）时启用。
            # hold 变了哪怕全0也得正常走同步：用户可能刚在源账号平完全仓（hold 全0），但跟单账号还有仓位，需要同步平仓。
            if not bool(_hold_changed):
                _skip_ok, _skip_reason = self._should_skip_on_source_empty("同步")
                if _skip_ok:
                    _line = _fmt_s(f"[同步加速] {_skip_reason}") or ""
                    if _line:
                        self.print(_line)
                    # 不更新 _last_sync_time / _last_sync_hold_mtime（本论没同步，保留原冷却状态）
                    return False
            # ========== 空账号跳过结束 ==========

            # 1. 加载合约信息
            if not self._load_contract_info():
                self.print("[错误] 加载合约信息失败")
                return False
            t_1_done = time.time()
            self.print(f"[同步耗时] 步骤1(加载合约信息): {(t_1_done-t_phase)*1000:.0f}ms"); t_phase = t_1_done

            # 2. 查询在途委托：仅撤销需要重挂/要立刻执行对齐的委托；
            #    对 passive_mode 的开仓挂单，若挂单时长 < passive_wait_seconds，则跳过撤单。
            #    当 _hold_changed=True（真的有新导出/新订单）时，缩短查询与等待时间。
            # 2026-09-21 超时优化：今日 100+ 超时与「qry_pos_timeout 8/15s 过短」有关，
            #   统一加 4s：hold 变 8→12s，不变 15→20s；默认 retries 仍 2 次 → 单轮最大等待 36s/60s
            # 2026-10-12 延迟优化：日志统计显示成功查询均 <5s 返回，超时均卡满 timeout，
            #   故 hold 不变分支 20s→12s（偶发慢响应时 12s 超时+重试仍能成功，省 8s）。
            if _hold_changed:
                qry_order_timeout = 6
                qry_pos_timeout = 12
                qry_order2_timeout = 6
            else:
                qry_order_timeout = 10
                qry_pos_timeout = 12
                qry_order2_timeout = 6
            ctp_orders = self.query_orders(timeout=qry_order_timeout, only_pending=True, today_only=True) or []
            kept_orders = []
            cancelled_ctp = []
            if ctp_orders:
                self.print(f"[撤销前] 共有 {len(ctp_orders)} 条在途委托，按 passive 规则决定是否保留...")
                cancel_success = 0
                for o in ctp_orders:
                    keep, reason = _should_keep_pending_order(self, o, SYNC_COOLDOWN)
                    if keep:
                        kept_orders.append(o)
                        inst = o.get("InstrumentID", "")
                        elapsed = _ctp_order_elapsed_seconds(o)
                        self.print(f"[保留在途] {inst} Ref={o.get('OrderRef','')} elapsed={elapsed:.0f}s -> {reason}")
                        continue
                    order_sys_id = str(o.get("OrderSysID", "")).strip()
                    exchange_id = str(o.get("ExchangeID", "")).strip()
                    instrument_id = str(o.get("InstrumentID", "")).strip()
                    cancelled_ctp.append(o)
                    if order_sys_id:
                        if self._cancel_order_by_sysid(order_sys_id, exchange_id, instrument_id):
                            cancel_success += 1
                    else:
                        order_ref = str(o.get("OrderRef", "")).strip()
                        if self.cancel_order(order_ref):
                            cancel_success += 1
                    time.sleep(0.15)
                self.print(f"[撤销] 已撤销 {cancel_success}/{len(cancelled_ctp)} 条委托（保留 {len(kept_orders)} 条 passive 挂单）")
                if cancelled_ctp:
                    raw_wait = min(max(0.3, 0.3 * len(cancelled_ctp)), 1.6)
                    wait_s = raw_wait * (0.7 if _hold_changed else 1.0)
                    self.print(f"[撤销] 等待 {wait_s:.2f}s 让撤单回报落库")
                    time.sleep(wait_s)
            else:
                self.print("[撤销] 无在途委托需要撤销")
            t_2_done = time.time()
            self.print(f"[同步耗时] 步骤2(查单+撤单): {(t_2_done - t_phase):.2f}s"); t_phase = t_2_done

            # 3. 查询持仓（同步前再次确认，基于最新数据）
            if cancelled_ctp:
                time.sleep(0.5 if _hold_changed else 0.8)
            else:
                time.sleep(0.1 if _hold_changed else 0.2)
            positions = self.query_positions(timeout=qry_pos_timeout)
            if positions is None:
                # ============== 查询超时兜底：查环形缓存里最近 15 分钟内的历史 actual_agg 继续执行 ==============
                self.print("[错误] 持仓查询超时返回 None，尝试用历史实际持仓快照继续执行（不立即 abort）")
                fallback_agg = dict(self._fallback_actual_positions_from_history(max_stale_seconds=900) or {})
                if not fallback_agg:
                    self.print("[错误] 无可用历史快照，本次同步 abort（等下一轮查询恢复）")
                    return False
                # 用 fallback 生成的列表继续走（_aggregate_actual_positions 会读到恢复后的 self._actual_positions）
                # 打一条 tag 方便追踪：本次 actual 是历史缓存，非实时
                self._positions_source_tag = "fallback_history"
            else:
                self._positions_source_tag = "live"
            t_3_done = time.time()
            self.print(f"[同步耗时] 步骤3(查询持仓): {(t_3_done - t_phase):.2f}s"); t_phase = t_3_done

            # 4. 加载标准持仓
            if not self._load_hold_std():
                # 文件存在但解析失败（多为导出线程并发覆盖写的瞬时状态）：
                # 绝不能拿「跟单账户自己的 CTP 持仓」当标准仓，否则会把自身持仓
                # 再乘一次 ratio（如 44 手 ×4 = 176 手），导致二次放大重复开仓。
                # 此时直接跳过本轮，等下一轮 hold-std 刷新后重试。
                if os.path.exists(self.hold_std_path):
                    self.print(
                        "[错误] hold-std 文件存在但解析失败（疑似并发写入中），"
                        "跳过本轮同步，避免用跟单账户自身持仓覆盖标准仓"
                    )
                    return False
                # 文件确实不存在 → 只能走显式提供的 initial_positions.json 做首次建仓；
                # 若该文件也不存在，则本轮不进行同步，等导出线程生成 hold-std 后再同步。
                # 绝不能拿「跟单账户自己的 CTP 持仓」当标准仓，否则会把自身持仓
                # 再乘一次 ratio，导致二次放大重复开仓。
                initial_path = os.path.join(PROJECT_ROOT, "data", "initial_positions.json")
                if not os.path.exists(initial_path):
                    self.print(
                        "[错误] 找不到标准持仓文件 hold-std.json，且无 initial_positions.json，"
                        "本轮不进行同步（避免用跟单账户自身持仓当标准仓造成二次放大开仓）"
                    )
                    return False
                try:
                    with open(initial_path, "r", encoding="utf-8") as f:
                        self._hold_std = json.load(f)
                    self.print(f"[首次] 从 initial_positions.json 加载 {len(self._hold_std)} 条")
                except Exception as e:
                    self.print(f"[错误] 加载 initial_positions.json 失败，本轮不进行同步: {e}")
                    return False

                if not self._hold_std:
                    self.print("[错误] 无有效标准持仓，本轮不进行同步")
                    return False
                self._save_hold_std()
            t_4_done = time.time()
            self.print(f"[同步耗时] 步骤4(加载标准持仓): {(t_4_done - t_phase)*1000:.0f}ms"); t_phase = t_4_done

            # 5. 聚合持仓（传入本次查仓返回的快照，保证聚合源与本次查询严格一致；
            #    传 None 的兜底分支会自动读 _fallback 还原后的 self._actual_positions）
            actual_agg = self._aggregate_actual_positions(positions)
            target = self._parse_hold_std()
            _raw_ratio = float(getattr(self, '_position_ratio', 1.0))
            self._is_liquidate_mode = abs(_raw_ratio) < 1e-9  # 浮点数 0 兼容 0.0/-0.0/非标准极小值

            # ============== 🛡️ Passive 在途开仓完全匹配 target → 短路径跳过 B1/B2 脏空拦截 ==============
            # 用户场景：首仓 passive_mode=True 挂限价单（300s 排队等待），CTP actual 还没成交 → actual_agg=0；
            # 但 kept_orders（步骤2保留的 passive 开仓挂单）已经把需要的合约/手数全挂在在途，
            # 有效持仓 effective_actual = actual + 在途开仓 = target 完全匹配。
            # 这种情况如果走 B1/B2 硬闸，会把"正常排队中的 passive 挂单"误判成脏空反复拦截，
            # 还会不断发飞书"超仓拦截"噪音。
            # 判定条件（全部满足才短路径 return True）：
            #   1) kept_orders 非空（都是步骤2保留的 passive 开仓挂单）；
            #   2) 所有 kept_orders 聚合出来的 pending_map 至少有 1 条开仓在途；
            #   3) effective_actual（actual + 在途开仓）和 target 逐合约逐手数完全相等；
            #   4) target 非空（避免空仓误跳）。
            _passive_shortcut_ok = False
            try:
                if kept_orders and target:
                    _pending_pre = self._build_pending_map(kept_orders) or {}
                    _n_open_pending = 0
                    for _pk, _pv in _pending_pre.items():
                        if isinstance(_pk, tuple) and len(_pk) >= 3 and bool(_pk[2]) and int(_pv or 0) > 0:
                            _n_open_pending += 1
                    if _pending_pre and _n_open_pending > 0:
                        _eff_pre = {}
                        for _k in set(actual_agg.keys()) | set(target.keys()):
                            _c, _d = _k
                            _a = actual_agg.get(_k, 0)
                            _po = _pending_pre.get(((_c or "").upper(), _d, True), 0)
                            _eff_pre[_k] = int(_a or 0) + int(_po or 0)
                        _match_all = True
                        for _tk, _tv in target.items():
                            _ev = _eff_pre.get(_tk, 0)
                            try:
                                if int(_ev or 0) != int(_tv or 0):
                                    _match_all = False
                                    break
                            except Exception:
                                _match_all = False
                                break
                        if _match_all and len(_eff_pre) == len(target):
                            _all_in_target = True
                            for _ek in _eff_pre.keys():
                                if _ek not in target:
                                    _all_in_target = False
                                    break
                            if _all_in_target:
                                _passive_shortcut_ok = True
                                try:
                                    _t_n = int(len(target))
                                    _t_h = 0
                                    for _v in target.values():
                                        try:
                                            _t_h += int(_v or 0)
                                        except Exception:
                                            continue
                                    _p_cnt = len(kept_orders)
                                    _env_sc = str(getattr(self, '_env_name', '') or '').strip() or None
                                    _uid_sc = str(getattr(self, '_user_id', '') or '').strip() or None
                                    _bid_sc = str(getattr(self, '_broker_id', '') or '').strip() or None
                                    _pre_sc = ""
                                    if _env_sc:
                                        _pre_sc += f"[{_env_sc}]"
                                    if _uid_sc:
                                        _pre_sc += f"[{_uid_sc}]"
                                    _suf_sc = f" (BrokerID={_bid_sc}, InvestorID={_uid_sc})" if (_bid_sc or _uid_sc) else ""
                                    _l_sc = (f"[跳过][passive 在途匹配] effective_actual（actual+在途开仓）已完全匹配 target="
                                             f"{_t_n}合约/{_t_h}手，当前 pending 保留 {_p_cnt} 条 passive 开仓挂单排队等待成交，"
                                             f"跳过本轮 B1/B2 脏空判定与后续重开/重挂{_suf_sc}")
                                    if _pre_sc:
                                        _l_sc = f"{_pre_sc.strip()} {_l_sc}"
                                    self.print(_l_sc.rstrip())
                                except Exception:
                                    pass
            except Exception:
                _passive_shortcut_ok = False
            if _passive_shortcut_ok:
                # passive 在途匹配，不需要再走脏空闸口/提交，但 actual 还没真实成交，
                # 因此不写环形缓存、不清首仓标记，等真实成交后下一轮再来清理。
                return True
            # ============== Passive 在途匹配短路径结束 ==============
            _sync_mode_tag = (
                "ratio=0清仓模式" if self._is_liquidate_mode
                else f"ratio={_raw_ratio:g}对冲模式(方向反转)" if _raw_ratio < 0
                else f"ratio={_raw_ratio:g}正跟单模式"
            )
            # ============== 📖 actual 聚合快照写入环形缓存（F 总闸脏空兜底 + 真清仓放行）==============
            # 每轮同步都写一次（哪怕 F 总闸不命中也留档），默认保留最近 8 次，1 小时以上陈腐自动丢弃。
            try:
                self._push_actual_positions_history(actual_agg)
                _target_empty_here = target or {}
                _cur_n_t = int(len(_target_empty_here))
                _cur_t_total = 0
                if _cur_n_t > 0:
                    for _vv in _target_empty_here.values():
                        try:
                            _cur_t_total += int(_vv or 0)
                        except Exception:
                            continue
                _is_empty_target = (_cur_n_t <= 0 or _cur_t_total <= 0)
                # ============== 【本次同步 target 特征落字段（cooldown 短路径用）】==============
                # 上一轮同步如果是"进程刚启动 hold 还没生成，target=0/0 空"，会把这三个字段写成 0/0/True，
                # 下一轮 cooldown 判定里就拿这三个判「上一次是空、这一次非空 → 立刻跳过 cooldown」，
                # 解决"首轮空同步把 last_sync 记上，真正 hold 生成后被 SYNC_COOLDOWN 卡 15s"的 90s 延迟问题。
                try:
                    object.__setattr__(self, "_last_sync_target_n_contracts", int(_cur_n_t))
                    object.__setattr__(self, "_last_sync_target_total_hands", int(_cur_t_total))
                    object.__setattr__(self, "_last_sync_target_was_empty", bool(_is_empty_target))
                except Exception:
                    try:
                        self._last_sync_target_n_contracts = int(_cur_n_t)
                        self._last_sync_target_total_hands = int(_cur_t_total)
                        self._last_sync_target_was_empty = bool(_is_empty_target)
                    except Exception:
                        pass
                _tbuf = getattr(self, '_target_ring_signatures', None) or []
                try:
                    _hmt = float(_hold_mtime or 0)
                except Exception:
                    _hmt = 0.0
                _tbuf.append((time.time(), _hmt, bool(_is_empty_target), int(_cur_n_t), int(_cur_t_total)))
                if len(_tbuf) > 64:
                    _tbuf = _tbuf[len(_tbuf)-64:]
                try:
                    object.__setattr__(self, '_target_ring_signatures', _tbuf)
                except Exception:
                    self._target_ring_signatures = _tbuf
            except Exception:
                pass
            t_5_done = time.time()
            self.print(f"[同步耗时] 步骤5(聚合+解析): {(t_5_done - t_phase)*1000:.0f}ms [{_sync_mode_tag}]"); t_phase = t_5_done

            # ========== 🛡️ 13:33/14:08 两次超仓事故硬闸 B1+B2+B3：持仓查询脏空拦截 ==========
            # 调用公共闸口方法，保证所有入口（sync_and_trade / 巡检 / 冷启动 initial 分支）
            # 只要进入了"聚合完成、对比之前"的同一阶段，都走同一套拦截逻辑。
            if not self._guard_post_query_positions(
                positions=positions,
                actual_agg=actual_agg,
                target=target,
                hold_mtime=_hold_mtime,
                sync_mode_tag=_sync_mode_tag,
                passive_mode=bool(getattr(self, '_passive_mode', False)),
                has_pending_open_orders=len(kept_orders) > 0,
            ):
                return False
            # ========== 硬闸结束 ==========

            # 6. 再次查询在途委托（撤销后的状态）
            #    超时兜底：用步骤2的 kept_orders 快照替代（比"空列表"更安全，避免漏判在途导致重复开仓）
            ctp_orders = self.query_orders(timeout=qry_order2_timeout, only_pending=True, today_only=True)
            _from_memory = False
            if ctp_orders is None:
                if kept_orders:
                    self.print(f"[委托] 步骤6查询超时({qry_order2_timeout}s)，用步骤2保留的 {len(kept_orders)} 条在途快照兜底")
                    ctp_orders = list(kept_orders)
                else:
                    # 步骤2也超时/为空时，兜底若退化为空列表会让在途开仓被漏算 →
                    # 缺额被高估 → 重复补开 → 超仓 → 开平仓振荡（yq02 MA705 事故）。
                    # 改用内存未成交委托兜底：本进程提交的委托不受柜台查询超时影响。
                    ctp_orders = self._pending_orders_from_memory()
                    _from_memory = True
                    self.print(
                        f"[委托] 步骤6查询超时({qry_order2_timeout}s)且步骤2无快照，"
                        f"改用内存未成交委托 {len(ctp_orders)} 条兜底"
                    )
            else:
                ctp_orders = ctp_orders or []
            if ctp_orders:
                self.print(f"[委托] 撤销后剩余 CTP 在途 {len(ctp_orders)} 条")
                if not _from_memory:
                    self._sync_ctp_orders_to_memory(ctp_orders)
            else:
                self.print("[委托] 撤销后无在途委托")
            t_6_done = time.time()
            self.print(f"[同步耗时] 步骤6(二次查单): {(t_6_done - t_phase):.2f}s"); t_phase = t_6_done

            # 7. 构建在途映射
            pending_map = self._build_pending_map(ctp_orders)
            # 兜底合并内存未成交委托：柜台查单偶发超时/返回空时，CTP 侧会漏掉在途开仓，
            # 这里把内存视角的剩余在途量按 key 取 max 补进来（同一委托不重复计入、也不漏计）。
            try:
                for _mo in self._pending_orders_from_memory():
                    _inst = str(_mo.get("InstrumentID", "")).upper()
                    _is_open = str(_mo.get("CombOffsetFlag", "")).strip() == str(tdapi.THOST_FTDC_OF_Open).strip()
                    _d_buy = str(_mo.get("Direction", "")).strip() == str(tdapi.THOST_FTDC_D_Buy).strip()
                    if _is_open:
                        _pos_dir = 2 if _d_buy else 3
                    else:
                        _pos_dir = 3 if _d_buy else 2
                    _remain = int(_mo.get("VolumeTotalOriginal", 0) or 0)
                    _k = (_inst, _pos_dir, _is_open)
                    if _remain > pending_map.get(_k, 0):
                        pending_map[_k] = _remain
            except Exception as _pm_e:
                self.print(f"[委托] 内存在途兜底合并异常: {_pm_e}")
            t_7_done = time.time()
            self.print(f"[同步耗时] 步骤7(构建在途映射): {(t_7_done - t_phase)*1000:.0f}ms"); t_phase = t_7_done

            # 8. 计算有效持仓
            # 修复：只在开仓方向扣减在途委托，不在平仓方向扣减
            # 因为未成交的平仓委托还没减少实际持仓，不应该提前扣减
            # 🧩 组合单在途（InstrumentID=组合代码）展开到两腿：开仓加、平仓减，
            #    否则组合在途对两腿缺额/超额不可见，会每轮重复合成并重复报组合单。
            combo_legs_pending = self._expand_combo_pending_to_legs(pending_map)
            effective_actual = {}
            for key in set(actual_agg.keys()) | set(target.keys()):
                contract, direction = key
                a_vol = actual_agg.get(key, 0)
                pending_open = pending_map.get((contract.upper(), direction, True), 0)
                combo_open = combo_legs_pending.get((contract.upper(), direction, True), 0)
                combo_close = combo_legs_pending.get((contract.upper(), direction, False), 0)
                # 不再扣减 pending_close（未成交的平仓委托不应该提前减少有效持仓）；
                # 组合平仓在途需扣减，避免重复提交组合平单（组合单无法像单腿那样在提交端按合约拦截）。
                pending_close = 0  # pending_map.get((contract.upper(), direction, False), 0)
                effective_actual[key] = a_vol + pending_open + combo_open - combo_close
                if pending_open > 0 or combo_open > 0 or combo_close > 0:
                    self.print(
                        f"[有效持仓] {contract} {'多' if direction == 2 else '空'}: 实际{a_vol} "
                        f"+ 在途开仓{pending_open}(+组合开{combo_open}/-组合平{combo_close}) = {effective_actual[key]}"
                    )

            # 调试：打印 pending_map 中所有开仓委托
            for pm_key, pm_vol in pending_map.items():
                if pm_vol > 0 and len(pm_key) >= 3 and pm_key[2]:  # is_open = True
                    self.print(f"[pending_map] {pm_key[0]} {'多' if pm_key[1] == 2 else '空'} 开仓 {pm_vol} 手")

            # 9. 过滤当前非交易时段的合约
            # 7x24 / simu / --force / --skip-time-check 模式下（_skip_trading_time_check=True）整段跳过，
            # 不调用 get_contracts_trading_status，不丢合约，非开盘时间也能对齐+提交。
            all_contracts = set(contract for contract, _ in set(target.keys()) | set(effective_actual.keys()))
            non_trading_contracts = set()
            if not bool(getattr(self, '_skip_trading_time_check', False)):
                trading_status = get_contracts_trading_status(list(all_contracts))
                for contract in all_contracts:
                    if not trading_status.get(contract, False):
                        non_trading_contracts.add(contract.upper())
                        self.print(f"[非交易时段] {contract} 当前不可交易，跳过对齐")
            else:
                if all_contracts:
                    self.print(f"[信息] _skip_trading_time_check=True：跳过交易时段过滤（7x24/simu/--force），共 {len(all_contracts)} 个合约全部参与对齐")

            # 10. 计算缺额/超额
            missing_orders = []
            excess_orders = []

            # 检查是否有合约在 1009 冷却期（与入口 SYNC_COOLDOWN 保持一致：避免"昨仓/今仓"划分未更新时重复报持仓不足）
            current_time = time.time()
            cooling_contracts = []
            if hasattr(self, '_last_1009_reject'):
                for contract_upper, reject_time in list(self._last_1009_reject.items()):
                    if current_time - reject_time < SYNC_COOLDOWN:
                        cooling_contracts.append(contract_upper)

            # 计算缺额（使用 effective_actual = actual_agg + pending_open）
            # 避免在途开仓委托被错误判断为缺额
            for key, t_vol in target.items():
                contract, direction = key
                if contract.upper() in non_trading_contracts:
                    continue
                effective_vol = effective_actual.get(key, 0)
                if t_vol > effective_vol:
                    # ========== 🛡️ 开软闸 C1：生成阶段再核对 actual_agg + pending_open 是否确实 < target ==========
                    # 兜住「query_orders 超时 → pending_map 丢失 → effective_vol 被算低 → 重复补开」（如13:33:03 br2611前兆）
                    a_vol_check = actual_agg.get(key, 0)
                    p_open_check = pending_map.get((contract.upper(), direction, True), 0)
                    if a_vol_check + p_open_check >= t_vol:
                        self.print(
                            f"[开软闸] {contract} {'多' if direction == 2 else '空'} "
                            f"actual({a_vol_check}) + pending_open({p_open_check}) = {a_vol_check + p_open_check} "
                            f">= target({t_vol})，跳过重复补开（effective_vol={effective_vol} 疑似因查询超时被低估）"
                        )
                        continue
                    planned_vol = t_vol - effective_vol
                    # 限仓/整数倍校验：开仓手数须为品种 open_step 的整数倍且 >= min_open，
                    # 否则报单会被交易所拒（如 PS 需 5 的整数倍）。此处按 open_step 向下取整，
                    # 取整后仍不足 min_open 则本轮跳过，避免反复报非法手数被拒。
                    step, min_open = self._get_open_lot_rule_by_contract(contract)
                    if step > 1 and planned_vol % step != 0:
                        _rounded = (planned_vol // step) * step
                        self.print(
                            f"[手数取整] {contract} {'多' if direction == 2 else '空'}: "
                            f"缺额{planned_vol} 按 open_step={step} 向下取整为 {_rounded}"
                        )
                        planned_vol = _rounded
                    if planned_vol < min_open:
                        self.print(
                            f"[手数跳过] {contract} {'多' if direction == 2 else '空'}: "
                            f"缺额{planned_vol} < min_open({min_open})，本轮跳过开仓（残余留待自然成交）"
                        )
                        continue
                    self.print(f"[缺额计算] {contract} {'多' if direction == 2 else '空'}: 标准{t_vol} vs 有效{effective_vol}, 缺额{planned_vol}")
                    missing_orders.append({
                        "contract": contract,
                        "direction": "buy" if direction == 2 else "sell",
                        "volume": planned_vol,
                    })

            # 计算超额（使用 effective_actual = actual_agg + pending_open）
            # 避免在途开仓委托被错误判断为超额（平掉还没成交的持仓）
            for key, effective_vol in effective_actual.items():
                contract, direction = key
                if contract.upper() in non_trading_contracts:
                    continue
                t_vol = target.get(key, 0)
                vol_to_close = effective_vol - t_vol
                if vol_to_close > 0:
                    # ========== 🛡️ 平软闸 D1：生成阶段用 actual_agg 兜底（不能计划平比实际持有的还多） ==========
                    real_avail = actual_agg.get(key, 0)
                    if real_avail <= 0:
                        continue
                    if vol_to_close > real_avail:
                        self.print(
                            f"[平软闸] {contract} {'多' if direction == 2 else '空'} "
                            f"计划平{vol_to_close}截短到实际持有{real_avail}（effective_vol={effective_vol} 被高估）"
                        )
                        vol_to_close = real_avail
                    if vol_to_close <= 0:
                        continue
                    # 跳过1009冷却期内的合约
                    if contract.upper() in cooling_contracts:
                        self.print(f"[平] {contract} 在1009冷却期内（30秒），跳过本次平仓")
                        continue
                    is_exclude_exit = self._is_contract_excluded(contract)
                    excess_orders.append({
                        "contract": contract,
                        "direction": direction,
                        "volume": vol_to_close,
                        "is_liquidate_mode": getattr(self, '_is_liquidate_mode', False),
                        # exclude 品种老仓退出：与 ratio==0 清仓模式同样走 passive 排队挂单，多赚滑点
                        "is_exclude_exit": is_exclude_exit,
                    })
                    if is_exclude_exit:
                        self.print(
                            f"[exclude-退出] {contract} {'多' if direction == 2 else '空'} "
                            f"计划平 {vol_to_close} 手（命中 exclude，后续永不复开）"
                        )

            # 10. 更新 hold.json
            self._update_hold_json_file()
            t_10_done = time.time()
            self.print(f"[同步耗时] 步骤8~10(计算差异+更新hold): {(t_10_done - t_phase):.2f}s"); t_phase = t_10_done

            # 11. 输出对比摘要
            skipped_contracts = sorted(non_trading_contracts)
            self.print(f"[对比] 标准:{len(target)} 有效:{len(effective_actual)} 缺额:{len(missing_orders)} 超额:{len(excess_orders)} 非交易时段跳过:{len(skipped_contracts)}")
            if missing_orders:
                self.print(f"[缺额] {[mo['contract'] for mo in missing_orders]}")
            if excess_orders:
                self.print(f"[超额] {[eo['contract'] for eo in excess_orders]}")
            if skipped_contracts:
                self.print(f"[跳过] {skipped_contracts}")

            total_target = sum(t for t in target.values())
            total_actual = sum(a for a in actual_agg.values())
            has_diff = bool(missing_orders) or bool(excess_orders)

            # 12. 发送持仓差异通知
            if has_diff:
                diff_lines = [f"🔄 持仓差异检测到（比例={self._position_ratio}），准备同步："]

                if missing_orders:
                    total_missing = sum(mo["volume"] for mo in missing_orders)
                    diff_lines.append(f"📈 缺额开仓 ({len(missing_orders)} 个合约，共 {total_missing} 手):")
                    for mo in missing_orders:
                        d = "买" if mo["direction"] == "buy" else "卖"
                        diff_lines.append(f"  {mo['contract']} {d} {mo['volume']}手")
                if excess_orders:
                    total_excess = sum(eo["volume"] for eo in excess_orders)
                    exit_cnt = sum(1 for eo in excess_orders if eo.get("is_exclude_exit"))
                    common_cnt = len(excess_orders) - exit_cnt
                    exit_vol = sum(eo["volume"] for eo in excess_orders if eo.get("is_exclude_exit"))
                    common_vol = total_excess - exit_vol
                    if common_cnt > 0:
                        diff_lines.append(f"📉 超额平仓 ({common_cnt} 个合约，共 {common_vol} 手):")
                        for eo in excess_orders:
                            if eo.get("is_exclude_exit"):
                                continue
                            d = "多" if eo["direction"] == 2 else "空"
                            diff_lines.append(f"  {eo['contract']} {d} {eo['volume']}手")
                    if exit_cnt > 0:
                        diff_lines.append(f"🚪 exclude 品种退出平仓 ({exit_cnt} 个合约，共 {exit_vol} 手，退出后永不复开):")
                        for eo in excess_orders:
                            if not eo.get("is_exclude_exit"):
                                continue
                            d = "多" if eo["direction"] == 2 else "空"
                            diff_lines.append(f"  {eo['contract']} {d} {eo['volume']}手（退出）")

                if skipped_contracts:
                    diff_lines.append(f"⏸️ 以下 {len(skipped_contracts)} 个合约当前非交易时段，已跳过对齐：")
                    diff_lines.append(f"  {', '.join(skipped_contracts)}")

                self._notify_async("🔄 持仓差异检测到，准备同步：\n" + "\n".join(diff_lines))

                success = self._fast_sync(missing_orders, excess_orders, ctp_orders, target, actual_agg, pending_map, cancelled_ctp=cancelled_ctp, hold_mtime=_hold_mtime, non_trading_contracts=set(non_trading_contracts or set()), effective_actual=dict(effective_actual or {}), cooling_contracts=list(cooling_contracts or []))
                t_end = time.time()
                total = t_end - sync_entry_ts
                pre_lag = (sync_entry_ts - _hold_mtime) if _hold_mtime > 0 else 0.0
                self.print(
                    f"[链路总耗时] hold-std写入→CTP报单完成 = 写→同步启动(前导)={pre_lag:.1f}s + 同步内部流程={total:.1f}s "
                    f"= {pre_lag + total:.1f}s"
                )
                self.print("[结论] 同步完成（委托已提交）")
                self._is_first_run = False
                return success
            else:
                self.print("[结论] 当前交易时段内持仓一致，无需操作")
                t_end = time.time()
                self.print(f"[同步耗时] 无差异路径总耗时: {t_end - sync_entry_ts:.1f}s")
                # 这条消息与 base.py 中"15秒持仓巡检"心跳不同：
                # 它表示"某一次实际进入 _do_sync 的完整同步流程（可能是文件变更触发、也可能是巡检触发）
                # 跑完后发现仓位一致"，因此不写固定秒数，避免与巡检心跳秒数形成误导
                aligned_lines = [
                    f"✅ 对齐流程校验通过（{SYNC_COOLDOWN}秒冷却门内）",
                    f"标准持仓: {len(target)} 个合约, {total_target} 手",
                    f"实际持仓: {len(actual_agg)} 个合约, {total_actual} 手",
                    f"状态: 当前交易时段内仓位一致 ✓",
                ]
                if skipped_contracts:
                    aligned_lines.append(f"⏸️ 以下 {len(skipped_contracts)} 个合约当前非交易时段，已跳过对齐：")
                    aligned_lines.append(f"  {', '.join(skipped_contracts)}")
                self._notify_async("\n".join(aligned_lines))
                self._is_first_run = False
                return True
        except Exception as e:
            import traceback
            self.print(f"[异常] _do_sync 出错: {e}")
            traceback.print_exc()
            return False

    # ------------------------------------------------------------------
    # 🧩 套利组合单（交易所原生 SPD 标准套利，原子撮合，杜绝瘸腿）
    # ------------------------------------------------------------------
    def _combo_sort_key(self, contract: str) -> Optional[int]:
        """解析合约尾部数字为「年*12+月」近似排序键，用于区分近月/远月。无法解析返回 None。"""
        s = str(contract or "").strip().upper()
        if not s:
            return None
        tail = ""
        for ch in reversed(s):
            if ch.isdigit():
                tail = ch + tail
            else:
                break
        if len(tail) < 3:
            return None
        try:
            year = int(tail[:-2])
            month = int(tail[-2:])
        except ValueError:
            return None
        if month < 1 or month > 12:
            return None
        return year * 12 + month

    def _extract_combo_groups(self, missing_orders: list, excess_orders: list) -> list:
        """自动识别可合成为「交易所原生跨期套利组合单」的两腿（不依赖 arb-pairs.json）。

        只有以下 3 家交易所上市了交易所原生组合合约（跨期套利）：
          · 郑商所 CZCE -> "SPD 近月&远月"（跨期前缀 SPD）
          · 大商所 DCE  -> "SP 近月&远月"（跨期前缀 SP）
          · 广期所 GFEX -> "SP 近月&远月"（跨期前缀 SP）
        上期所/能源中心/中金所没有原生组合合约（第三方软件自定义组合会瘸腿），故不参与。

        识别条件（同一相位内）：
          · 交易所属于上述 3 家
          · 同一品种（合约代码去掉尾部数字后相同）
          · 方向相反、数量相等、交割月份不同（构成跨期价差）

        满足则把这两腿从对应列表中移除，生成一条组合单描述；其余保持单腿原样。
        腿序：近月=第一腿，远月=第二腿；买组合=买近月+卖远月（组合方向取近月腿方向）。
        返回组合单描述列表。
        """
        # 支持原生组合合约的交易所 -> 跨期套利前缀
        combo_prefix = {"CZCE": "SPD", "DCE": "SP", "GFEX": "SP"}
        groups: list = []
        remove = {"open": set(), "close": set()}

        def _order_dir(order: dict, is_open: bool) -> Optional[str]:
            d = order.get("direction")
            if is_open:
                return d if d in ("buy", "sell") else None
            try:
                pd = int(d)
            except (TypeError, ValueError):
                return None
            # CTP PosiDirection：2=多头(卖平)，3=空头(买平)
            if pd == 2:
                return "sell"
            if pd == 3:
                return "buy"
            return None

        def _try_phase(orders, is_open):
            rs = remove["open" if is_open else "close"]
            # 按 (交易所, 品种) 归组
            buckets = {}
            for i, o in enumerate(orders):
                # 组合代码须用柜台实际大小写（DCE/GFEX 小写、CZCE 大写）
                c = self._standardize_contract(o.get("contract", ""))
                if not c:
                    continue
                ex = str(self._get_contract_info(c).get("ExchangeID", "")).upper() or self._guess_exchange(c)
                if ex not in combo_prefix:
                    continue
                prod = self._product_from_contract_upper(c.upper())
                if not prod:
                    continue
                buckets.setdefault((ex, prod), []).append((i, c, o))

            for (ex, _prod), items in buckets.items():
                # 计算各合约的近/远月排序键（无法解析的腿跳过）
                sk = {}
                for _i, c, _o in items:
                    k = self._combo_sort_key(c)
                    if k is not None:
                        sk[c] = k
                used_contracts = set()
                for x in range(len(items)):
                    ix, cx, ox = items[x]
                    if ix in rs or cx in used_contracts:
                        continue
                    dx = _order_dir(ox, is_open)
                    if not dx or cx not in sk:
                        continue
                    try:
                        vx = int(ox.get("volume", 0) or 0)
                    except (TypeError, ValueError):
                        continue
                    if vx <= 0:
                        continue
                    # 找一条等量、方向相反、不同月份的同品种腿配对
                    for y in range(len(items)):
                        if y == x:
                            continue
                        iy, cy, oy = items[y]
                        if iy in rs or cy in used_contracts or cy == cx or cy not in sk:
                            continue
                        dy = _order_dir(oy, is_open)
                        if not dy or dy == dx or sk[cy] == sk[cx]:
                            continue
                        try:
                            vy = int(oy.get("volume", 0) or 0)
                        except (TypeError, ValueError):
                            continue
                        if vy != vx:
                            continue
                        near, far = (cx, cy) if sk[cx] < sk[cy] else (cy, cx)
                        near_dir = dx if near == cx else dy
                        rs.add(ix)
                        rs.add(iy)
                        used_contracts.add(cx)
                        used_contracts.add(cy)
                        groups.append({
                            "combo_code": f"{combo_prefix[ex]} {near}&{far}",
                            "exchange": ex,
                            # 买组合 = 买第一腿(近月)+卖第二腿(远月)：组合方向取近月腿方向
                            "direction": near_dir,
                            "volume": vx,
                            "is_open": is_open,
                            "near": near,
                            "far": far,
                            "legs": [
                                {"contract": cx, "order_dir": dx, "volume": vx, "orig": ox},
                                {"contract": cy, "order_dir": dy, "volume": vy, "orig": oy},
                            ],
                            "is_liquidate_mode": bool(ox.get("is_liquidate_mode", False) or oy.get("is_liquidate_mode", False)),
                            "is_exclude_exit": bool(ox.get("is_exclude_exit", False) or oy.get("is_exclude_exit", False)),
                        })
                        break

        _try_phase(missing_orders, True)
        _try_phase(excess_orders, False)

        if remove["open"]:
            missing_orders[:] = [o for i, o in enumerate(missing_orders) if i not in remove["open"]]
        if remove["close"]:
            excess_orders[:] = [o for i, o in enumerate(excess_orders) if i not in remove["close"]]

        if groups:
            self.print(
                f"[套利组合单] 识别到 {len(groups)} 个可合成原生跨期套利组合单的两腿："
                + ", ".join(f"{g['combo_code']}({g['direction']}×{g['volume']}{'开' if g['is_open'] else '平'})" for g in groups)
            )
        return groups

    def _calc_combo_spread(self, group: dict, market_data_map: dict,
                           use_passive: Optional[bool] = None) -> Tuple[Optional[float], str]:
        """计算组合单价差（近月价 - 远月价）。价差允许为负。返回 (spread, note)。

        use_passive：
          · None（默认）= 按开/平相位与账户 passive 配置自动决定（首次定价用）；
          · True/False   = 强制按被动排队价 / 主动对价取价（撤单重挂再定价用）。
        """
        near = group["near"]
        far = group["far"]
        legs = group.get("legs", [])
        is_open = bool(group.get("is_open"))

        def _leg_dir(c):
            for lg in legs:
                if lg["contract"] == c:
                    return lg["order_dir"]
            return None

        def _md(c):
            md = market_data_map.get(c)
            if md:
                return md
            try:
                return self.query_market_data(c, timeout=3, max_retries=1)
            except Exception:
                return None

        md_near = _md(near)
        md_far = _md(far)
        if not md_near or not md_far:
            return None, "近月/远月行情缺失"

        if use_passive is None:
            if is_open:
                use_passive = bool(getattr(self, '_passive_mode', False))
            else:
                # 与单腿平仓口径保持一致：排除退出(exclude_exit)强制 aggressive，
                # 其余在「清仓模式(is_liquidate_mode) 或 passive 账户」时走 passive。
                use_passive = ((not bool(group.get("is_exclude_exit")))
                               and (bool(group.get("is_liquidate_mode"))
                                    or bool(getattr(self, '_passive_mode', False))))

        def _px(md, order_dir):
            if order_dir == "buy":
                p = md.get("BidPrice1") if use_passive else md.get("AskPrice1")
                if not _is_valid_positive_price(p):
                    p = md.get("LastPrice")
            else:
                p = md.get("AskPrice1") if use_passive else md.get("BidPrice1")
                if not _is_valid_positive_price(p):
                    p = md.get("LastPrice")
            return p

        near_px = _px(md_near, _leg_dir(near))
        far_px = _px(md_far, _leg_dir(far))
        if not _is_valid_positive_price(near_px) or not _is_valid_positive_price(far_px):
            return None, f"腿价无效(近={near_px!r}, 远={far_px!r})"
        spread = float(near_px) - float(far_px)
        return spread, f"近{near}@{near_px} - 远{far}@{far_px} = {spread:.4f}"

    def _restore_combo_legs(self, group: dict, missing_orders: list, excess_orders: list):
        """组合单被拒/失败时，把两腿还原为原单腿单（交回对应提交路径）。"""
        target = missing_orders if group.get("is_open") else excess_orders
        if target is None:
            return
        for lg in group.get("legs", []):
            orig = lg.get("orig")
            if isinstance(orig, dict):
                target.append(dict(orig))
            else:
                target.append({
                    "contract": lg["contract"],
                    "direction": lg["order_dir"],
                    "volume": int(lg["volume"]),
                })

    def _submit_combo_serial(self, groups: list, market_data_map: dict,
                             missing_orders: list = None, excess_orders: list = None) -> list:
        """串行提交组合单。被拒/失败/无法定价时把两腿还原为单腿单。

        返回成功提交的组合单记录列表 [{"contract","direction","volume","price"}, ...]。
        """
        records: list = []
        if not groups:
            return records

        # 平仓相位：提交前刷新一次持仓（软闸取两腿持仓 min 用）
        if any(not g.get("is_open") for g in groups):
            try:
                _lp = self.query_positions(timeout=5)
                if _lp:
                    self._actual_positions = _lp
            except Exception:
                pass

        for cg in groups:
            combo_code = cg["combo_code"]
            direction = cg["direction"]
            try:
                volume = int(cg["volume"])
            except (TypeError, ValueError):
                volume = 0
            if volume <= 0:
                continue
            is_open = bool(cg.get("is_open"))
            offset_flag = tdapi.THOST_FTDC_OF_Open if is_open else tdapi.THOST_FTDC_OF_Close

            # 平仓相位：两腿实际持仓取 min 软闸，避免任一条腿持仓不足导致组合平失败
            if not is_open:
                try:
                    leg_pos = []
                    for lg in cg.get("legs", []):
                        pos_dir = 3 if lg["order_dir"] == "buy" else 2  # 买平=空头持仓(3)；卖平=多头持仓(2)
                        leg_pos.append(int(self._get_actual_position_volume(lg["contract"], pos_dir) or 0))
                    min_pos = min(leg_pos) if leg_pos else 0
                    if min_pos <= 0:
                        self.print(f"[组合平跳过] {combo_code} 两腿实际持仓不足 {leg_pos}，跳过（避免瘸腿）")
                        continue
                    if min_pos < volume:
                        self.print(f"[组合平软闸🛡️] {combo_code} 计划{volume}手 → 两腿持仓取min={min_pos}手")
                        volume = min_pos
                except Exception as _e:
                    self.print(f"[组合平跳过] {combo_code} 两腿持仓检查异常：{_e}，跳过")
                    continue

            spread, note = self._calc_combo_spread(cg, market_data_map)
            if spread is None:
                self.print(f"[组合单跳过] {combo_code} 无法定价（{note}）→ 降级为两条单腿")
                self._restore_combo_legs(cg, missing_orders, excess_orders)
                continue

            ok = self._place_combo_order(
                combo_code=combo_code,
                exchange_id=cg["exchange"],
                direction=direction,
                volume=volume,
                limit_price=spread,
                offset_flag=offset_flag,
                legs=cg.get("legs"),
                is_liquidate_mode=bool(cg.get("is_liquidate_mode", False)),
                is_exclude_exit=bool(cg.get("is_exclude_exit", False)),
            )
            if ok:
                self.print(f"[组合报单] {combo_code} 提交成功 价差={spread:.4f}（{note}）")
                records.append({
                    "contract": combo_code,
                    "direction": direction,
                    "volume": volume,
                    "price": spread,
                })
            else:
                self.print(f"[组合单降级] {combo_code} 报单被拒/失败 → 降级为两条单腿重新提交")
                try:
                    self._notify_async(f"⚠️ 套利组合单被拒绝，已降级为两条单腿\n组合：{combo_code}")
                except Exception:
                    pass
                self._restore_combo_legs(cg, missing_orders, excess_orders)
            time.sleep(0.2)
        return records

    def _fast_sync(self, missing_orders: list, excess_orders: list, ctp_orders: list, target: dict = None, actual_agg: dict = None, pending_map: dict = None, cancelled_ctp: list = None, hold_mtime: float = 0, non_trading_contracts=None, effective_actual: dict = None, cooling_contracts=None) -> bool:
        """快速同步：并行查询 + 批量提交"""
        if target is None:
            target = {}
        if actual_agg is None:
            actual_agg = {}
        if pending_map is None:
            pending_map = {}
        if cancelled_ctp is None:
            cancelled_ctp = []

        self.print("=" * 50)
        self.print("【快速同步模式】")
        self.print("=" * 50)
        _t_fast_start = time.time()

        # ============================================================
        # 🛡️ F 总闸：最终提交前的绝对数学不可能成立拦截
        #   独立于 B1~B3 / C1~C2 / D1~D2 / Fix3 全部上游逻辑，
        #   只要外部事实(actual>0但缺全仓; 或缺手>目标×1.1)成立就直接 ABORT 全弃。
        #   任何未来新增的同步入口（哪怕绕过 sync_and_trade 直接调 _fast_sync）
        #   都被这道闸口兜住。
        #   2026-09-21 升级：命中后先回看「actual 历史环形缓存」，
        #     连续 3 轮处于同一小量级 → 真清仓放行；
        #     历史有≥1.5×本次的大 actual → 替换 actual 重算 missing/excess 二次校验。
        #     返回 (ok, rewritten_actual, rewritten_missing, rewritten_excess)。
        # ============================================================
        f_result = self._guard_final_total_missing(
            missing_orders=missing_orders,
            excess_orders=excess_orders,
            target=target,
            actual_agg=actual_agg,
            pending_map=pending_map,
            non_trading_contracts=non_trading_contracts,
            effective_actual=effective_actual,
            cooling_contracts=cooling_contracts,
        )
        f_ok = False
        f_new_actual = None
        f_new_missing = None
        f_new_excess = None
        try:
            if isinstance(f_result, (list, tuple)) and len(f_result) >= 4:
                f_ok = bool(f_result[0])
                f_new_actual = f_result[1]
                f_new_missing = f_result[2]
                f_new_excess = f_result[3]
            else:
                f_ok = bool(f_result)
        except Exception:
            f_ok = False
        if not f_ok:
            self.print("[F总闸] 🛡️ 本轮同步已被数学绝对拦截，完全 ABORT，不提交任何委托。")
            return False
        if f_new_actual is not None:
            actual_agg = dict(f_new_actual)
        if f_new_missing is not None:
            missing_orders = list(f_new_missing)
        if f_new_excess is not None:
            excess_orders = list(f_new_excess)
        # ============================================================
        # 🛡️ 冷启动额外保护（首仓防御）：
        #   若是 _is_first_run 且 missing_orders 合约数超过一半目标或>10个，
        #   - 等 3 秒让 CTP 持仓刷新延迟稳定下来（避免首秒脏空）
        #   - 独立再查一次 positions，重新聚合同 actual_agg2，
        #     如果 actual_agg2 的总手数 > 传入 actual_agg 的 1.5 倍或合约数多>5，
        #     说明传入的 actual_agg 明显被低估了，本轮 ABORT 等待下一轮。
        # ============================================================
        if bool(getattr(self, '_is_first_run', True)) and len(missing_orders) >= 10:
            self.print(
                f"[🔒首仓防御] 首次运行且批量缺额合约={len(missing_orders)} 个，"
                f"等待3s让CTP持仓刷新稳定后再重查一次..."
            )
            time.sleep(3.0)
            try:
                re_positions = self.query_positions(timeout=10, retries=2) or []
            except Exception as _re:
                self.print(f"[🔒首仓防御] 重查持仓异常：{_re}，本轮保守弃单")
                return False
            actual_agg2 = {}
            try:
                # 直接聚合重查返回的局部快照，不再临时篡改共享的 self._actual_positions
                # （篡改窗口会与巡检/查仓并发读取同一份数据，属于同类竞态隐患）
                actual_agg2 = self._aggregate_actual_positions(re_positions) or {}
            except Exception as _agg_e:
                self.print(f"[🔒首仓防御] 重查聚合异常：{_agg_e}，本轮保守弃单")
                return False
            _total2 = sum(actual_agg2.values())
            _total_orig = sum((actual_agg or {}).values())
            _n2 = len(actual_agg2)
            _n_orig = len(actual_agg or {})
            self.print(
                f"[🔒首仓防御] 重查结果：原聚合={_n_orig}合约/{_total_orig}手 "
                f"重查聚合={_n2}合约/{_total2}手"
            )
            # 严重不一致：重查比原来多 5 合约以上 OR 多 50% 手数以上
            _bad_n = (_n2 - _n_orig) >= 5
            _bad_v = (_total_orig > 0 and _total2 >= _total_orig * 1.5 + 2) or (_total_orig == 0 and _total2 > 10)
            if _bad_n or _bad_v:
                lines = [
                    "🛡️ 首仓防御：重查持仓发现原聚合严重低估，本轮弃单：",
                    f"  原聚合={_n_orig}合约/{_total_orig}手",
                    f"  重查聚合={_n2}合约/{_total2}手",
                    "  -> 拒绝首轮大批量补开，等待下一轮用新持仓重新计算。",
                ]
                m = "\n".join(lines)
                self.print(m)
                try:
                    self._notify_async(m)
                except Exception:
                    pass
                return False
            # 首仓分批：如果 missing_orders > 目标的 60% 合约数（即接近全仓首开），
            # 先只开一半，另一半留给下一轮，避免一次性压 38 合约触发 CTP 风控或报单流控。
            n_target = len(target or {})
            if n_target > 10 and len(missing_orders) >= int(n_target * 0.6):
                half = max(1, len(missing_orders) // 2)
                dropped = missing_orders[half:]
                missing_orders[:] = missing_orders[:half]
                dropped_names = [(m.get("contract",""), m.get("direction",""), m.get("volume",0)) for m in dropped]
                tag_msg = (
                    f"[🔒首仓分批] 首运行缺{len(missing_orders)+len(dropped)}个合约已达"
                    f"目标{n_target}的60%以上，先开一半({len(missing_orders)})，"
                    f"留{len(dropped)}个到下一轮：{dropped_names[:10]}"
                    + ("..." if len(dropped_names) > 10 else "")
                )
                self.print(tag_msg)

        # ============================================================
        # 🧩 套利组合单预提取（交易所原生跨期套利组合，原子撮合，杜绝瘸腿）
        #   自动识别同相位内「同交易所/同品种、方向相反、数量相等、月份不同」的两腿
        #   （仅 CZCE/DCE/GFEX 有原生组合合约），合成为一条组合单；
        #   被柜台拒绝时再降级还原为两条单腿。
        # ============================================================
        combo_groups = []
        try:
            combo_groups = self._extract_combo_groups(missing_orders, excess_orders)
        except Exception as _ce:
            self.print(f"[套利组合单] 预提取异常，本次跳过组合单合成：{_ce}")
            combo_groups = []

        # ============================================================
        # passive 成交速率预热订阅（仅 passive 账户）：提前订阅候选合约，攒够 tick 才能算速率
        # ============================================================
        try:
            self._prewarm_passive_rate_subscriptions()
        except Exception:
            pass

        # ============================================================
        # 第一阶段：并行查询所有行情
        # ============================================================
        self.print("[快速] 第一阶段：并行查询行情...")
        all_contracts = set([mo["contract"] for mo in missing_orders] + [eo["contract"] for eo in excess_orders])
        # 组合单两腿也纳入行情查询范围（组合价差需两腿行情定价）
        for _cg in combo_groups:
            for _lg in _cg.get("legs", []):
                try:
                    all_contracts.add(_lg["contract"])
                except Exception:
                    pass
        market_data_map = {}
        md_lock = threading.Lock()

        def _query_batch(contracts):
            for contract in contracts:
                md = self.query_market_data(contract, timeout=5, max_retries=3)
                if md:
                    with md_lock:
                        market_data_map[contract] = md
                    # ---------- 关键：拿到行情后立刻写入永久已知价缓存（磁盘持久化 + 异步刷盘）----------
                    # 次主力合约（SM701 等）30+ 分钟才一笔 tick，
                    # 只要曾经拿到过一次，以后就算 md_provider 超时也能在 4 层兜底第 4 层命中。
                    # 封装到 base.py 的 _update_last_known_prices：
                    #   - 内置 _last_known_prices_lock（RLock 重入锁，并发查询多线程写入安全）
                    #   - 变更后立刻 daemon 线程写 tmp + replace 原子刷盘
                    #   - 任何异常全吞，不影响行情查询主流程。
                    try:
                        self._update_last_known_prices(
                            contract=contract,
                            last_price=md.get("LastPrice"),
                            bid_price1=md.get("BidPrice1"),
                            ask_price1=md.get("AskPrice1"),
                            ts=time.time(),
                        )
                    except Exception:
                        pass

        # 并行查询（每批8个）
        MAX_WORKERS = 8
        contract_list = list(all_contracts)
        threads = []
        for i in range(0, len(contract_list), MAX_WORKERS):
            batch = contract_list[i:i + MAX_WORKERS]
            t = threading.Thread(target=_query_batch, args=(batch,))
            threads.append(t)
            t.start()
        for t in threads:
            t.join()

        self.print(f"[快速] 行情查询完成: {len(market_data_map)}/{len(all_contracts)} 个")

        # ============================================================
        # 第二阶段：串行提交开仓委托（与 PositionManagerUI.py 一致，避免并发压垮 CTP API）
        # ============================================================
        submitted_open = [0]
        skip_open = [0]
        open_orders = []  # 记录已提交的委托

        def _submit_open_serial():
            """串行提交开仓委托（与 PositionManagerUI.py 保持一致）"""
            for mo in missing_orders:
                contract = mo["contract"]
                # 【最小开仓/整数倍拦截】：开仓手数不满足品种 min_open / open_step 整数倍时
                # 直接不报单（如 PS 需 5 的整数倍、LC 需 2 的整数倍；残余 3 手报单必被交易所拒），
                # 避免反复报单被拒刷屏。该拦截在提交端兜底，覆盖所有缺额来源（含 F 总闸重算路径）。
                _ov_step, _ov_min = self._get_open_lot_rule_by_contract(contract)
                try:
                    _ov_vol = int(mo.get("volume", 0) or 0)
                except (TypeError, ValueError):
                    _ov_vol = 0
                if _ov_vol < _ov_min or (_ov_step > 1 and _ov_vol % _ov_step != 0):
                    self.print(
                        f"[最小开仓拦截] {contract} {mo.get('direction','')} 计划{_ov_vol}手 "
                        f"< min_open({_ov_min}) 或非 open_step({_ov_step}) 整数倍，取消本次报单"
                    )
                    skip_open[0] += 1
                    continue
                # 【开仓双保险拦截】：exclude 品种永不复新开仓
                # 正常情况下：_parse_hold_std 阶段 exclude 已剔除，到不了 missing_orders；
                # 这道保险是为了防止未来改动 _parse_hold_std 逻辑时意外放行 exclude 开仓。
                if self._is_contract_excluded(contract):
                    self.print(
                        f"[开] {contract} 命中 exclude 品种，开仓指令被拦截（永不复开）。"
                        f"若实际仍有该合约老仓，会在超额段走 exclude 退出平仓。"
                    )
                    skip_open[0] += 1
                    continue
                md = market_data_map.get(contract)
                _open_cache_fallback = False
                _open_lk_fallback = False
                _open_lk_ts = ""
                if not md:
                    # 与平仓阶段相同的双兜底：首阶段没收到首 tick 时，再走一次 prefer_cached=True 查历史缓存
                    # （开仓用的是标准仓里的新合约，首次订阅后首 tick 可能晚几秒/几十秒到）
                    _md_provider = getattr(self, '_md_provider', None)
                    if _md_provider is not None:
                        try:
                            md = _md_provider.get_quote(contract, timeout=3.0, auto_subscribe=True, prefer_cached=True)
                        except Exception:
                            md = None
                    if not md and _md_provider is not None:
                        try:
                            _k = str(contract).strip().upper()
                            with _md_provider._quotes_lock:
                                _d = _md_provider._quotes.get(_k)
                            if _d:
                                md = dict(_d)
                                _open_cache_fallback = True
                        except Exception:
                            md = None
                    # ---------- 开仓阶段第 4 层兜底：永久已知价缓存 ----------
                    # 注意：开仓如果完全没有历史行情数据，宁可跳过（避免开错价）；
                    # 但如果历史上曾经拿到过一次行情（_last_known_prices 有），哪怕是老的也用，避免永久开不出来。
                    if not md:
                        try:
                            _k2 = str(contract).strip().upper()
                            _lkt = getattr(self, '_last_known_prices', None) or {}
                            _lk = _lkt.get(_k2)
                            if _lk and isinstance(_lk, dict):
                                def _ok2(x):
                                    try:
                                        fv = float(x); return math.isfinite(fv) and 0 < fv < 1e9
                                    except Exception:
                                        return False
                                lp_ok = _ok2(_lk.get("LastPrice"))
                                b1_ok = _ok2(_lk.get("BidPrice1"))
                                a1_ok = _ok2(_lk.get("AskPrice1"))
                                if lp_ok or b1_ok or a1_ok:
                                    base = float(_lk.get("LastPrice")) if lp_ok else (float(_lk.get("BidPrice1")) if b1_ok else float(_lk.get("AskPrice1")))
                                    md = {
                                        "InstrumentID": contract,
                                        "LastPrice": base,
                                        "BidPrice1": float(_lk.get("BidPrice1")) if b1_ok else base,
                                        "AskPrice1": float(_lk.get("AskPrice1")) if a1_ok else base,
                                    }
                                    _open_lk_fallback = True
                                    try:
                                        import datetime as _dt_lk2
                                        _t = float(_lk.get("_ts", 0) or 0)
                                        if _t > 0:
                                            _open_lk_ts = ", 缓存时间=" + _dt_lk2.datetime.fromtimestamp(_t).strftime("%H:%M:%S")
                                    except Exception:
                                        pass
                        except Exception:
                            md = None
                            _open_lk_fallback = False
                if not md:
                    exact = self._standardize_contract(contract)
                    _dir = "买" if mo.get("direction") == "buy" else "卖"
                    _vol = mo.get("volume", 0)
                    # 当前轮拿不到 md 就立刻启动一个后台异步 MdApi 订阅线程（不阻塞本轮同步主流程）
                    # 后台线程长等 60s 拿首 tick，回填缓存后下一轮 sync/巡检直接命中 prefer_cached + 永久已知价
                    _async_submitted = False
                    try:
                        if hasattr(self, 'submit_async_market_fetch'):
                            _async_submitted = bool(self.submit_async_market_fetch(contract))
                    except Exception:
                        _async_submitted = False
                    _async_tag = "；已启动后台异步行情回填订阅，下一轮同步时命中缓存" if _async_submitted else ""
                    self.print(
                        f"[开跳过] {contract}({exact}) {_dir}{_vol}手: 第一阶段行情查询失败，"
                        f"已尝试：1) prefer_cached=True 再查 2) md_provider._quotes 历史缓存回退 3) _last_known_prices 永久已知价缓存；"
                        f"仍空 => 开仓属于选择性收益端，不启用涨跌停超价兜底（避免无行情时乱入仓），建议下一轮重试或人工确认。"
                        f"{_async_tag}"
                    )
                    skip_open[0] += 1
                    continue
                elif _open_cache_fallback:
                    self.print(f"[信息] {contract} 使用 md_provider._quotes 历史缓存行情定价（次主力/新合约首tick未达，历史价可用）")
                elif _open_lk_fallback:
                    self.print(f"[信息] {contract} 使用 _last_known_prices 永久已知价定价（md_provider未返回新 tick%s）" % _open_lk_ts)

                # 检查在途委托
                mo_upper = contract.upper()
                need_new_order = True
                wait_s = int(getattr(self, '_passive_wait_seconds', 300) or 300)
                use_passive = bool(getattr(self, '_passive_mode', False))
                info = self._get_contract_info(contract)
                price_tick = info.get("PriceTick", 1.0) if info else 1.0

                # 调试：打印所有 ctp_orders 中该合约的委托
                for o in ctp_orders:
                    if o.get("InstrumentID", "").upper() == mo_upper:
                        self.print(f"[开调试] 找到委托: {o.get('InstrumentID')} Dir={o.get('Direction')} Offset={o.get('CombOffsetFlag')} Status={o.get('OrderStatus')}")
                for o in ctp_orders:
                    if (o.get("InstrumentID", "").upper() == mo_upper
                        and str(o.get("Direction", "")).strip() == (tdapi.THOST_FTDC_D_Buy if mo["direction"] == "buy" else tdapi.THOST_FTDC_D_Sell).strip()
                        and str(o.get("CombOffsetFlag", "")).strip() == str(tdapi.THOST_FTDC_OF_Open).strip()
                        and str(o.get("OrderStatus", "")).strip() in ("1", "3")):

                        last_price = o.get("LimitPrice", 0)
                        elapsed = _ctp_order_elapsed_seconds(o, time.time())

                        # passive 开仓：挂单 < wait_s 秒 一律保留，不做"价格变了就撤"
                        if use_passive and elapsed < wait_s:
                            self.print(f"[开] {contract} passive挂单保留：{elapsed:.0f}s < {wait_s}s，价格{last_price}，等待排队")
                            need_new_order = False
                            skip_open[0] += 1
                            break

                        # 计算"当前应考虑的重挂价"：aggressive 直接对手价；passive 则逐档 +1 tick
                        if mo["direction"] == "buy":
                            agg_price = _safe_price(md.get("AskPrice1", 0)) or _safe_price(md.get("LastPrice", 0))
                            if use_passive:
                                cur_price, step_tag = _passive_next_tick_price(
                                    "buy", float(last_price or 0), md, price_tick
                                )
                                current_price = cur_price
                            else:
                                current_price = agg_price
                                step_tag = "aggressive-ask"
                        else:
                            agg_price = _safe_price(md.get("BidPrice1", 0)) or _safe_price(md.get("LastPrice", 0))
                            if use_passive:
                                cur_price, step_tag = _passive_next_tick_price(
                                    "sell", float(last_price or 0), md, price_tick
                                )
                                current_price = cur_price
                            else:
                                current_price = agg_price
                                step_tag = "aggressive-bid"

                        # 是否需要撤单重挂：
                        #  - passive 模式：超过 wait_s 且 价格变化 >= 1 tick 才重挂（逐档咬盘口）
                        #  - aggressive：只要价格变化 >= 1 tick 就重挂（原来的语义）
                        price_changed = (
                            _is_valid_positive_price(last_price)
                            and _is_valid_positive_price(current_price)
                            and abs(current_price - last_price) >= price_tick
                        )

                        if price_changed:
                            self.print(f"[开] {contract} 撤单重挂: {last_price}->{current_price} ({step_tag})"
                                       f" elapsed={elapsed:.0f}s passive={int(use_passive)}")
                            order_sys_id = o.get("OrderSysID", "")
                            exchange_id = o.get("ExchangeID", "")
                            if order_sys_id:
                                self._cancel_order_by_sysid(order_sys_id, exchange_id, contract)
                            else:
                                self.cancel_order(o.get("OrderRef", ""))
                            time.sleep(0.5)  # 等待撤单完成
                        else:
                            # 价格没变化，保持等待
                            self.print(f"[开] {contract} 在途足够且价格未变({step_tag})，保持等待 elapsed={elapsed:.0f}s")
                            need_new_order = False
                            skip_open[0] += 1
                        break

                if not need_new_order:
                    time.sleep(0.2)
                    continue

                # ========== 🛡️ Fix3 同合约短时间重开保护（防 double submit，如 br2611 前兆） ==========
                # 同一合约同方向 <3s 内发生过撤单/拒绝 → 本轮不再立即补开，等下一轮同步（0.5s 扫描粒度会很快追上来）
                # 【方向编码对齐 target/actual_agg/pending_map】：2=多/买入方向，3=空/卖出方向（CTP PosiDirection 枚举）
                dir2 = 2 if mo["direction"] == "buy" else 3
                now_ts = time.time()
                recent_cancel_hit = False
                recent_reason = ""
                # 命中 a)：本轮回撤单列表 cancelled_ctp 中刚撤过相同方向的开仓
                for co in cancelled_ctp:
                    co_instr = str(co.get("InstrumentID", "")).upper()
                    co_dir = str(co.get("Direction", "")).strip()
                    co_offset = str(co.get("CombOffsetFlag", "")).strip()
                    if co_instr != mo_upper:
                        continue
                    want_dir = (tdapi.THOST_FTDC_D_Buy if mo["direction"] == "buy" else tdapi.THOST_FTDC_D_Sell).strip()
                    if co_dir == want_dir and co_offset == str(tdapi.THOST_FTDC_OF_Open).strip():
                        recent_cancel_hit = True
                        recent_reason = "本轮刚撤过该合约同方向开仓(cancelled_ctp)"
                        break
                # 命中 b)：本地 _orders 内存中近 3s 内的撤单 / 拒绝记录
                if not recent_cancel_hit:
                    with self._order_lock:
                        for _ref, _info in list(self._orders.items()):
                            if str(_info.get("instr", "")).upper() != mo_upper:
                                continue
                            _info_dir = _info.get("direction", "")
                            _info_offset = _info.get("offset_flag", "")
                            if _info_dir != mo["direction"]:
                                continue
                            if _info_offset != tdapi.THOST_FTDC_OF_Open:
                                continue
                            _status = str(_info.get("OrderStatus", "")).strip()
                            _status_time = float(_info.get("status_ts", 0) or 0)
                            # 5: 已撤单 / a: 拒单 / 4: 撤单中（兼容状态码）
                            if _status in ("5", "a", "6", "4") and (now_ts - _status_time) < 3.0:
                                recent_cancel_hit = True
                                recent_reason = f"本地_orders 3s内状态={_status} elapsed={now_ts - _status_time:.1f}s"
                                break
                # 命中 c)：_last_1009_reject 中该合约仍在冷却（虽然生成段已有，但提交端兜底）
                if not recent_cancel_hit and hasattr(self, '_last_1009_reject'):
                    rej_ts = self._last_1009_reject.get(mo_upper, 0)
                    if 0 < (now_ts - rej_ts) < SYNC_COOLDOWN:
                        recent_cancel_hit = True
                        recent_reason = f"1009拒绝冷却期内 {now_ts - rej_ts:.1f}s<{SYNC_COOLDOWN}s"
                if recent_cancel_hit:
                    self.print(
                        f"[重开保护🛡️] {contract} {mo['direction']} vol={mo['volume']} → 本轮跳过不补开 "
                        f"（原因: {recent_reason}）→ 等下一轮同步再核对"
                    )
                    skip_open[0] += 1
                    time.sleep(0.2)
                    continue
                # ========== Fix3 结束 ==========

                # 下单
                # 开仓定价策略：
                #  - passive_mode=True（套利跟单被动模式）：用被动排队价，挂买一/卖一排队，赚滑点
                #       买开 = BidPrice1（买一排队价），卖开 = AskPrice1（卖一排队价）
                #  - passive_mode=False（默认）：用 aggressive 主动吃单价，尽快成交
                #       买开 = AskPrice1（卖一主动吃），卖开 = BidPrice1（买一主动吃）
                info = self._get_contract_info(contract)
                if not info:
                    self.print(f"[开] {contract} 获取合约信息失败，跳过")
                    skip_open[0] += 1
                    time.sleep(0.2)
                    continue
                price_tick = info.get("PriceTick", 1.0)

                mode = "passive" if getattr(self, '_passive_mode', False) else "aggressive"
                # passive 弱队改吃单：盘口排队太厚 / 预估成交太慢时，直接降级为对价吃单
                if mode == "passive":
                    try:
                        if self._should_fallback_passive_to_take(md, mo["direction"], contract, tag="开"):
                            mode = "aggressive"
                    except Exception as _pf_e:
                        self.print(f"[警告] {contract} passive 降级判定异常: {_pf_e}")
                limit_price, pricing_note = _calc_limit_price(
                    direction=mo["direction"],
                    md=md,
                    mode=mode,
                    contract=contract,
                    price_tick=price_tick,
                    logger=self,
                )

                if not _is_valid_positive_price(limit_price):
                    self.print(f"[开] {contract} 无有效价格 ({pricing_note})")
                    skip_open[0] += 1
                    time.sleep(0.2)
                    continue

                # ========== 🛡️ 开软闸 C2：提交端再兜底（actual_agg + pending_open >= target 就不提交） ==========
                key_check = (contract, dir2)
                a_check2 = actual_agg.get(key_check, 0)
                p_check2 = pending_map.get((mo_upper, dir2, True), 0)
                t_check2 = target.get(key_check, 0)
                if t_check2 > 0 and a_check2 + p_check2 >= t_check2:
                    self.print(
                        f"[开软闸] {contract} {mo['direction']} actual={a_check2} + pending_open={p_check2} "
                        f"= {a_check2 + p_check2} >= target={t_check2}，跳过重复补开（提交端兜底）"
                    )
                    skip_open[0] += 1
                    time.sleep(0.2)
                    continue

                ok = self._place_order(
                    exchange_id=info["ExchangeID"],
                    instrument_id=contract,
                    direction=mo["direction"],
                    volume=mo["volume"],
                    limit_price=limit_price,
                    offset_flag=tdapi.THOST_FTDC_OF_Open,
                )
                if ok:
                    self.print(f"[开] {contract} 提交成功 @{limit_price}")
                    submitted_open[0] += 1
                    open_orders.append({
                        "contract": contract,
                        "direction": mo["direction"],
                        "volume": mo["volume"],
                        "price": limit_price,
                    })
                else:
                    skip_open[0] += 1

                # 串行执行，每笔间隔 0.2 秒（与 PositionManagerUI.py 一致）
                time.sleep(0.2)

        # ============================================================
        # 🧩 组合单提交（开仓相位）：被拒/失败则还原为两条单腿，
        #    随后由 _submit_open_serial 兜底提交。
        # ============================================================
        _open_combos = [g for g in combo_groups if g.get("is_open")]
        if _open_combos:
            self.print(f"[快速] 组合单阶段：提交 {len(_open_combos)} 个开仓组合单...")
            _open_combo_recs = self._submit_combo_serial(_open_combos, market_data_map, missing_orders, excess_orders)
            if _open_combo_recs:
                open_orders.extend(_open_combo_recs)
                submitted_open[0] += len(_open_combo_recs)
            self.print(f"[快速] 开仓组合单完成: 提交 {len(_open_combo_recs)}/{len(_open_combos)}")

        if missing_orders:
            self.print(f"[快速] 第二阶段：串行提交 {len(missing_orders)} 个开仓委托...")
            _submit_open_serial()
            self.print(f"[快速] 开仓完成: 提交 {submitted_open[0]} / 跳过 {skip_open[0]}")

        # ============================================================
        # 第三阶段：串行提交平仓委托（与 PositionManagerUI.py 一致）
        # ============================================================
        submitted_close = [0]
        skip_close = [0]
        close_orders = []  # 记录已提交的平仓委托
        clipped_cases = []  # 记录所有🛡️软闸截短的案例（开+平），末尾发汇总

        def _submit_close_serial():
            """串行提交平仓委托（与 PositionManagerUI.py 的 _do_close_all_batch 保持一致）"""
            for eo in excess_orders:
                contract = eo["contract"]
                pos_dir = eo["direction"]
                eo_volume = eo["volume"]  # 保存原始计划数量
                _sk_reason = ""

                # 检查该合约+方向是否已有成功的平仓委托在处理中
                # （避免重复提交导致 1009）
                close_dir = "sell" if pos_dir == 2 else "buy"
                pending_close_ref = None
                pending_close_info = None
                with self._order_lock:
                    for ref, info in self._orders.items():
                        if info.get("instr", "").upper() == contract.upper():
                            if info.get("direction") == close_dir:
                                offset = info.get("offset_flag", tdapi.THOST_FTDC_OF_Open)
                                if offset != tdapi.THOST_FTDC_OF_Open:  # 是平仓委托
                                    if self._is_order_pending(info):
                                        pending_close_ref = ref
                                        pending_close_info = info
                                        break
                if pending_close_ref:
                    # 有平仓委托在途，等待30秒检查循环处理
                    tag = "[exclude-退出]" if eo.get("is_exclude_exit") else "[平]"
                    _sk_reason = "已有平仓委托在途"
                    self.print(f"{tag} {contract} 已有平仓委托在途，等待30秒检查循环处理")
                    skip_close[0] += 1
                    time.sleep(0.2)
                    if _sk_reason:
                        self.print(f"[平跳过] {contract} {'多' if pos_dir==2 else '空'} {eo_volume}手: {_sk_reason}")
                    continue

                md = market_data_map.get(contract)
                _cache_hard_fallback = False
                _last_known_fallback = False
                _lk_ts_str = ""
                if not md:
                    # 次主力合约（SM701 等）tick 非常稀疏，首阶段 query_market_data 时没收到最新 tick，但
                    # 可能在前面批量订阅后已经入缓存、或上一轮/上一次同步时缓存过历史 tick。
                    # 优先再试一次 prefer_cached=True 的查询，再不行去 md_provider._quotes 原始缓存里拿。
                    _md_provider = getattr(self, '_md_provider', None)
                    if _md_provider is not None:
                        try:
                            md = _md_provider.get_quote(contract, timeout=3.0, auto_subscribe=True, prefer_cached=True)
                        except Exception:
                            md = None
                    if not md and _md_provider is not None:
                        try:
                            _k = str(contract).strip().upper()
                            with _md_provider._quotes_lock:
                                _d = _md_provider._quotes.get(_k)
                            if _d:
                                md = dict(_d)
                                _cache_hard_fallback = True
                        except Exception:
                            md = None
                    # ---------- 第 4 层兜底：永久已知价缓存 ----------
                    # 上三层（market_data_map / prefer_cached / 原始缓存）都空，
                    # 但「历史上曾经拿到过一次行情」的话，_last_known_prices 里会存着一份。
                    # 对次主力平仓场景，哪怕是 30 分钟前的价，也比永久平不掉强。
                    if not md:
                        try:
                            _k2 = str(contract).strip().upper()
                            _lkt = getattr(self, '_last_known_prices', None) or {}
                            _lk = _lkt.get(_k2)
                            if _lk and isinstance(_lk, dict):
                                def _ok(x):
                                    try:
                                        fv = float(x); return math.isfinite(fv) and 0 < fv < 1e9
                                    except Exception:
                                        return False
                                lp_ok = _ok(_lk.get("LastPrice"))
                                b1_ok = _ok(_lk.get("BidPrice1"))
                                a1_ok = _ok(_lk.get("AskPrice1"))
                                if lp_ok or b1_ok or a1_ok:
                                    base = float(_lk.get("LastPrice")) if lp_ok else (float(_lk.get("BidPrice1")) if b1_ok else float(_lk.get("AskPrice1")))
                                    md = {
                                        "InstrumentID": contract,
                                        "LastPrice": base,
                                        "BidPrice1": float(_lk.get("BidPrice1")) if b1_ok else base,
                                        "AskPrice1": float(_lk.get("AskPrice1")) if a1_ok else base,
                                    }
                                    _last_known_fallback = True
                                    try:
                                        import datetime as _dt_lk
                                        _t = float(_lk.get("_ts", 0) or 0)
                                        if _t > 0:
                                            _lk_ts_str = ", 缓存时间=" + _dt_lk.datetime.fromtimestamp(_t).strftime("%H:%M:%S")
                                    except Exception:
                                        pass
                        except Exception:
                            md = None
                            _last_known_fallback = False
                if not md:
                    if eo.get("is_exclude_exit"):
                        self.print(f"[exclude-退出] {contract} 无行情，跳过退出平仓（下次同步重试）")
                    # 当前轮拿不到 md，先启动后台异步回填，再走 TD/涨跌停兜底
                    _async_sub_close = False
                    try:
                        if hasattr(self, 'submit_async_market_fetch'):
                            _async_sub_close = bool(self.submit_async_market_fetch(contract))
                    except Exception:
                        _async_sub_close = False
                    _async_tg = "；已启动后台异步行情回填订阅，下一轮同步时命中缓存" if _async_sub_close else ""

                    # ========== 新增：第 5/6/7 层兜底，避免「4 层全空就永远平不掉」 ==========
                    # 第 5 层：立刻走 TD 接口 ReqQryDepthMarketData 强制查询（独立柜台路由，Md 断时 TD 经常还活着）
                    _md_via_td = None
                    try:
                        if hasattr(self, "query_market_data"):
                            _md_via_td = self.query_market_data(
                                contract, timeout=7, max_retries=1,
                                prefer_cached=False, force_td_fallback=True,
                            )
                    except Exception:
                        _md_via_td = None
                    if isinstance(_md_via_td, dict) and _md_via_td:
                        md = _md_via_td
                        self.print(
                            f"[信息][平仓兜底第5层] {contract} 通过 TD ReqQryDepthMarketData "
                            f"拿到行情 Last={md.get('LastPrice')} Bid={md.get('BidPrice1')} Ask={md.get('AskPrice1')}"
                        )

                    # 第 6 层：把永久已知价 + 持仓 SettlementPrice 合起来构造一个伪 md
                    if not md:
                        try:
                            _k3 = str(contract).strip().upper()
                            _lkt2 = getattr(self, '_last_known_prices', None) or {}
                            _lk3 = _lkt2.get(_k3) or {}
                            _det2 = self._get_position_detail(contract, pos_dir) or {}
                            import math as _syncm2
                            def _sp(x):
                                try:
                                    v = float(x)
                                    return v if (_syncm2.isfinite(v) and 0 < v < 1e9) else 0.0
                                except Exception:
                                    return 0.0
                            _settle = _sp(_det2.get("SettlementPrice")) or _sp(_det2.get("PreSettlementPrice")) or _sp(_det2.get("OpenPrice"))
                            _lkt_last = _sp(_lk3.get("LastPrice"))
                            _lkt_bid = _sp(_lk3.get("BidPrice1"))
                            _lkt_ask = _sp(_lk3.get("AskPrice1"))
                            base = _lkt_last or _settle
                            if base > 0:
                                md = {
                                    "InstrumentID": contract,
                                    "LastPrice": base,
                                    "BidPrice1": _lkt_bid if _lkt_bid > 0 else base,
                                    "AskPrice1": _lkt_ask if _lkt_ask > 0 else base,
                                    "UpperLimitPrice": 0.0,
                                    "LowerLimitPrice": 0.0,
                                }
                                self.print(
                                    f"[信息][平仓兜底第6层] {contract} 用永久已知价/结算价构造伪 md: "
                                    f"Last={md['LastPrice']:.4f} Bid={md['BidPrice1']:.4f} Ask={md['AskPrice1']:.4f} "
                                    f"(来源: {'永久已知价' if _lkt_last > 0 else '持仓结算价'})"
                                )
                        except Exception:
                            md = None

                    # 第 7 层（终极兜底）：仍然没拿到有效 md → 走涨跌停超价兜底
                    _use_limit_price_fallback = False
                    _limit_price = None
                    _limit_note = None
                    if not md:
                        try:
                            _info7 = self._get_contract_info(contract)
                            if hasattr(self, "_get_limit_price_fallback"):
                                _lp, _note = self._get_limit_price_fallback(
                                    contract, pos_dir, info=_info7, md=None
                                )
                                if _lp is not None and _lp > 0:
                                    _use_limit_price_fallback = True
                                    _limit_price = float(_lp)
                                    _limit_note = _note or ""
                                    self.print(
                                        f"[紧急][平仓兜底第7层-涨跌停超价] {contract} 采用涨跌停超价限价: "
                                        f"{_limit_note}"
                                    )
                                    # 构造一个只含限价的伪 md，_calc_limit_price 里 Last/Bid/Ask 只用于
                                    # aggressive/passive 决策，但我们会强制用 _limit_price 覆盖
                                    _tick = float(_info7.get("PriceTick")) if isinstance(_info7, dict) else 1.0
                                    _tick = _tick if _tick > 0 else 1.0
                                    md = {
                                        "InstrumentID": contract,
                                        "LastPrice": _limit_price,
                                        "BidPrice1": _limit_price,
                                        "AskPrice1": _limit_price,
                                    }
                        except Exception as e7:
                            self.print(f"[警告] 涨跌停超价兜底异常: {e7}")

                    if not md:
                        _sk_reason = (
                            "第一阶段行情查询未返回，已尝试：1) prefer_cached=True 再查一次 2) md_provider._quotes 历史缓存回退 "
                            "3) _last_known_prices 永久已知价缓存；新增兜底：4) TD ReqQryDepthMarketData 强制查询 "
                            "5) 结算价构造伪md 6) 涨跌停超价限价；仍全部失败 => 建议立即人工介入，确认合约有效性/柜台路由/权限"
                            + _async_tg
                        )
                        _tag_dir = "多" if pos_dir == 2 else "空"
                        self.print("[平跳过] %s %s %s手: %s" % (contract, _tag_dir, eo_volume, _sk_reason))
                        try:
                            if hasattr(self, '_notify_async'):
                                self._notify_async(
                                    f"🚨 超仓平仓被跳过需人工介入\n"
                                    f"合约：{contract}\n方向：{_tag_dir}\n手数：{eo_volume}\n"
                                    f"原因：7层行情定价兜底全部失败\n"
                                    f"BrokerID={getattr(self,'_broker_id','')} "
                                    f"InvestorID={getattr(self,'_user_id','')} "
                                    f"Env={getattr(self,'env_name','')}"
                                )
                        except Exception:
                            pass
                        skip_close[0] += 1
                        time.sleep(0.2)
                        continue
                    elif _use_limit_price_fallback:
                        # 涨跌停超价兜底成功：下面 _calc_limit_price 正常跑但会被我们覆盖
                        self.print(
                            f"[信息][平仓兜底第7层生效] {contract} 将使用涨跌停超价限价 "
                            f"{_limit_price:.4f} 提交平仓"
                        )
                        # 强制保存下来，后面 _calc_limit_price 返回后直接覆盖限价
                        eo["_limit_price_override"] = _limit_price
                        eo["_limit_price_override_note"] = _limit_note or ""
                elif _cache_hard_fallback:
                    self.print("[信息] %s 使用 md_provider._quotes 历史缓存行情定价（次主力无最新 tick，历史价仍可用）。" % contract)
                elif _last_known_fallback:
                    self.print("[信息] %s 使用 _last_known_prices 永久已知价定价（md_provider未返回新tick%s）。" % (contract, _lk_ts_str))

                detail = self._get_position_detail(contract, pos_dir)
                _det_pos = detail.get("Position", 0) if detail else 0
                if _det_pos <= 0:
                    if eo.get("is_exclude_exit"):
                        self.print(f"[exclude-退出] {contract} 实际持仓已为 0，退出完成 ✅")
                    _sk_reason = "查询实际持仓=0（detail.Position=%s，账户实际已无仓，可能上一回合刚平掉或CTP刷新延迟）" % _det_pos
                    _tag_dir = "多" if pos_dir == 2 else "空"
                    self.print("[平跳过] %s %s %s手: %s" % (contract, _tag_dir, eo_volume, _sk_reason))
                    skip_close[0] += 1
                    time.sleep(0.2)
                    continue

                info = self._get_contract_info(contract)
                if not info:
                    tag = "[exclude-退出]" if eo.get("is_exclude_exit") else "[平]"
                    _sk_reason = "获取合约信息失败（不在_contract_info_map映射内，主力main_contracts是否未更新？）"
                    self.print(f"{tag} {contract} 获取合约信息失败")
                    self.print(f"[平跳过] {contract} {'多' if pos_dir==2 else '空'} {eo_volume}手: {_sk_reason}")
                    skip_close[0] += 1
                    time.sleep(0.2)
                    continue
                exchange_id = detail.get("ExchangeID", "") or info["ExchangeID"]
                actual_pos = detail.get("Position", 0)
                price_tick = info.get("PriceTick", 1.0)

                # ========== 关键修复：平仓前先撤销所有相反方向的委托 ==========
                # 如果有多头超额（需要平多），先撤销所有空头委托
                # 如果有空头超额（需要平空），先撤销所有多头委托
                opposite_dir = "sell" if pos_dir == 2 else "buy"

                # ========== 🛡️ passive 平仓挂单未到期：本轮不撤不重挂，等待成交或超时重挂 ==========
                # 与监控线程 _check_and_replace_pending_orders 的被动分支保持一致：
                # passive 模式下未到 passive_wait_seconds 的委托（含平仓）一律保留。
                # 否则 15 秒巡检每轮触发同步都会撤掉排队中的平仓限价单再重挂，永远排在队尾、无法成交。
                _wk_pk = int(getattr(self, '_passive_wait_seconds', 300) or 300)
                if _wk_pk < 10:
                    _wk_pk = 300
                _now_pk = time.time()
                _kept_passive_close = []
                with self._order_lock:
                    for _r, _oi in self._orders.items():
                        try:
                            if not self._is_order_pending(_oi):
                                continue
                            if not bool(_oi.get("is_passive_mode", False)):
                                continue
                            if str(_oi.get("instr", "")).upper() != contract.upper():
                                continue
                            if str(_oi.get("direction", "")) != opposite_dir:
                                continue
                            _st = float(_oi.get("submit_time", 0) or 0)
                            _el = (_now_pk - _st) if _st > 0 else 0.0
                            if _el < _wk_pk:
                                _kept_passive_close.append(f"{_r}({int(_el)}s<{_wk_pk}s)")
                        except Exception:
                            continue
                if _kept_passive_close:
                    _sk_reason = (f"存在 passive 平仓挂单未到期，等待成交或超时重挂（"
                                  f"{', '.join(_kept_passive_close)}）")
                    self.print(f"[平-passive-等待] {contract} {'多' if pos_dir==2 else '空'} {eo_volume}手: {_sk_reason}")
                    skip_close[0] += 1
                    time.sleep(0.2)
                    continue
                # ========== passive 平仓等待结束 ==========

                # 检查该合约是否之前被 1009 拒绝过（冷却机制）
                current_time = time.time()
                last_rejected = getattr(self, '_last_1009_reject', {}).get(contract.upper(), 0)
                if current_time - last_rejected < 30:  # 30秒内不重复尝试同一合约
                    tag = "[exclude-退出]" if eo.get("is_exclude_exit") else "[平]"
                    _sk_reason = f"30秒内1009拒单冷却（last_reject={time.strftime('%H:%M:%S', time.localtime(last_rejected))}已过{int(current_time-last_rejected)}s<30s)"
                    self.print(f"{tag} {contract} 30秒内被1009拒绝过，跳过，等待下次同步")
                    self.print(f"[平跳过] {contract} {'多' if pos_dir==2 else '空'} {eo_volume}手: {_sk_reason}")
                    skip_close[0] += 1
                    time.sleep(0.2)
                    continue

                # ========== 跳过有在途开仓委托的合约 ==========
                # 如果该合约+方向有在途开仓委托，说明持仓正在变化中
                # 不应该在这个时间点平仓，避免"开仓未成交但持仓已平"的错误
                pending_open_vol = pending_map.get((contract.upper(), pos_dir, True), 0)
                pending_open_vol = pending_open_vol[0] if isinstance(pending_open_vol, tuple) else pending_open_vol
                if pending_open_vol > 0:
                    tag = "[exclude-退出]" if eo.get("is_exclude_exit") else "[平]"
                    _sk_reason = f"pending_map里有同方向在途开仓{pending_open_vol}手，等成交确认后下一轮再平"
                    self.print(f"{tag} {contract} 有在途开仓委托 {pending_open_vol} 手，跳过平仓（等待成交确认）")
                    self.print(f"[平跳过] {contract} {'多' if pos_dir==2 else '空'} {eo_volume}手: {_sk_reason}")
                    skip_close[0] += 1
                    time.sleep(0.2)
                    continue
                # ========== 跳过有在途开仓委托的合约 ==========

                # 调试：检查所有未成交委托
                with self._order_lock:
                    all_pending = [
                        (ref, info.get("instr"), info.get("direction"), info.get("offset_flag"))
                        for ref, info in self._orders.items()
                        if self._is_order_pending(info)
                    ]
                    self.print(f"[平调试] {contract} 需要平{'多' if pos_dir == 2 else '空'}，查找相反方向={opposite_dir}，当前未成交委托: {len(all_pending)} 个")
                    for ref, instr, direction, offset in all_pending:
                        if instr and instr.upper() == contract.upper():
                            self.print(f"  -> {ref}: instr={instr}, dir={direction}, offset={offset}")

                # 撤销所有相反方向的委托（不管是开仓还是平仓）
                opposite_orders_to_cancel = []
                with self._order_lock:
                    for ref, info in self._orders.items():
                        if not self._is_order_pending(info):
                            continue
                        if info.get("instr", "").upper() != contract.upper():
                            continue
                        if info.get("direction") == opposite_dir:
                            opposite_orders_to_cancel.append(ref)

                if opposite_orders_to_cancel:
                    self.print(f"[平] {contract} 有 {len(opposite_orders_to_cancel)} 笔相反方向委托，先全部撤销")
                    for pending_ref in opposite_orders_to_cancel:
                        self.cancel_order(pending_ref)
                        time.sleep(0.2)  # 原来 0.5s，压缩到 0.2s
                    # 重要：撤销后重新查询持仓，确保平仓量基于最新数据
                    self.print(f"[平] {contract} 撤销完成，重新查询持仓...")
                    time.sleep(0.5)  # 原来 1s，压缩到 0.5s
                    # 重新查询持仓（这是关键！）
                    new_positions = self.query_positions(timeout=5)
                    if new_positions:
                        self._actual_positions = new_positions
                    detail = self._get_position_detail(contract, pos_dir)
                    actual_pos = detail.get("Position", 0)
                    self.print(f"[平] {contract} 重新查询后持仓: {actual_pos} 手")
                else:
                    self.print(f"[平] {contract} 无相反方向在途委托")
                # ========== 撤销完成 ==========

                pending_close_vol = self._get_pending_close_volume(contract, pos_dir)
                # 修复：不要双重扣减！excess_orders 的 volume 已经扣除了 pending_close
                # 所以这里直接用 excess_orders 的 volume，不要再减去 pending_close_vol
                available = actual_pos  # 直接用实际持仓，不扣 pending_close_vol
                self.print(f"[平调试] {contract} excess_orders.volume={eo['volume']}, actual_pos={actual_pos}, pending_close_vol={pending_close_vol}, available={available}")
                if available <= 0:
                    _sk_reason = f"撤销相反方向委托后重查持仓，available={available}≤0（可能刚被相反方向委托成交消耗掉实际可用持仓）"
                    self.print(f"[平跳过] {contract} {'多' if pos_dir==2 else '空'} {eo_volume}手: {_sk_reason}")
                    skip_close[0] += 1
                    time.sleep(0.2)
                    continue

                # ========== 🛡️ 平软闸 D2a：按可用持仓截短（不允许计划平出比实际还多的量） ==========
                if eo["volume"] > available:
                    clipped_cases.append(f"[平软闸D2a] {contract} 计划{eo['volume']}→截短到{available}（实际持仓上限）")
                    self.print(
                        f"[平软闸🛡️] {contract} {'多' if pos_dir == 2 else '空'} 计划平仓{eo['volume']}手 "
                        f"→ 截短到可用持仓{available}手（effective_vol被高估）"
                    )
                diff = min(eo["volume"], available)
                self.print(f"[平调试] {contract} diff初始值={diff}")
                if diff <= 0:
                    _sk_reason = f"D2a截短后diff={diff}≤0（excess.eo_vol截到available后无剩余，无需平仓）"
                    self.print(f"[平跳过] {contract} {'多' if pos_dir==2 else '空'} {eo_volume}手: {_sk_reason}")
                    skip_close[0] += 1
                    time.sleep(0.2)
                    continue

                if pos_dir == 2:  # 多头 → 卖出平仓
                    close_direction = "sell"
                    is_exclude_exit = bool(eo.get("is_exclude_exit", False))
                    is_liquidate_mode = bool(eo.get("is_liquidate_mode", False))
                    use_passive = (not is_exclude_exit) and (is_liquidate_mode or bool(getattr(self, '_passive_mode', False)))
                    mode = "passive" if use_passive else "aggressive"
                    # passive 弱队改吃单（仅 passive_mode，不含 ratio==0 清仓模式）
                    if use_passive and not is_liquidate_mode:
                        try:
                            if self._should_fallback_passive_to_take(md, close_direction, contract, tag="平"):
                                mode = "aggressive"
                        except Exception as _pf_e:
                            self.print(f"[警告] {contract} passive 降级判定异常: {_pf_e}")
                    limit_price, pricing_note = _calc_limit_price(
                        direction=close_direction,
                        md=md,
                        mode=mode,
                        contract=contract,
                        price_tick=price_tick,
                        logger=self,
                    )
                else:  # 空头 → 买入平仓
                    close_direction = "buy"
                    is_exclude_exit = bool(eo.get("is_exclude_exit", False))
                    is_liquidate_mode = bool(eo.get("is_liquidate_mode", False))
                    use_passive = (not is_exclude_exit) and (is_liquidate_mode or bool(getattr(self, '_passive_mode', False)))
                    mode = "passive" if use_passive else "aggressive"
                    # passive 弱队改吃单（仅 passive_mode，不含 ratio==0 清仓模式）
                    if use_passive and not is_liquidate_mode:
                        try:
                            if self._should_fallback_passive_to_take(md, close_direction, contract, tag="平"):
                                mode = "aggressive"
                        except Exception as _pf_e:
                            self.print(f"[警告] {contract} passive 降级判定异常: {_pf_e}")
                    limit_price, pricing_note = _calc_limit_price(
                        direction=close_direction,
                        md=md,
                        mode=mode,
                        contract=contract,
                        price_tick=price_tick,
                        logger=self,
                    )

                # ====== 涨跌停超价兜底：如果本合约标记了 _limit_price_override，强制覆盖定价 ======
                _lpo = eo.get("_limit_price_override")
                if _lpo is not None:
                    try:
                        import math as _lpom
                        _lpof = float(_lpo)
                        if _lpom.isfinite(_lpof) and _lpof > 0 and _lpof < _INVALID_PRICE_MAX_CAP:
                            _lpo_note = str(eo.get("_limit_price_override_note") or "")
                            self.print(
                                f"[平仓兜底-涨跌停超价覆盖] {contract} 原定价={limit_price:.4f}（{pricing_note}）→ "
                                f"强制限价={_lpof:.4f}（{_lpo_note}）"
                            )
                            limit_price = _lpof
                            pricing_note = pricing_note + " | + 涨跌停超价兜底覆盖=" + _lpo_note
                    except Exception as _e_override:
                        self.print(f"[警告] {contract} 应用 _limit_price_override 失败: {_e_override}")

                if not _is_valid_positive_price(limit_price):
                    tag = "[exclude-退出]" if eo.get("is_exclude_exit") else "[平]"
                    _sk_reason = f"定价返回无效价格 limit_price={limit_price} ({pricing_note})，可能float_max脏价格/无最新行情LastPrice=0或负数"
                    self.print(f"{tag} {contract} 无有效价格 ({pricing_note})")
                    self.print(f"[平跳过] {contract} {'多' if pos_dir==2 else '空'} {eo_volume}手: {_sk_reason}")
                    skip_close[0] += 1
                    time.sleep(0.2)
                    continue

                # 提交平仓委托前，再次查询持仓确认（避免持仓已变化导致 1009）
                latest_positions = self.query_positions(timeout=5)
                if latest_positions:
                    self._actual_positions = latest_positions
                latest_detail = self._get_position_detail(contract, pos_dir)
                latest_pos = latest_detail.get("Position", 0)
                if latest_pos <= 0:
                    _sk_reason = f"提交前二次查询持仓latest_pos={latest_pos}≤0（可能前几秒CTP实际已被其它线程平掉或刷新延迟）"
                    self.print(f"[平] {contract} 最新查询持仓为 0，无需平仓，跳过")
                    self.print(f"[平跳过] {contract} {'多' if pos_dir==2 else '空'} {eo_volume}手: {_sk_reason}")
                    skip_close[0] += 1
                    time.sleep(0.2)
                    continue
                # 如果最新持仓小于计划平仓量，以最新持仓为准
                if latest_pos < diff:
                    clipped_cases.append(f"[平软闸D2b] {contract} diff{diff}→截短到最新持仓{latest_pos}（提交前二次查询）")
                    self.print(f"[平软闸🛡️] {contract} 二次查询截短: 计划{diff}手 → 最新持仓{latest_pos}手，按{latest_pos}手提交")
                    diff = latest_pos

                is_shfe = exchange_id in ("SHFE", "INE")
                today = latest_detail.get("TodayPosition", 0)

                # 记录本次平仓的数量（避免后续 diff 被修改）
                close_vol_submitted = 0

                # 平今
                if is_shfe and today > 0 and diff > 0:
                    close_today = min(today, diff)
                    ok = self._place_order(
                        exchange_id=exchange_id,
                        instrument_id=contract,
                        direction=close_direction,
                        volume=close_today,
                        limit_price=limit_price,
                        offset_flag=tdapi.THOST_FTDC_OF_CloseToday,
                        is_liquidate_mode=eo.get("is_liquidate_mode", False),
                    )
                    if not ok:
                        # 报单被拒绝（如1009持仓不足），跳过该合约继续下一个
                        _sk_reason = f"平今报单被_place_order拒绝（极可能CTP 1009-持仓不足，已记入30s冷却）"
                        self.print(f"[平] {contract} 平今报单被拒绝，跳过")
                        self.print(f"[平跳过] {contract} {'多' if pos_dir==2 else '空'} {eo_volume}手: {_sk_reason}")
                        skip_close[0] += 1
                        # 记录 1009 拒绝时间，用于冷却
                        if not hasattr(self, '_last_1009_reject'):
                            self._last_1009_reject = {}
                        self._last_1009_reject[contract.upper()] = time.time()
                        time.sleep(0.2)
                        continue
                    close_vol_submitted += close_today
                    diff -= close_today
                    time.sleep(0.2)  # 与 PositionManagerUI.py 一致

                # 平昨（只有 diff > 0 时才提交）
                if diff > 0:
                    offset = tdapi.THOST_FTDC_OF_CloseYesterday if is_shfe else tdapi.THOST_FTDC_OF_Close
                    ok = self._place_order(
                        exchange_id=exchange_id,
                        instrument_id=contract,
                        direction=close_direction,
                        volume=diff,
                        limit_price=limit_price,
                        offset_flag=offset,
                        is_liquidate_mode=eo.get("is_liquidate_mode", False),
                    )
                    if not ok:
                        # 报单被拒绝（如1009持仓不足），跳过该合约继续下一个
                        _sk_reason = f"平昨/平报单被_place_order拒绝（极可能CTP 1009-持仓不足/昨今划分错误，已记入30s冷却）"
                        self.print(f"[平] {contract} 平昨报单被拒绝，跳过")
                        self.print(f"[平跳过] {contract} {'多' if pos_dir==2 else '空'} {eo_volume}手: {_sk_reason}")
                        skip_close[0] += 1
                        # 记录 1009 拒绝时间，用于冷却
                        if not hasattr(self, '_last_1009_reject'):
                            self._last_1009_reject = {}
                        self._last_1009_reject[contract.upper()] = time.time()
                        time.sleep(0.2)
                        continue
                    close_vol_submitted += diff
                    time.sleep(0.2)  # 与 PositionManagerUI.py 一致

                # 只有实际提交了才记录
                if close_vol_submitted > 0:
                    if eo.get("is_exclude_exit"):
                        self.print(
                            f"[exclude-退出] {contract} 提交成功 @{limit_price} ({close_vol_submitted}手，"
                            f"排队挂单模式，退出后永不复开)"
                        )
                    else:
                        self.print(f"[平] {contract} 提交成功 @{limit_price} ({close_vol_submitted}手)")
                    submitted_close[0] += 1
                    close_orders.append({
                        "contract": contract,
                        "direction": "sell" if pos_dir == 2 else "buy",
                        "volume": close_vol_submitted,
                        "price": limit_price,
                    })
                else:
                    self.print(f"[平] {contract} 无需平仓（diff={diff}），跳过记录")

        # ============================================================
        # 🧩 组合单提交（平仓相位）：被拒/失败则还原为两条单腿，
        #    随后由 _submit_close_serial 兜底提交。
        # ============================================================
        _close_combos = [g for g in combo_groups if not g.get("is_open")]
        if _close_combos:
            self.print(f"[快速] 组合单阶段：提交 {len(_close_combos)} 个平仓组合单...")
            _close_combo_recs = self._submit_combo_serial(_close_combos, market_data_map, missing_orders, excess_orders)
            if _close_combo_recs:
                close_orders.extend(_close_combo_recs)
                submitted_close[0] += len(_close_combo_recs)
            self.print(f"[快速] 平仓组合单完成: 提交 {len(_close_combo_recs)}/{len(_close_combos)}")

        if excess_orders:
            self.print(f"[快速] 第三阶段：串行提交 {len(excess_orders)} 个平仓委托...")
            _submit_close_serial()
            self.print(f"[快速] 平仓完成: 提交 {submitted_close[0]} / 跳过 {skip_close[0]}")

        # 发送详细通知
        total_submit = submitted_open[0] + submitted_close[0]
        total_skip = skip_open[0] + skip_close[0]

        # 检查是否有平仓被拒绝（1009），如果有则发送警告并重置跳过计数
        # 这可以防止程序"锁住"在不断提交被拒绝的委托上
        if skip_close[0] > 0 and excess_orders:
            self.print(f"[警告] 平仓跳过 {skip_close[0]} 个（可能是 1009 拒绝），下次同步将重新计算")

        # 计算标准仓和CTP持仓手数
        total_target = sum(t for t in target.values())
        total_actual = sum(a for a in actual_agg.values())

        if total_submit > 0:
            lines = [
                f"⚡ 同步完成（标准仓 {total_target} 手 vs CTP {total_actual} 手，共提交 {total_submit} 个委托）"
            ]
            if open_orders:
                lines.append("📈 开仓委托:")
                for o in open_orders:
                    if o["volume"] <= 0:  # 跳过 volume=0 的无效记录
                        continue
                    d = "买" if o["direction"] == "buy" else "卖"
                    lines.append(f"  {o['contract']} {d} {o['volume']}手 @{o['price']}")
            if close_orders:
                lines.append("📉 平仓委托:")
                for o in close_orders:
                    if o["volume"] <= 0:  # 跳过 volume=0 的无效记录
                        continue
                    d = "卖" if o["direction"] == "sell" else "买"
                    lines.append(f"  {o['contract']} {d} {o['volume']}手 @{o['price']}")
            self._notify_async("\n".join(lines))
        else:
            # 没有成功提交的委托
            lines = [
                f"⚠️ 同步完成但无委托提交（标准仓 {total_target} 手 vs CTP {total_actual} 手）",
                f"缺额开仓: {len(missing_orders)} 个, 超额平仓: {len(excess_orders)} 个"
            ]
            # 如果有差异但没有委托，说明跳过了
            if missing_orders or excess_orders:
                lines.append(f"开仓跳过: {skip_open[0]}, 平仓跳过: {skip_close[0]}")
                lines.append("⚠️ 请检查日志查看跳过原因（可能：查不到行情/合约信息/持仓已为0）")
            self._notify_async("\n".join(lines))

        # ========== 🛡️ 软闸截短汇总（命中则单独发飞书） ==========
        if clipped_cases:
            hold_tag = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(hold_mtime)) if hold_mtime > 0 else "N/A"
            clip_lines = [
                f"🛡️ 本轮同步风控软闸共命中 {len(clipped_cases)} 次（已全部自动截短，未超量提交）：",
                f"  hold-std写入时刻={hold_tag}",
                f"  标准仓={total_target}手 实际CTP={total_actual}手 提交={total_submit} 跳过开={skip_open[0]} 跳过平={skip_close[0]}",
            ]
            for idx, case in enumerate(clipped_cases, 1):
                clip_lines.append(f"  [{idx}] {case}")
            self._notify_async("\n".join(clip_lines))
            self.print("\n".join(clip_lines))

        self.print(f"[快速] 完成: 开仓 {submitted_open[0]}/{len(missing_orders)} 平仓 {submitted_close[0]}/{len(excess_orders)}")
        self.print(f"[快速同步耗时] 总耗时={time.time() - _t_fast_start:.2f}s")
        print("=" * 50)
        return True

    # ------------------------------------------------------------------
    # 以下方法暂时保留，用于兼容旧代码
    # ------------------------------------------------------------------
    def _trade_single(self, instrument_id, exchange_id, direction, volume, price_tick, timeout=30, max_retries=1):
        """单合约交易（保留用于特殊场景）"""
        md = self.query_market_data(instrument_id, timeout=5)
        if not md:
            return False
        if direction == "buy":
            limit_price = md.get("AskPrice1", 0) or md.get("LastPrice", 0)
        else:
            limit_price = md.get("BidPrice1", 0) or md.get("LastPrice", 0)
        if limit_price <= 0:
            return False
        order_ref = self.place_limit_order(exchange_id, instrument_id, direction, volume, limit_price)
        if not order_ref:
            return False
        with self._order_lock:
            info = self._orders[order_ref]
        filled = info["event"].wait(timeout=timeout)
        if filled:
            return True
        self.cancel_order(order_ref)
        time.sleep(1)
        with self._order_lock:
            final_status = self._orders[order_ref]["status"]
        if final_status == self._OST_ALL_TRADED:
            return True
        if max_retries > 0:
            return self._trade_single(instrument_id, exchange_id, direction, volume, price_tick, timeout, max_retries - 1)
        return False

    def _send_position_mismatch_alert(self, actual, target):
        """持仓不一致告警"""
        lines = ["⚠️ 持仓不一致告警"]
        for k in set(target.keys()) - set(actual.keys()):
            lines.append(f"标准有但账户无: {k[0]} 方向={'多' if k[1]==2 else '空'}")
        for k in set(actual.keys()) - set(target.keys()):
            lines.append(f"账户有但标准无: {k[0]} 方向={'多' if k[1]==2 else '空'}")
        self._notify_async("\n".join(lines))

    def _send_sync_notification(self, *args, **kwargs):
        """发送同步通知（新版使用内联通知）"""
        pass

    def _build_positions(self, target, timeout=30):
        """首次建仓"""
        positions = self.query_positions(timeout=10)
        if positions is None:
            return False
        if positions:
            self._hold_std = self._positions_to_hold_std(positions)
            if self._hold_std:
                self._save_hold_std()
            return False

        success_count = 0
        for (contract, direction), vol in target.items():
            info = self._get_contract_info(contract)
            exchange_id = info["ExchangeID"]
            md = self.query_market_data(contract, timeout=3)
            if not md:
                continue
            if direction == 2:
                limit_price = md.get("AskPrice1", 0) or md.get("LastPrice", 0)
            else:
                limit_price = md.get("BidPrice1", 0) or md.get("LastPrice", 0)
            if limit_price <= 0:
                continue
            direction_str = "buy" if direction == 2 else "sell"
            ok = self._place_order(
                exchange_id=exchange_id,
                instrument_id=contract,
                direction=direction_str,
                volume=vol,
                limit_price=limit_price,
                offset_flag=tdapi.THOST_FTDC_OF_Open,
            )
            if ok:
                success_count += 1
            time.sleep(0.1)

        time.sleep(1)
        positions = self.query_positions(timeout=10)
        self._hold_std = self._positions_to_hold_std(positions) if positions else []
        if self._hold_std:
            self._save_hold_std()
        return success_count >= len(target) * 0.8

    def execute_orders(self, signal_path, timeout=30):
        """从 signal.json 读取委托并执行（新版不再使用）"""
        self.print("[信息] execute_orders 在新版中不再使用")
        return True