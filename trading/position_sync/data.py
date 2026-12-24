# -*- coding: utf-8 -*-
"""
数据加载模块

包含：
- _load_contract_info, _get_contract_info
- _standardize_contract, _get_exact_instrument_id
- _load_hold_std, _positions_to_hold_std, _save_hold_std
- _parse_hold_std, _aggregate_actual_positions, _get_position_detail
- _get_actual_position_volume, compare_positions
- is_contract_in_trading_time, _is_time_in_sessions, _is_simulation_env
- _guess_exchange
"""

import json
import os
import re
import time
from datetime import datetime, time as dt_time
from typing import Dict, List, Optional, Tuple

from .constants import PRODUCT_TRADING_SESSIONS, DAY_3SEG

# 把项目根目录加入路径，以便导入 ctp 模块
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# 仓库根目录：本文件位于 <repo>/trading/position_sync/data.py，上溯 3 层即为 <repo>。
# 用于定位 <repo>/data/contracts/*.json（main_contracts / instruments / order_lot_rules 等）。
# 注意：PROJECT_ROOT 上溯 2 层只是 <repo>/trading，其下的 data/ 目录并不存在，故不能用它拼数据路径。
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


class PositionSyncManagerData:
    """持仓同步管理器 - 数据加载部分"""

    # ------------------------------------------------------------------
    # 排除品种工具：由 Base.__init__ 写入 self._exclude_products（全大写 set）
    # ------------------------------------------------------------------
    def _product_from_contract_upper(self, instrument_id_upper: str) -> str:
        """从合约代码（大写）提取品种前缀，匹配 exclude/deny 时用。

        合约代码通用形态：
          <品种字母前缀> + <年份数字><月份数字>    e.g. A2611 / AG2612 / FG501 / MA411
        其中 <品种字母前缀> 长度可能为 1/2/3 位（A=1, AG/AL/AU=2, MAM=3 等），
        年月全是数字。因此只需 rstrip("0123456789") 就能精准剥出 product prefix，
        避免 1 位品种（如 A、B、C、I、P）用 startswith 误伤 2 位品种（AG、AL、AU、
        CS、IC、PP 等）。
        """
        s = (instrument_id_upper or "").strip().upper()
        if not s:
            return ""
        return s.rstrip("0123456789")

    def _is_contract_directly_excluded(self, instrument_id_upper: str) -> bool:
        """合约是否精确命中 excludeContracts（具体合约代码，全大写）。

        与品种级 exclude 的区别：仅匹配「精确合约」，同品种其它月份不受影响。
        语义：完全双端跳过（不跟开、也不自动平仓，老仓交由用户手工管理）。
        """
        s = (instrument_id_upper or "").strip().upper()
        if not s:
            return False
        excludes_contracts = getattr(self, '_exclude_contracts', None)
        if not excludes_contracts:
            return False
        return s in {str(c).strip().upper() for c in excludes_contracts}

    def _is_contract_excluded(self, instrument_id_upper: str) -> bool:
        """合约命中任一排除项即返回 True（先精确合约，再品种前缀）。

        两级匹配：
          1) excludeContracts（精确合约代码，全大写）：SC2501 精确命中 {"SC2501"} 才排除，
             同品种远月 SC2503 不受影响 —— 用于近期合约限仓等按合约屏蔽场景；
          2) exclude（品种前缀）：SC2501 / SC2503 都会命中 {"SC"}。

        注意：本方法返回 True 只表示「目标侧不跟开」；实际持仓侧是否跳过由调用方决定 ——
          · exclude 品种：实际持仓仍参与对齐（老仓会被判为超额 → 平仓退出）；
          · excludeContracts：实际持仓也跳过（不自动平仓，交用户手工管理），见 _aggregate_actual_positions。

        例：排除品种 {"A","SC","FG"} + 排除合约 {"AO2702"}：
          A2509 → product="A" 命中；
          SC2501 / SC2503 → product="SC" 命中；
          FG501 / FG509 → product="FG" 命中；
          AG2612 → product="AG" ≠ "A" → 不误杀（修复前 startswith("A") 会误杀）；
          AO2702 → 精确合约命中；AO2703 → 既不精确命中、product="AO" 也不在品种排除里 → 不排除。
        """
        s = (instrument_id_upper or "").strip().upper()
        if not s:
            return False
        # 1) 精确合约匹配（excludeContracts）
        if self._is_contract_directly_excluded(s):
            return True
        # 2) 品种前缀匹配（exclude）
        excludes = getattr(self, '_exclude_products', None)
        if not excludes:
            return False
        product = self._product_from_contract_upper(s)
        if not product:
            return False
        return product in {str(p).strip().upper() for p in excludes}

    # ------------------------------------------------------------------
    # 期权合约识别（默认不跟单，目标账户配置 allowOption=1 才跟）
    # ------------------------------------------------------------------
    # 识别规则按合约代码形态（大小写不敏感）：
    #   · DCE/GFEX/CFFEX 带短横：m2601-C-3000 / jd2702-C-3500 / lh2705-P-10400 / IO2603-C-4000
    #   · CZCE/SHFE/INE 无短横：SR401C6000 / TA601C5000 / cu2601C68000 / rb2601P3800
    # 说明：instruments.json / main_contracts.json 只收录期货（ProductClass=="1"），
    #       期权在里面查不到 ProductClass，因此这里只能用合约代码形态兜底识别。
    _OPTION_CONTRACT_RE = re.compile(r"^[A-Z]{1,6}\d{3,4}(?:-[CP]-\d+|[CP]\d+)$")

    def _is_option_contract(self, instrument_id: str) -> bool:
        """判断是否期权合约（按合约代码形态，大小写不敏感）。"""
        s = str(instrument_id or "").strip().upper()
        if not s:
            return False
        return bool(self._OPTION_CONTRACT_RE.match(s))

    def _option_allowed(self) -> bool:
        """目标账户是否允许跟单期权（配置 allowOption=1 时为 True，默认 False=屏蔽期权）。"""
        return bool(getattr(self, '_allow_option', False))

    def _load_contract_info(self) -> bool:
        """从 main_contracts.json / instruments.json 加载合约信息（交易所、PriceTick、ProductID）"""
        self._contract_info: Dict[str, dict] = {}
        self._instrument_exact_case: Dict[str, str] = {}
        self._product_exchange_map: Dict[str, str] = {}

        # 1) 主力合约配置
        if not os.path.exists(self.main_contracts_path):
            self.print(f"[错误] 找不到 main_contracts.json: {self.main_contracts_path}")
            return False
        try:
            with open(self.main_contracts_path, "r", encoding="utf-8") as f:
                contracts = json.load(f)
            for c in contracts:
                exact = c.get("MainContractID", "").strip()
                cid = exact.upper()
                product_id = c.get("ProductID", "").strip().upper()
                exchange = c.get("ExchangeID", "").strip()
                if cid:
                    self._contract_info[cid] = {
                        "ExchangeID": exchange,
                        "PriceTick": float(c.get("PriceTick", 1)),
                        "ProductID": product_id,
                        "InstrumentName": c.get("InstrumentName", "").strip(),
                    }
                    if exact:
                        self._instrument_exact_case[cid] = exact
                if product_id and exchange:
                    self._product_exchange_map[product_id] = exchange
            self.print(f"[信息] 已加载 {len(contracts)} 个主力合约信息")
        except Exception as e:
            self.print(f"[错误] 加载 main_contracts.json 失败: {e}")
            return False

        # 2) 全部合约（补充大小写映射，特别是 GFEX lowercase 合约）
        inst_path = os.path.join(PROJECT_ROOT, "data", "contracts", "instruments.json")
        if os.path.exists(inst_path):
            try:
                with open(inst_path, "r", encoding="utf-8") as f:
                    instruments = json.load(f)
                added = 0
                for ins in instruments:
                    exact = ins.get("InstrumentID", "").strip()
                    cid = exact.upper()
                    product_id = ins.get("ProductID", "").strip().upper()
                    exchange = ins.get("ExchangeID", "").strip()
                    if cid:
                        self._instrument_exact_case[cid] = exact
                        if cid not in self._contract_info:
                            self._contract_info[cid] = {
                                "ExchangeID": exchange,
                                "PriceTick": float(ins.get("PriceTick", 1)),
                                "ProductID": product_id,
                                "InstrumentName": ins.get("InstrumentName", "").strip(),
                            }
                            added += 1
                    if product_id and exchange:
                        self._product_exchange_map[product_id] = exchange
                if added:
                    self.print(f"[信息] 从 instruments.json 补充加载 {added} 个合约信息")
            except Exception as e:
                self.print(f"[警告] 加载 instruments.json 失败: {e}")

        # 3) 开仓手数规则（限仓/最小开仓/整数倍）
        self._load_open_lot_rules()
        return True

    def _load_open_lot_rules(self) -> None:
        """加载 data/contracts/order_lot_rules.json：按品种配置开仓手数规则。

        结构：{"default": {"open_step":1,"min_open":1}, "PS": {"open_step":5,"min_open":5}}
        · open_step：开仓手数必须为其整数倍（如 PS=5）
        · min_open ：单笔最小开仓手数
        未列出的品种回落到 default（1 手）。文件缺失时也按 default 处理，不影响原有行为。
        """
        default_rule = {"open_step": 1, "min_open": 1}
        rules: Dict[str, dict] = {}
        path = os.path.join(REPO_ROOT, "data", "contracts", "order_lot_rules.json")
        if os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    raw = json.load(f)
                for k, v in (raw or {}).items():
                    key = str(k).strip().upper()
                    if not key or key.startswith("_"):
                        continue  # 跳过 _comment 等说明字段
                    if key == "DEFAULT":
                        default_rule = self._normalize_lot_rule(v)
                    else:
                        rules[key] = self._normalize_lot_rule(v)
                self.print(f"[信息] 已加载 {len(rules)} 条开仓手数规则(order_lot_rules.json)")
            except Exception as e:
                self.print(f"[警告] 加载 order_lot_rules.json 失败(按默认1手处理): {e}")
        else:
            self.print(f"[信息] 未找到 order_lot_rules.json，开仓手数规则按默认(1手)处理: {path}")
        self._open_lot_default = default_rule
        self._open_lot_rules = rules

    @staticmethod
    def _normalize_lot_rule(v) -> dict:
        """把单条规则规整成 {"open_step": int>=1, "min_open": int>=1}，非法值回落到 1。"""
        def _to_int(x, fallback):
            try:
                n = int(x)
            except (TypeError, ValueError):
                return fallback
            return n if n >= 1 else fallback
        if not isinstance(v, dict):
            return {"open_step": 1, "min_open": 1}
        step = _to_int(v.get("open_step", 1), 1)
        min_open = _to_int(v.get("min_open", step), step)
        return {"open_step": step, "min_open": min_open}

    def _get_open_lot_rule(self, product_id: str) -> Tuple[int, int]:
        """按品种 ProductID（大写）返回 (open_step, min_open)；未配置返回 default。"""
        rules = getattr(self, '_open_lot_rules', None)
        default = getattr(self, '_open_lot_default', None) or {"open_step": 1, "min_open": 1}
        pid = str(product_id or "").strip().upper()
        if rules and pid in rules:
            r = rules[pid]
            return r.get("open_step", 1), r.get("min_open", 1)
        return default.get("open_step", 1), default.get("min_open", 1)

    def _get_open_lot_rule_by_contract(self, instrument_id: str) -> Tuple[int, int]:
        """按合约代码解析品种后返回 (open_step, min_open)。规则未加载时按 (1,1)。"""
        try:
            info = self._get_contract_info(instrument_id)
            return self._get_open_lot_rule(info.get("ProductID", ""))
        except Exception:
            return 1, 1

    def _get_contract_info(self, instrument_id: str) -> dict:
        """获取合约信息，优先从 main_contracts.json，找不到时尝试推断"""
        inst = self._standardize_contract(instrument_id)
        info = self._contract_info.get(inst.upper())
        if info:
            return info
        # 推断 ProductID（去掉尾部数字）
        product_id = inst.rstrip("0123456789")
        return {
            "ExchangeID": self._guess_exchange(inst),
            "PriceTick": 1.0,
            "ProductID": product_id,
            "InstrumentName": inst,
        }

    def _standardize_contract(self, instrument_id: str) -> str:
        """标准化合约代码：
        - 优先从映射恢复原始大小写（GFEX小写、SHFE小写、DCE小写等）
        - CZCE 4位年月转3位年月（SA2405→SA405），保持与融航等柜台一致的3位格式
        """
        inst = instrument_id.strip().upper()

        # 1. 映射中有精确匹配，恢复原始大小写（这是 CTP 实际使用的格式）
        exact = self._instrument_exact_case.get(inst)
        if exact:
            return exact

        # 2. CZCE 合约：4位年月 → 3位年月
        m = re.match(r'^([A-Z]{1,3})(\d{2})(\d{2})$', inst)
        if m:
            product = m.group(1)
            year_digit = m.group(2)[-1]
            month = m.group(3)
            czce_fmt = f"{product}{year_digit}{month}"

            czce_products = {
                "CF", "RM", "MA", "SR", "TA", "OI", "FG", "SA", "AP",
                "SM", "SF", "PX", "PR", "PF", "PK", "PL", "SH", "UR",
                "CJ", "CY", "JR", "PM", "RS", "WH", "ZC",
            }
            if product in czce_products:
                # 优先从映射恢复大小写
                exact = self._instrument_exact_case.get(czce_fmt)
                if exact:
                    return exact
                # 如果 3 位格式存在于配置中，直接使用
                if czce_fmt in self._contract_info:
                    return czce_fmt
                # 4 位格式本身不在配置中， fallback 到 3 位格式
                if inst not in self._contract_info:
                    return czce_fmt

        # 3. 通过 ProductID 确定交易所：DCE/GFEX/SHFE/INE 统一小写
        product_id = inst.rstrip("0123456789")
        exchange = self._product_exchange_map.get(product_id)
        if exchange in ("DCE", "GFEX", "SHFE", "INE"):
            lower_inst = inst.lower()
            exact = self._instrument_exact_case.get(lower_inst.upper())
            if exact:
                return exact
            return lower_inst

        # 未知交易所（如其他需要小写的品种），保留原始大小写
        return instrument_id.strip()

    def _get_exact_instrument_id(self, instrument_id: str) -> str:
        """返回原始大小写的合约代码（GFEX 等需要小写）"""
        inst = instrument_id.strip().upper()
        return self._instrument_exact_case.get(inst, instrument_id.strip())

    def _load_hold_std(self) -> bool:
        if not os.path.exists(self.hold_std_path):
            self.print(f"[错误] 找不到 hold-std.json: {self.hold_std_path}")
            return False
        # 并发写入容错：导出线程刷新 hold-std 时是「截断 + 覆盖写」，读方可能恰好读到
        # 已截断但还没写完的空文件。这里做 3 次短重试（每次 100ms），避免把瞬时空文件
        # 误判为「加载失败」而触发后续危险回退。
        last_err: object = None
        for _attempt in range(3):
            try:
                with open(self.hold_std_path, "r", encoding="utf-8") as f:
                    content = f.read()
                if not content.strip():
                    last_err = "文件为空（可能正在被覆盖写入）"
                    time.sleep(0.1)
                    continue
                self._hold_std = json.loads(content)
                total_vol = 0
                for item in self._hold_std:
                    vol = item.get("持仓量") or item.get("手数") or item.get("数量") or "0"
                    try:
                        total_vol += int(float(str(vol).strip()))
                    except (ValueError, TypeError):
                        pass
                self.print(f"[信息] 已加载标准持仓 {len(self._hold_std)} 个合约，共 {total_vol} 手")
                return True
            except Exception as e:
                last_err = e
                time.sleep(0.1)
        self.print(f"[错误] 加载 hold-std.json 失败: {last_err}")
        return False

    def _positions_to_hold_std(self, positions: List[dict]) -> List[dict]:
        """将 CTP 原始持仓聚合转换为 hold-std.json 格式"""
        aggregated: Dict[Tuple[str, int], int] = {}
        for pos in positions:
            contract = self._standardize_contract(pos["InstrumentID"])
            direction = pos["PosiDirection"]
            volume = pos["Position"]
            if not contract or direction not in (2, 3):
                continue
            key = (contract, direction)
            aggregated[key] = aggregated.get(key, 0) + volume

        result: List[dict] = []
        for (contract, direction), volume in aggregated.items():
            result.append({
                "合约": contract,
                "买/卖": "买" if direction == 2 else "卖",
                "手数": volume,
            })
        return result

    def _save_hold_std(self) -> bool:
        """将 self._hold_std 保存到 hold-std.json（原子写入：临时文件 + os.replace）

        原子写入可保证读方（同步/巡检线程）永远看不到「已截断但还没写完」的空文件，
        从根因上消除「读空文件 → 误走回退 → 用跟单账户持仓覆盖标准仓」的二次放大风险。
        """
        tmp_path = f"{self.hold_std_path}.tmp.{os.getpid()}"
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(self._hold_std, f, ensure_ascii=False, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, self.hold_std_path)
            self.print(f"[信息] 已保存标准持仓到 {self.hold_std_path}")
            return True
        except Exception as e:
            self.print(f"[错误] 保存 hold-std.json 失败: {e}")
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except Exception:
                pass
            return False

    # ------------------------------------------------------------------
    # 交易时段判断
    # ------------------------------------------------------------------
    @staticmethod
    def _is_time_in_sessions(now_time: dt_time, sessions: List[Tuple[dt_time, dt_time]]) -> bool:
        """判断当前时间是否在任一交易时段内（支持跨午夜，如 21:00-01:00）"""
        for start, end in sessions:
            if start <= end:
                if start <= now_time <= end:
                    return True
            else:
                # 跨午夜
                if now_time >= start or now_time <= end:
                    return True
        return False

    def _is_simulation_env(self) -> bool:
        """判断是否为 TTS/模拟环境（7x24 运行，无需检查交易时段）"""
        return "openctp.cn" in (self._front or "")

    def is_contract_in_trading_time(self, instrument_id: str) -> bool:
        """检查指定合约当前是否处于可交易时段"""
        # TTS 模拟环境 7x24 运行，跳过时段检查
        if self._is_simulation_env():
            return True
        info = self._get_contract_info(instrument_id)
        product_id = info.get("ProductID", "")
        sessions = PRODUCT_TRADING_SESSIONS.get(product_id)
        if not sessions:
            # DCE 标准化后 ProductID 是大写，但配置里是小写，做兼容
            sessions = PRODUCT_TRADING_SESSIONS.get(product_id.lower())
        if not sessions:
            # 未配置的品种，默认走三段日盘
            sessions = DAY_3SEG
        now_time = datetime.now().time()
        return self._is_time_in_sessions(now_time, sessions)

    # ------------------------------------------------------------------
    # 持仓对比
    # ------------------------------------------------------------------
    @staticmethod
    def _extract_direction(row: dict) -> str:
        """从字典中提取方向字段，兼容多种列名"""
        for key in ("买/卖", "多空", "方向", "持仓方向", "Direction", "direction", "买卖"):
            val = (row.get(key) or "").strip()
            if val:
                return val
        return ""

    @staticmethod
    def _extract_contract(row: dict) -> str:
        # 优先取代码类字段，避免"合约名"在某些柜台是中文描述导致对不齐
        for key in ("合约ID", "合约代码", "InstrumentID", "instrument_id", "合约", "合约名", "合约名称"):
            val = (row.get(key) or "").strip()
            if val:
                return val.upper()
        return ""

    @staticmethod
    def _extract_volume(row: dict) -> int:
        for key in ("持仓量", "手数", "数量", "总持仓", "Volume", "volume"):
            val = row.get(key)
            if val is not None:
                try:
                    return int(float(str(val).strip()))
                except (ValueError, TypeError):
                    continue
        return 0

    def _load_main_by_product(self) -> bool:
        """加载 main_contracts_by_product.json，构建三个便捷缓存：
        self._main_by_product          : {ProductID: {main,main2,main3,volume_multiple,price_tick,...}}
        self._allowed_contracts_set    : {具体合约代码 UPPER}（仅在 allow_level 中的那些级别的具体合约）
        self._product_volume_multiple  : {ProductID: volume_multiple}（算 notional 用）

        懒加载：首次 _parse_hold_std 调一次；之后 allow_level 变更时把 self._main_by_product_loaded=False
        下一次 _parse_hold_std 再重算。
        """
        path = getattr(self, '_main_by_product_path', None)
        if not path:
            path = os.path.join(PROJECT_ROOT, "data", "contracts", "main_contracts_by_product.json")
            self._main_by_product_path = path
        if not os.path.exists(path):
            self.print(f"[错误] 找不到 main_contracts_by_product.json: {path}，将回退为「全部合约允许」")
            self._main_by_product = {}
            self._allowed_contracts_set = set()
            self._product_volume_multiple = {}
            self._main_by_product_loaded = True  # 避免每次 _parse_hold_std 都重试
            return False
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception as e:
            self.print(f"[错误] 读取 main_contracts_by_product.json 失败: {e}，将回退为「全部合约允许」")
            self._main_by_product = {}
            self._allowed_contracts_set = set()
            self._product_volume_multiple = {}
            self._main_by_product_loaded = True
            return False
        if not isinstance(data, dict):
            self.print(f"[错误] main_contracts_by_product.json 根节点类型错误 {type(data)}，应为 dict")
            self._main_by_product_loaded = True
            return False
        allow_level = getattr(self, '_allow_contract_level', None) or {"main", "main2"}
        allowed_set = set()
        vm_map = {}
        for product_id, info in data.items():
            if not isinstance(info, dict):
                continue
            # 1. 存储完整 info
            self._main_by_product[product_id.upper()] = info
            # 2. 缓存合约乘数
            try:
                vm = float(info.get("volume_multiple", 1))
                if vm > 0:
                    vm_map[product_id.upper()] = vm
            except (TypeError, ValueError):
                pass
            # 3. 构建具体合约允许集合（按 allow_level 取具体 key）
            for level_key in allow_level:
                contract_id = info.get(level_key)
                if contract_id:
                    cid = str(contract_id).strip().upper()
                    if cid:
                        allowed_set.add(cid)
        self._allowed_contracts_set = allowed_set
        self._product_volume_multiple = vm_map
        self._main_by_product_loaded = True
        self.print(
            f"[信息] main_by_product 加载完成: 共 {len(data)} 品种, "
            f"允许级别={sorted(allow_level)}, 允许具体合约={len(allowed_set)} 个, "
            f"乘数缓存={len(vm_map)} 品种"
        )
        return True

    def _contract_is_mainline(self, instrument_id_upper: str) -> Optional[bool]:
        """判断具体合约代码是否为 allow_level 指定的主/次主/次次主力。

        返回 True/False/None：
          True  = 明确是主流通合约
          False = 明确是非主流通（远月/冷门月）
          None  = 文件没加载成功（或未知品种），应视为"放行"避免误杀。
        """
        if not getattr(self, '_main_by_product_loaded', False):
            self._load_main_by_product()
        allowed = getattr(self, '_allowed_contracts_set', None)
        if allowed is None:
            return None
        if len(allowed) == 0:
            # allow_level 对应合约集合为空（= 文件加载失败），不拦避免误杀
            return None
        inst = (instrument_id_upper or '').upper()
        if not inst:
            return None
        return inst in allowed

    def _estimate_volume_multiple(self, instrument_id_upper: str) -> float:
        """估算合约乘数（用于算 notional = qty × price × vm），失败回退 1.0。"""
        if not getattr(self, '_main_by_product_loaded', False):
            self._load_main_by_product()
        product_id = (instrument_id_upper or '').strip().upper().rstrip("0123456789")
        if product_id:
            vm = (getattr(self, '_product_volume_multiple', None) or {}).get(product_id)
            if vm and vm > 0:
                return float(vm)
        # 回退：查 _contract_info（旧 main_contracts.json 加载的）有没有 VolumeMultiple 字段
        info = self._contract_info.get((instrument_id_upper or '').upper()) or {}
        vm_raw = info.get("VolumeMultiple") if isinstance(info, dict) else None
        try:
            vm2 = float(vm_raw)
            if vm2 > 0:
                return vm2
        except (TypeError, ValueError):
            pass
        return 1.0

    def _estimate_notional(self, instrument_id_upper: str, qty_hand: int) -> float:
        """估算单合约目标持仓的名义成交额（元）：qty_hand × LastPrice_or_PreClose × VolumeMultiple。

        数据源优先级：
          1) 若 manager 能取到最新行情 -> 用 LatestPrice × vm；
          2) 否则按 main_by_product.json 查不到时回退：vm * 1000 * qty（保守估值，偏低不会误杀真实大单）
        """
        vm = self._estimate_volume_multiple(instrument_id_upper)
        price = 0.0
        # 尝试1：get_market_data 最新价
        try:
            md_getter = getattr(self, 'get_market_data', None)
            if callable(md_getter):
                md = md_getter(instrument_id_upper) or {}
                if isinstance(md, dict):
                    for k in ('LastPrice', 'LatestPrice', 'ClosePrice', 'PreClosePrice', 'SettlementPrice'):
                        try:
                            p = float(md.get(k, 0))
                            if p > 0:
                                price = p
                                break
                        except (TypeError, ValueError):
                            continue
        except Exception:
            pass
        # 尝试2：_main_by_product 有没有昨收/最新（没有的字段就 0）
        if price <= 0:
            product_id = (instrument_id_upper or '').strip().upper().rstrip("0123456789")
            if product_id:
                if not getattr(self, '_main_by_product_loaded', False):
                    self._load_main_by_product()
                info = (getattr(self, '_main_by_product', None) or {}).get(product_id, None)
                if isinstance(info, dict):
                    for k in ('main_volume',):  # 无昨收字段，跳过
                        pass
        # 尝试3：_contract_info 里有没有默认昨收 （一般没有，占位）
        if price <= 0:
            # 回退：保守估算——按 1000 元/手（这个估计偏低，尽量放行不误杀）
            #   但对于真实品种的乘数，比如 FG 乘数 20 → 20 × 1500 = 3 万 → 1 手 3 万
            #   所以直接取 1000 × vm 就能保证 1 手 FG 是 2 万 ≈ 真实 3 万的量级。
            price = 1000.0
        try:
            q = int(qty_hand)
        except (TypeError, ValueError):
            q = 0
        return float(max(q, 0)) * float(price) * float(vm)

    # ------------------------------------------------------------------
    # 【只跟新增】源基准快照 + 【套利对子】两腿豁免 所需的辅助方法
    # ------------------------------------------------------------------
    def _config_dir(self) -> str:
        """与 hold-std 文件同目录（order-check），用于存放基准 / 套利对子文件。"""
        if getattr(self, 'hold_std_path', None):
            return os.path.dirname(os.path.abspath(self.hold_std_path))
        return PROJECT_ROOT

    def _baseline_path(self) -> Optional[str]:
        """源基准文件路径。

        - 默认（follow_new_only_per_target=False）：hold-baseline-{源账户}.json
          —— 按源账户共享，其下所有目标账户共用同一基准（兼容旧配置）。
        - follow_new_only_per_target=True：hold-baseline-{源账户}__{目标账户}.json
          —— 每个目标账户各自一份基准，新接入的账户从「自己首轮」起算，
             不会沿用同源其它账户更早的基准快照。
        """
        src = getattr(self, '_source_account', None)
        if not src:
            return None
        if bool(getattr(self, '_follow_new_only_per_target', False)):
            tgt = getattr(self, '_target_user_id', None)
            if tgt:
                return os.path.join(self._config_dir(), f"hold-baseline-{src}__{tgt}.json")
        return os.path.join(self._config_dir(), f"hold-baseline-{src}.json")

    def _load_baseline(self) -> Optional[Dict[Tuple[str, int], int]]:
        """加载源基准快照；文件不存在返回 None（表示「首次启用」）。"""
        path = self._baseline_path()
        if not path or not os.path.exists(path):
            return None
        try:
            with open(path, 'r', encoding='utf-8') as f:
                data = json.load(f)
        except Exception as e:
            self.print(f"[只跟新增] 读取基准文件失败({path}): {e}，本轮按空基准处理")
            return {}
        agg: Dict[Tuple[str, int], int] = {}
        raw = data.get('baseline') if isinstance(data, dict) else None
        if isinstance(raw, dict):
            for k, v in raw.items():
                try:
                    c, d = str(k).rsplit('|', 1)
                    agg[(c.strip().upper(), int(d))] = int(v)
                except (ValueError, TypeError):
                    continue
        return agg

    def _save_baseline(self, agg: Dict[Tuple[str, int], int]) -> None:
        """把源账户当前持仓快照写盘（原子写入，避免并发读到半写文件）。"""
        path = self._baseline_path()
        if not path:
            return
        payload = {
            "version": 1,
            "source_account": getattr(self, '_source_account', None),
            "baseline": {f"{c}|{d}": int(v) for (c, d), v in agg.items()},
        }
        tmp = f"{path}.tmp.{os.getpid()}"
        try:
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump(payload, f, ensure_ascii=False, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
        except Exception as e:
            self.print(f"[只跟新增] 写入基准文件失败({path}): {e}")

    def _apply_new_only_baseline(self, src_agg: Dict[Tuple[str, int], int]) -> Dict[Tuple[str, int], int]:
        """【只跟新增】把源持仓减去基准，返回增量（每个 key 的 max(0, 当前 - 基准)）。

        - 基准文件不存在 → 视为「首次启用」：把当前源持仓快照为基准并持久化，本轮返回空（不跟）。
        - 基准文件存在 → 只保留源账户在基准"之上"的新增部分；老仓（<=基准）一律不跟。
        - 【基准下移】源账户仓位「降到基准之下」时把基准跟着下移并持久化：
          完全平掉（合约已不在当前源持仓）→ 基准归 0；仍持有但净仓 < 基准（部分减仓）→ 下移到当前净仓。
          否则基准会永远停在旧值，源之后重新加回同一合约时会被误判为「老仓（<=基准）」而无法跟单
          （如 FG703|3 平仓后重开不跟进、lh2703|3 减仓后再加回跟不到新增的 bug）。
        重置方式：删除当前生效的基准文件即可重新快照（按源账户共享时为
        hold-baseline-{源账户}.json；按目标账户独立时为 hold-baseline-{源账户}__{目标账户}.json）。
        """
        baseline = self._load_baseline()
        if baseline is None:
            self._save_baseline(src_agg)
            total = sum(src_agg.values())
            path = self._baseline_path()
            self.print(
                f"[只跟新增] 首次启用自动快照：源账户当前持仓已记为基准并持久化"
                f"（{len(src_agg)} 个合约 / 共 {total} 手）→ {path}；本轮不跟单，"
                f"之后仅跟基准之上的新增。如需重置，删除该基准文件即可。"
            )
            return {}

        # 【基准下移】把「源仓位已降到基准之下」的老仓基准跟着下移：
        #   · 合约已完全平掉（当前源持仓里不再出现）→ 基准归 0；
        #   · 合约仍持有但净仓 < 基准（部分减仓）→ 基准下移到当前净仓。
        # 仅当源持仓非空时才做：避免瞬时读到空快照（源全部平仓/文件重写中）把整份基准
        # 一次性清零，导致仓位随后恢复时被整体误判为「新增」而重复/超额跟单。
        if src_agg:
            _cur_map = {
                (str(c).strip().upper(), int(_d)): int(_v)
                for (c, _d), _v in src_agg.items()
            }
            _ratcheted = 0
            for _bkey in list(baseline.keys()):
                _cur = int(_cur_map.get(_bkey, 0))
                if _cur < int(baseline.get(_bkey, 0)):
                    baseline[_bkey] = _cur
                    _ratcheted += 1
            if _ratcheted:
                self._save_baseline(baseline)
                self.print(
                    f"[只跟新增] 源持仓降到基准之下的 {_ratcheted} 个合约，基准已下移到源当前净仓"
                    f"（完全平掉的归 0；之后重新加回将按「新增」跟单）"
                )

        delta: Dict[Tuple[str, int], int] = {}
        added_total = 0
        for key, qty in src_agg.items():
            # 键大小写归一：_load_baseline 读盘时会把合约转大写，而运行时 src_agg 的键
            # 来自 _standardize_contract（SHFE/INE/DCE/GFEX 为小写，如 al2702）。
            # 若此处不归一，会对 SHFE 等小写合约查表 miss，把老仓误判为「新增」。
            c, dir_ = key
            base_val = baseline.get((str(c).strip().upper(), int(dir_)), 0)
            d = int(qty) - int(base_val)
            if d > 0:
                delta[key] = d
                added_total += d
        self.print(
            f"[只跟新增] 已加载源基准（{len(baseline)} 个合约），本次相对基准的新增："
            f"{len(delta)} 个合约 / 共 {added_total} 手（老仓不跟）"
        )
        return delta

    def _arb_pairs_path(self) -> Optional[str]:
        return os.path.join(self._config_dir(), "arb-pairs.json")

    def _load_arb_pairs(self) -> List[Tuple[str, str]]:
        """加载已识别的套利对子列表 [(腿A, 腿B), ...]（由 compare_orders.generate_arb_pairs 生成）。"""
        path = self._arb_pairs_path()
        if not path or not os.path.exists(path):
            return []
        try:
            with open(path, 'r', encoding='utf-8') as f:
                data = json.load(f)
        except Exception as e:
            self.print(f"[套利对子] 读取 arb-pairs.json 失败({path}): {e}")
            return []
        raw = data.get('pairs') if isinstance(data, dict) else (data if isinstance(data, list) else [])
        pairs: List[Tuple[str, str]] = []
        for item in raw or []:
            try:
                if isinstance(item, (list, tuple)) and len(item) >= 2:
                    a = str(item[0]).strip().upper()
                    b = str(item[1]).strip().upper()
                    if a and b and a != b:
                        pairs.append((a, b))
            except Exception:
                continue
        return pairs

    def _arb_exempt_contracts(self, src_agg: Dict[Tuple[str, int], int]) -> set:
        """返回需豁免第 2 层非主流通过滤的合约集合。

        规则：对每个已识别的套利对子 (A, B)，若源持仓里 A 与 B 两腿**同时存在且方向相反**
        （一腿多 2、另一腿空 3），则 A/B 都加入豁免集合，避免远月腿被 allow_level 误剔。
        """
        pairs = self._load_arb_pairs()
        if not pairs:
            return set()
        dirs_by_contract: Dict[str, set] = {}
        for (c, d) in src_agg.keys():
            dirs_by_contract.setdefault(c, set()).add(d)
        exempt: set = set()
        for a, b in pairs:
            a_dirs = dirs_by_contract.get(a, set())
            b_dirs = dirs_by_contract.get(b, set())
            if not a_dirs or not b_dirs:
                continue
            if (2 in a_dirs and 3 in b_dirs) or (3 in a_dirs and 2 in b_dirs):
                exempt.add(a)
                exempt.add(b)
        if exempt:
            self.print(f"[套利对子] 源持仓中识别到成对对子两腿（方向相反）：{sorted(exempt)}")
        return exempt

    def _parse_hold_std(self) -> Dict[Tuple[str, int], int]:
        """目标持仓构造器，支持 ratio/ration 的三种模式 + 反探单过滤。

        (A) ratio > 0  → 正常跟单：hold-std 方向不变，手数 = round(原始手数 × ratio)，单合约最小 1 手（若原始>0）。
        (B) ratio == 0 → 清仓模式：目标持仓强制返回空 dict，相当于所有品种目标为 0；
                         后续比对会判定为"实际持仓超额"，走 _submit_excess_orders 平仓分支，
                         平仓价格按 sync.py 既定逻辑（排队挂单，多赚滑点）：
                           多头卖出平仓 → 挂 AskPrice1（卖一价，排在卖方队列等成交）；
                           空头买入平仓 → 挂 BidPrice1（买一价，排在买方队列等成交）。
        (C) ratio < 0  → 对冲模式：以 hold-std 里的 source_account 原始持仓为基准，方向反转后再乘 abs(ratio)。
                         例：source wangk0402 持 FG 多 1 手，ratio=-1 → target 持 FG 空 1 手；ratio=-2 → 空 2 手。
                         等价于"跟单账户作为 signal_account 的对手方"。
        三种模式下 exclude 品种过滤、非标准化跳过、volume<=0 跳过、
        追加 4 层「反探单过滤」：deny_products → 主流通合约检查 + 大单豁免 → min_qty_hand → min_notional。

        附加能力：
        - 【只跟新增】(self._follow_new_only=True)：先对源持仓做「源基准相减」，只保留基准之上的新增部分；
          首次启用时自动快照当前源持仓为基准（hold-baseline-{源账户}.json）并本轮不跟。
        - 【套利对子】(arb-pairs.json)：两腿同时存在且方向相反时，豁免第 2 层非主流通过滤（防远月腿被误剔）。
        - 【套利不跟单】(self._arb_no_follow=True)：命中已识别套利对子两腿时不跟单，直接从目标持仓剔除
          （目标账户若已持这两腿老仓，会被判为"超额"走正常平仓分支平掉）。
        """
        # 清仓模式：直接空 dict，不做反探单过滤（清仓是要把所有持仓平掉，包括非主流通/黑名单品种）
        ratio = getattr(self, '_position_ratio', 1.0)
        if ratio == 0:
            self.print("[模式-清仓] ration=0，目标持仓全部置 0（多平挂卖一AskPrice1、空平挂买一BidPrice1，排队挂单不急成交）")
            return {}

        follow_new_only = bool(getattr(self, '_follow_new_only', False))
        # 【套利不跟单】：True 时命中套利对子两腿直接剔除（不跟单）；False 时保持「豁免非主流通过滤」的旧行为
        arb_no_follow = bool(getattr(self, '_arb_no_follow', False))

        # 1) 先按源账户原始持仓聚合 ((合约, 源方向) -> 手数)；exclude/期权在此阶段就剔除
        src_agg: Dict[Tuple[str, int], int] = {}
        total_original = 0
        excluded_original = 0
        excluded_option = 0
        abs_ratio = abs(ratio)

        for i, row in enumerate(self._hold_std):
            raw_contract = self._extract_contract(row)
            contract = self._standardize_contract(raw_contract)
            direction_str = self._extract_direction(row)
            volume = self._extract_volume(row)
            if not contract:
                self.print(f"[调试-hold] 第{i}条 contract为空 raw='{raw_contract}' keys={list(row.keys())}")
                continue
            if volume <= 0:
                self.print(f"[调试-hold] 第{i}条 {contract} volume={volume}")
                continue
            if self._is_contract_excluded(contract):
                excluded_original += volume
                self.print(f"[exclude] 目标持仓跳过（{contract} 命中排除品种/合约）: {direction_str} {volume}手")
                continue
            # 期权默认不跟单（屏蔽源账户期权持仓）；目标账户配置 allowOption=1 才跟
            if self._is_option_contract(contract) and not self._option_allowed():
                excluded_option += volume
                self.print(
                    f"[option] 目标持仓跳过（{contract} 为期权合约，默认不跟单；"
                    f"如需跟单请在该目标账户配置 allowOption=1）: {direction_str} {volume}手"
                )
                continue
            if direction_str in ("买", "多头", "多", "Buy", "BUY", "buy", "B"):
                src_direction = 2
            elif direction_str in ("卖", "空头", "空", "Sell", "SELL", "sell", "S"):
                src_direction = 3
            else:
                self.print(f"[调试-hold] 第{i}条 {contract} 方向无法解析 '{direction_str}'")
                continue
            total_original += volume
            _agg_key = (contract, src_direction)
            src_agg[_agg_key] = src_agg.get(_agg_key, 0) + volume

        # 1.5) 【只跟新增】源基准相减：只保留源账户相对基准的「新增」部分（老仓不跟）。
        #      baseline 缺失时视为「首次启用」，把当前源持仓快照为基准并持久化，本轮不跟。
        if follow_new_only:
            src_agg = self._apply_new_only_baseline(src_agg)

        # 2) 按 ratio 缩放（正常跟单）/ 反转（对冲）得到目标持仓原始结果
        raw_result: Dict[Tuple[str, int], int] = {}
        hedged_total = 0
        for (contract, src_direction), volume in src_agg.items():
            if volume <= 0:
                continue
            if ratio > 0:
                direction = src_direction
                scaled_volume = max(1, int(round(volume * ratio)))
            else:
                direction = 3 if src_direction == 2 else 2
                scaled_volume = int(round(volume * abs_ratio))
                hedged_total += scaled_volume
            if scaled_volume > 0:
                raw_result[(contract, direction)] = raw_result.get((contract, direction), 0) + scaled_volume

        # 3) 追加 4 层「反探单过滤」（仅对 ration != 0 生效）
        deny_products = getattr(self, '_deny_products', None) or set()
        min_qty_hand = getattr(self, '_min_qty_hand', None)
        min_notional = getattr(self, '_min_notional', None)
        big_notional_exemption = getattr(self, '_big_notional_exemption', 1_000_000.0)

        if not getattr(self, '_main_by_product_loaded', False):
            self._load_main_by_product()

        # 套利对子两腿集合：从 arb-pairs.json（由「所有委托」里的 SPD 对子识别而来）
        # 中找到「两腿都在源持仓中出现且方向相反」的合约。
        #   · 默认：这些合约豁免第 2 层非主流通过滤（防远月腿被误剔导致对冲被打破）；
        #   · arbNoFollow=True：这些合约直接剔除（不跟单）。
        arb_exempt = self._arb_exempt_contracts(src_agg)

        final_result: Dict[Tuple[str, int], int] = {}
        filtered_counts = {"deny": 0, "non_main": 0, "min_qty": 0, "min_notional": 0}
        exempt_non_main = 0
        arb_exempt_hit = 0
        arb_no_follow_hit = 0

        for (contract, direction), qty in raw_result.items():
            if qty <= 0:
                continue
            cu = (contract or '').strip().upper()
            product_id = cu.rstrip("0123456789")

            # 层1：黑名单 deny（全球冷门 + 账号追加）→ 强剔除
            if deny_products and product_id and product_id in deny_products:
                self.print(
                    f"[deny] 跳过（品种 {product_id} 命中黑名单合约）: {contract} "
                    f"{'买' if direction == 2 else '卖'} {qty}手"
                )
                filtered_counts["deny"] += 1
                continue

            # 层2：非主流通合约 → 先估算 notional，再判断是否满足大豁免
            #     套利对子两腿例外：命中已识别对子的两腿直接豁免，避免远月腿（如 MA702）被误剔导致对冲被打破。
            #     若开启 arbNoFollow，则命中对子两腿直接不跟单（剔除），不再豁免放行。
            if cu in arb_exempt:
                if arb_no_follow:
                    self.print(
                        f"[套利不跟单] 剔除（{contract} {'买' if direction == 2 else '卖'} {qty}手 "
                        f"命中已识别套利对子两腿，按 arbNoFollow 配置不跟单）"
                    )
                    arb_no_follow_hit += 1
                    continue
                arb_exempt_hit += 1
                self.print(
                    f"[套利对子] {contract} {'买' if direction == 2 else '卖'} {qty}手 "
                    f"命中已识别套利对子两腿，豁免非主流通过滤"
                )
            else:
                mainline_flag = self._contract_is_mainline(cu)
                if mainline_flag is False:
                    notional = self._estimate_notional(cu, qty)
                    if notional >= big_notional_exemption:
                        exempt_non_main += 1
                        self.print(
                            f"[非主流通-大单豁免] {contract} {'买' if direction == 2 else '卖'} {qty}手, "
                            f"估算成交额约 {notional:,.0f} 元 >= {big_notional_exemption:,.0f} 豁免阈值，放行"
                        )
                    else:
                        self.print(
                            f"[非主流通] 跳过（{contract} 不属于 allow_level={sorted(getattr(self, '_allow_contract_level', None))}），"
                            f"且成交额 {notional:,.0f} 元 < {big_notional_exemption:,.0f} 豁免阈值: "
                            f"{'买' if direction == 2 else '卖'} {qty}手"
                        )
                        filtered_counts["non_main"] += 1
                        continue

            # 层3：min_qty_hand（单合约手数太小视为探单）
            if min_qty_hand is not None and min_qty_hand > 0 and qty < min_qty_hand:
                self.print(
                    f"[min_qty] 跳过（{contract} 单合约 {qty} 手 < {min_qty_hand} 手门槛，视为探单）"
                )
                filtered_counts["min_qty"] += 1
                continue

            # 层4：min_notional（单合约成交额太小视为探单）
            if min_notional is not None and min_notional > 0:
                notional = self._estimate_notional(cu, qty)
                if notional < min_notional:
                    self.print(
                        f"[min_notional] 跳过（{contract} 成交额 {notional:,.0f} 元 < {min_notional:,.0f} 元门槛，视为探单）："
                        f"{qty} 手"
                    )
                    filtered_counts["min_notional"] += 1
                    continue

            # 全部通过
            final_result[(contract, direction)] = qty

        # 日志：先打印原模式（缩放/对冲）汇总，再追加过滤统计
        total_scaled_raw = sum(raw_result.values())
        total_final = sum(final_result.values())
        if ratio < 0:
            base_mode_msg = (
                f"[模式-对冲(×{abs_ratio})] 原始source持仓: {total_original} 手（已排除品种占 {excluded_original} 手, "
                f"已屏蔽期权占 {excluded_option} 手）, "
                f"对冲后未过滤={total_scaled_raw} 手"
            )
        else:
            base_mode_msg = (
                f"[比例] 原始目标持仓: {total_original} 手（已排除品种占 {excluded_original} 手, "
                f"已屏蔽期权占 {excluded_option} 手）, "
                f"缩放后未过滤={total_scaled_raw} 手 (ratio={ratio})"
            )
        self.print(base_mode_msg)
        filter_applied = any(v > 0 for v in filtered_counts.values()) or exempt_non_main > 0 or arb_exempt_hit > 0 or arb_no_follow_hit > 0
        if filter_applied:
            parts = []
            if filtered_counts["deny"]:
                parts.append(f"黑名单剔除 {filtered_counts['deny']} 个合约")
            if filtered_counts["non_main"]:
                parts.append(f"非主流通剔除 {filtered_counts['non_main']} 个合约")
            if exempt_non_main:
                parts.append(f"非主流通大单豁免 {exempt_non_main} 个合约")
            if filtered_counts["min_qty"]:
                parts.append(f"手数门槛剔除 {filtered_counts['min_qty']} 个合约")
            if filtered_counts["min_notional"]:
                parts.append(f"成交额门槛剔除 {filtered_counts['min_notional']} 个合约")
            if arb_exempt_hit:
                parts.append(f"套利对子两腿豁免 {arb_exempt_hit} 个合约")
            if arb_no_follow_hit:
                parts.append(f"套利不跟单剔除 {arb_no_follow_hit} 个合约")
            self.print(f"[反探单过滤] {'、'.join(parts)}；最终通过合约 {len(final_result)} 个，目标手数合计: {total_final}")
        elif len(raw_result) != len(final_result) or total_scaled_raw != total_final:
            self.print(
                f"[反探单过滤] 无剔除；最终通过合约 {len(final_result)} 个，目标手数合计: {total_final}"
            )
        return final_result

    def _aggregate_actual_positions(self, positions: Optional[List[dict]] = None) -> Dict[Tuple[str, int], int]:
        """聚合 CTP 实际持仓。

        positions：传入「本次查仓返回的局部快照」时，直接聚合该快照，保证聚合源与
        本次查询结果严格一致（不受并发查仓发布的新快照影响）；传 None 时回退读
        self._actual_positions（最近一次成功查仓发布的整份快照）。

        语义变更（2026-09-14 起）：
          - exclude 品种 **不再从实际持仓侧剔除**：如果跟单账户里持有 exclude 老仓
            （例如 exclude=["SC"] 但账户有 SC 多 5 手），这 5 手会保留在 actual dict 中参与对比；
            而 _parse_hold_std 对 exclude 品种的目标持仓强制为 0（不跟开）→ 对比结果为 "超额 5 手"
            → 走平仓分支平掉。平掉之后目标=0、实际=0，后续永不复开。
          - excludeContracts 合约 **双端完全跳过**：命中精确合约的实际持仓也直接从 actual dict 剔除，
            不参与对比 —— 既不跟开、也不会被当成「超额」触发平仓，完全交给用户手工管理
            （与期权屏蔽同语义）。原因：近期合约限仓场景下，用户希望自己手动处置这些老仓，
            不希望跟单系统自动平掉。

        期权（默认屏蔽）：同样做「双端跳过」——实际持仓里的期权也不参与对比，
        既不跟开、也不会被当成「超额」触发平仓，完全交给用户手工管理。
        """
        result: Dict[Tuple[str, int], int] = {}
        excluded_actual = 0  # 仅用于日志统计：命中 exclude 品种的实际持仓合计（这些仓位仍参与对齐，用于触发退出平仓）
        excluded_contract_actual = 0  # 仅用于日志统计：命中 excludeContracts 的实际持仓合计（不参与对齐、不自动平仓）
        option_actual = 0    # 仅用于日志统计：被屏蔽的期权实际持仓合计（不参与对齐）
        option_allowed = self._option_allowed()
        _src = positions if positions is not None else getattr(self, '_actual_positions', [])
        for pos in _src:
            contract = self._standardize_contract(pos["InstrumentID"])
            volume = int(pos.get("Position", 0) or 0)
            if volume <= 0:
                continue
            if (not option_allowed) and self._is_option_contract(contract):
                option_actual += volume
                continue
            # excludeContracts：双端完全跳过（不跟开、也不自动平仓，交用户手工管理）
            if self._is_contract_directly_excluded(contract):
                excluded_contract_actual += volume
                continue
            key = (contract, pos["PosiDirection"])
            result[key] = result.get(key, 0) + volume
            if self._is_contract_excluded(contract):
                excluded_actual += volume
        if excluded_actual > 0:
            self.print(
                f"[exclude] 检测到排除品种仍有实际持仓共 {excluded_actual} 手，"
                f"将作为「超额」参与对齐（优先平仓退出，后续永不复开）"
            )
        if excluded_contract_actual > 0:
            self.print(
                f"[excludeContracts] 检测到排除合约实际持仓共 {excluded_contract_actual} 手，"
                f"已跳过（不跟开也不自动平仓，交由用户手工管理）"
            )
        if option_actual > 0:
            self.print(
                f"[option] 检测到期权实际持仓共 {option_actual} 手，已屏蔽（不跟开也不平仓，"
                f"如需跟单请配置 allowOption=1）"
            )
        return result

    def _get_position_detail(self, contract: str, direction: int) -> dict:
        """获取指定合约+方向的持仓详情（总持仓、今仓、昨仓、交易所、结算价、开仓均价等）"""
        pos_total = 0
        today_total = 0
        yd_total = 0
        exchange_id = ""
        contract_upper = contract.upper()
        _sp_sum = 0.0
        _psp_sum = 0.0
        _op_sum = 0.0
        _sp_cnt = 0
        _psp_cnt = 0
        _op_cnt = 0
        for pos in self._actual_positions:
            if pos["InstrumentID"].upper() == contract_upper and pos["PosiDirection"] == direction:
                pos_total += pos["Position"]
                today_total += pos["TodayPosition"]
                yd_total += pos["YdPosition"]
                if not exchange_id:
                    exchange_id = pos.get("ExchangeID", "")
                import math as _m_detail
                def _pcheck(v):
                    try:
                        fv = float(v)
                        return fv if (_m_detail.isfinite(fv) and 0 < fv < 1e9) else 0.0
                    except Exception:
                        return 0.0
                _sp_i = _pcheck(pos.get("SettlementPrice", 0))
                _psp_i = _pcheck(pos.get("PreSettlementPrice", 0))
                _op_i = _pcheck(pos.get("OpenPrice", 0))
                if _sp_i > 0:
                    _sp_sum += _sp_i
                    _sp_cnt += 1
                if _psp_i > 0:
                    _psp_sum += _psp_i
                    _psp_cnt += 1
                if _op_i > 0:
                    _op_sum += _op_i
                    _op_cnt += 1
        return {
            "Position": pos_total,
            "TodayPosition": today_total,
            "YdPosition": yd_total,
            "ExchangeID": exchange_id,
            "SettlementPrice": _sp_sum / _sp_cnt if _sp_cnt > 0 else 0.0,
            "PreSettlementPrice": _psp_sum / _psp_cnt if _psp_cnt > 0 else 0.0,
            "OpenPrice": _op_sum / _op_cnt if _op_cnt > 0 else 0.0,
        }

    def _get_actual_position_volume(self, contract: str, direction: int) -> int:
        """获取指定合约+方向的实际持仓总量（直接从 CTP 原始数据汇总）"""
        return self._get_position_detail(contract, direction)["Position"]

    def compare_positions(self) -> Tuple[bool, List[dict]]:
        target = self._parse_hold_std()
        actual = self._aggregate_actual_positions()

        self.print(f"[信息] 标准持仓: {len(target)} 个, 实际持仓: {len(actual)} 个")

        if set(target.keys()) != set(actual.keys()):
            self.print("[信息] 持仓合约/方向不一致")
            for k in set(target.keys()) - set(actual.keys()):
                self.print(f"  标准有但账户无: {k[0]} 方向={k[1]}")
            for k in set(actual.keys()) - set(target.keys()):
                self.print(f"  账户有但标准无: {k[0]} 方向={k[1]}")
            return False, []

        for key, t_vol in target.items():
            a_vol = actual.get(key, 0)
            if t_vol != a_vol:
                self.print(
                    f"[信息] 手数不一致: {key[0]} 方向={key[1]} "
                    f"标准={t_vol} 实际={a_vol}"
                )
                return False, []

        orders = []
        for (contract, direction), vol in target.items():
            info = self._get_contract_info(contract)
            orders.append({
                "instrument_id": contract,
                "direction": "buy" if direction == 2 else "sell",
                "volume": vol,
                "exchange_id": info["ExchangeID"],
                "product_id": info["ProductID"],
                "price_tick": info["PriceTick"],
            })
        return True, orders

    def _guess_exchange(self, instrument_id: str) -> str:
        # 优先从 main_contracts.json / instruments.json 的 ProductID 映射中查找
        product_id = instrument_id.rstrip("0123456789").upper()
        exchange = self._product_exchange_map.get(product_id)
        if exchange:
            return exchange
        # fallback 到硬编码前缀表
        prefix = instrument_id[:2].upper()
        mapping = {
            "IF": "CFFEX", "IC": "CFFEX", "IH": "CFFEX", "IM": "CFFEX",
            "TS": "CFFEX", "TF": "CFFEX", "T": "CFFEX", "TL": "CFFEX",
            "AU": "SHFE", "AG": "SHFE", "CU": "SHFE", "AL": "SHFE",
            "ZN": "SHFE", "PB": "SHFE", "NI": "SHFE", "SN": "SHFE",
            "RB": "SHFE", "HC": "SHFE", "FU": "SHFE", "BU": "SHFE",
            "RU": "SHFE", "SP": "SHFE", "AO": "SHFE", "BR": "SHFE",
            "NR": "SHFE", "SC": "INE", "LU": "INE", "BC": "INE",
            "EC": "INE", "AP": "CZCE", "CF": "CZCE", "CY": "CZCE",
            "FG": "CZCE", "MA": "CZCE", "OI": "CZCE", "RM": "CZCE",
            "SA": "CZCE", "SF": "CZCE", "SM": "CZCE", "SR": "CZCE",
            "TA": "CZCE", "UR": "CZCE", "PX": "CZCE", "PF": "CZCE",
            "PK": "CZCE", "PR": "CZCE", "PL": "CZCE", "SH": "CZCE",
            "A": "DCE", "B": "DCE", "C": "DCE", "CS": "DCE",
            "EB": "DCE", "EG": "DCE", "I": "DCE", "J": "DCE",
            "JD": "DCE", "JM": "DCE", "L": "DCE", "LH": "DCE",
            "M": "DCE", "P": "DCE", "PG": "DCE", "PP": "DCE",
            "RR": "DCE", "V": "DCE", "Y": "DCE", "FB": "DCE",
            "BB": "DCE", "LG": "DCE", "LC": "GFEX", "SI": "GFEX",
            "PS": "GFEX", "PT": "GFEX", "PD": "GFEX",
        }
        return mapping.get(prefix, "SHFE")