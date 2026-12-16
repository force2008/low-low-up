#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""资金账户持仓分析

读取融航导出的『资金账户总持仓品种』CSV，按板块 / 品种聚合多空手数、
名义敞口与保证金占用，并给出规则化的结构与风险提示。

字段口径：
    该文件是两级结构——『展开』列为「+」的是品种汇总行（『品种』列是品种
    代码，如 AP / MA），紧随其后的是合约级子行（『品种』列是合约代码，
    如 AP705）。『数量』= 手数；『持仓市值』= 名义敞口；『持仓保证金』= 占用
    保证金。本模块不含盈亏计算（盈亏见『操作账户』页面）。

板块归类文件中没有，这里内置一份通用口径；期权品种代码（如 APC / c_o /
TAP）按标的品种代码归到同一板块。
"""

# ==================== 板块归类 ====================
# 期货品种按通用口径归板块（键为品种代码，大小写敏感）
SECTOR_MAP = {
    "贵金属": ["au", "ag", "pt", "pd"],
    "有色": ["cu", "al", "zn", "pb", "ni", "sn", "ss", "bc", "ao", "ad"],
    "黑色": ["rb", "hc", "i", "j", "jm", "SF", "SM", "ZC", "TC", "wr"],
    "能源化工": [
        "sc", "lu", "fu", "bu", "sp", "ru", "nr", "br", "pg",
        "l", "pp", "v", "eg", "eb", "MA", "ME", "TA", "PX",
        "PF", "PR", "PL", "SH", "UR", "bz",
    ],
    "建材": ["FG", "SA", "lg"],
    "农副产品": ["AP", "APC", "CJ", "jd", "lh"],
    "农产品": [
        "a", "b", "c", "cs", "m", "y", "p", "OI", "RO", "RM", "RS",
        "SR", "CF", "CY", "PK",
        "RR", "WH", "PM", "RI", "ER", "LR", "JR", "WS", "WT",
    ],
    "新能源": ["si", "ps", "lc"],
    "金融": ["IF", "IH", "IC", "IM", "IO", "MO"],
    "国债": ["T", "TF", "TS", "TL"],
    "航运": ["ec"],
    "外汇": ["AF", "EF", "NZDUSD", "USDCAD", "USDCHF", "XAUUSD"],
}

_CODE_TO_SECTOR = {}
for _sector, _codes in SECTOR_MAP.items():
    for _code in _codes:
        _CODE_TO_SECTOR[_code] = _sector

OTHER_SECTOR = "其他"


def sector_of(code):
    """按品种代码判断所属板块，识别不了归『其他』"""
    if not code:
        return OTHER_SECTOR
    if code in _CODE_TO_SECTOR:
        return _CODE_TO_SECTOR[code]
    upper = code.upper()
    if upper in _CODE_TO_SECTOR:
        return _CODE_TO_SECTOR[upper]
    if code.endswith("_o"):                                  # DCE/CZCE 期权后缀
        return sector_of(code[:-2])
    if len(code) > 1 and code[-1] in ("C", "P"):             # CZCE 期权：标的 + C/P
        return sector_of(code[:-1])
    return OTHER_SECTOR


# ==================== 工具 ====================

def _num(value):
    if value is None:
        return None
    text = str(value).strip().replace(",", "")
    if text in ("", "-", "--", "nan", "NaN"):
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _round(value):
    return None if value is None else round(value, 2)


# ==================== 主流程 ====================

def analyze(rows):
    """把『资金账户总持仓品种』的原始行整理成分析结果"""
    products = {}
    details = []
    current = None

    for row in rows:
        mark = str(row.get("展开") or "").strip()
        code = str(row.get("品种") or "").strip()
        if not code:
            continue

        side = str(row.get("方向") or "").strip()
        lots = _num(row.get("数量")) or 0.0
        name = str(row.get("品种名") or "").strip()
        margin = _num(row.get("持仓保证金")) or 0.0
        value = _num(row.get("持仓市值")) or 0.0
        direction = 1 if side == "买" else (-1 if side == "卖" else 0)

        if mark.startswith("+"):
            info = products.get(code)
            if info is None:
                info = {
                    "key": code,
                    "name": name or code,
                    "sector": sector_of(code),
                    "long_lots": 0.0,
                    "short_lots": 0.0,
                    "long_notional": 0.0,
                    "short_notional": 0.0,
                    "margin": 0.0,
                }
                products[code] = info
            if name:
                info["name"] = name
            if direction > 0:
                info["long_lots"] += lots
                info["long_notional"] += value
            elif direction < 0:
                info["short_lots"] += lots
                info["short_notional"] += value
            info["margin"] += margin
            current = info
        else:
            if current is None:
                continue
            details.append({
                "product": current["key"],
                "product_name": current["name"],
                "sector": current["sector"],
                "contract": code,
                "side": side,
                "lots": lots,
                "margin": margin,
                "notional": value,
            })

    return _build(products, details)


def _finalize(bucket):
    net_lots = bucket["long_lots"] - bucket["short_lots"]
    if net_lots > 0:
        direction = "净多"
    elif net_lots < 0:
        direction = "净空"
    else:
        direction = "持平"
    return {
        "key": bucket["key"],
        "name": bucket.get("name") or bucket["key"],
        "sector": bucket.get("sector", ""),
        "long_lots": _round(bucket["long_lots"]),
        "short_lots": _round(bucket["short_lots"]),
        "net_lots": _round(net_lots),
        "direction": direction,
        "long_notional": _round(bucket["long_notional"]),
        "short_notional": _round(bucket["short_notional"]),
        "gross_notional": _round(bucket["long_notional"] + bucket["short_notional"]),
        "net_notional": _round(bucket["long_notional"] - bucket["short_notional"]),
        "margin": _round(bucket["margin"]),
    }


def _build(products, details):
    sector_buckets = {}
    for info in products.values():
        bucket = sector_buckets.setdefault(info["sector"], {
            "key": info["sector"], "name": info["sector"], "sector": info["sector"],
            "long_lots": 0.0, "short_lots": 0.0,
            "long_notional": 0.0, "short_notional": 0.0, "margin": 0.0,
        })
        bucket["long_lots"] += info["long_lots"]
        bucket["short_lots"] += info["short_lots"]
        bucket["long_notional"] += info["long_notional"]
        bucket["short_notional"] += info["short_notional"]
        bucket["margin"] += info["margin"]

    sectors = [_finalize(b) for b in sector_buckets.values()]
    product_list = [_finalize(info) for info in products.values()]

    gross = sum(item["gross_notional"] or 0 for item in sectors)
    for item in sectors:
        item["share"] = _round((item["gross_notional"] or 0) / gross) if gross else 0.0

    hhi = sum((item["share"] or 0) ** 2 for item in sectors) if gross else 0.0

    sectors.sort(key=lambda it: it["gross_notional"] or 0, reverse=True)
    product_list.sort(key=lambda it: it["gross_notional"] or 0, reverse=True)
    details.sort(key=lambda d: (d["sector"], d["product"], d["contract"], d["side"]))

    summary = {
        "rows": len(details),
        "products": len(product_list),
        "sectors": len(sectors),
        "long_lots": _round(sum(it["long_lots"] or 0 for it in sectors)),
        "short_lots": _round(sum(it["short_lots"] or 0 for it in sectors)),
        "net_lots": _round(sum(it["net_lots"] or 0 for it in sectors)),
        "long_notional": _round(sum(it["long_notional"] or 0 for it in sectors)),
        "short_notional": _round(sum(it["short_notional"] or 0 for it in sectors)),
        "gross_notional": _round(gross),
        "net_notional": _round(sum(it["net_notional"] or 0 for it in sectors)),
        "margin": _round(sum(it["margin"] or 0 for it in sectors)),
        "top_sector": sectors[0]["key"] if sectors else None,
        "top_share": sectors[0]["share"] if sectors else 0.0,
        "hhi": _round(hhi),
    }

    return {
        "summary": summary,
        "sectors": sectors,
        "products": product_list,
        "advice": _build_advice(summary, sectors, product_list),
        "details": details,
    }


def _build_advice(summary, sectors, products):
    """按结构 / 风险给出规则化提示（不含盈亏）"""
    advice = []
    gross = summary["gross_notional"] or 0
    top_share = summary["top_share"] or 0

    if top_share >= 0.4:
        advice.append({
            "level": "warn",
            "title": "板块集中度偏高",
            "text": "最大板块 %s 占总敞口 %.0f%%，单一板块依赖较重，建议关注分散度。"
                    % (summary["top_sector"], top_share * 100),
        })
    elif top_share >= 0.25:
        advice.append({
            "level": "info",
            "title": "板块分布 · %s 居首" % summary["top_sector"],
            "text": "最大板块 %s 占总敞口 %.0f%%，集中度尚可，可留意其进一步堆积。"
                    % (summary["top_sector"], top_share * 100),
        })

    net = summary["net_notional"] or 0
    if gross:
        ratio = abs(net) / gross
        if ratio < 0.1:
            advice.append({
                "level": "info",
                "title": "组合接近多空均衡",
                "text": "净敞口仅占名义敞口 %.0f%%，多空大体对冲，方向性暴露有限。" % (ratio * 100),
            })
        else:
            word = "偏多" if net > 0 else "偏空"
            advice.append({
                "level": "info",
                "title": "组合整体%s" % word,
                "text": "净敞口 %.0f 元，占名义敞口 %.0f%%，存在一定的单边方向暴露。"
                        % (abs(net), ratio * 100),
            })

    hedged = [p for p in products if (p["long_lots"] or 0) > 0 and (p["short_lots"] or 0) > 0]
    hedged.sort(key=lambda p: min(p["long_lots"] or 0, p["short_lots"] or 0), reverse=True)
    for item in hedged[:6]:
        offset = min(item["long_lots"] or 0, item["short_lots"] or 0)
        advice.append({
            "level": "info",
            "title": "多空内耗 · %s" % item["key"],
            "text": "%s 同时持有多头 %g 手、空头 %g 手，其中约 %g 手互相抵消，"
                    "占用保证金却不承担净方向敞口。" % (item["name"], item["long_lots"], item["short_lots"], offset),
        })

    if not advice:
        advice.append({
            "level": "info",
            "title": "暂无显著建议",
            "text": "各板块敞口较为均衡，未触发集中度或内耗规则。",
        })
    return advice
