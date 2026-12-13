"""回测五维深度归因计算模块。

在仅依赖标准回测产物（daily_records / daily_positions / trades / events）的基础上，
可选融合同目录 backtest.log 与本地 mdhub 行业/估值/日线数据，计算五大维度归因：
1. 收益集中度（帕累托 + Ex-Top-N 模拟曲线）、完整持仓回合（Round-trip + MAE/MFE）与换手成本
2. 精确每日个股 PnL（支撑前端任意区间与 Top5 回撤的个股/行业/Beta-Alpha 精确拆解）
3. 牛熊模型 & 动态控仓择时归因（假设满仓对比 + 日志状态分段绩效 + 背景状态带）
4. 申万一级行业归因（含相对基准超配/低配与权重演变）& 市值/PE/PB 风格暴露
5. 执行微观结构（按盘中时点对比当日收盘价）与主动控仓/被动碎股现金拖累（Cash Drag）
"""

from __future__ import annotations

import math
import os
import re
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd


_RE_MA_REGIME = re.compile(
    r"\[(\d{4}-\d{2}-\d{2}) \d{2}:\d{2}:\d{2}\]\s+\[CSI300\]\s+MA牛熊识别:"
    r".*?MA(\d+)=[\d.]+,\s*market_state=([a-zA-Z0-9_]+),\s*regime=(bull|bear)"
)
_RE_INIT_DYN = re.compile(
    r"策略初始化完成.*?动态MA=(True|False).*?当前MA=(\d+).*?当前判定的市场状态=(bull|bear)"
    r"(?:.*?动态控仓=(True|False),\s*仓位状态=([a-zA-Z0-9_]+),\s*动态系数=([\d.]+),\s*有效仓位比例=([\d.]+))?"
)
_RE_DYN_SWITCH = re.compile(
    r"\[(\d{4}-\d{2}-\d{2}) \d{2}:\d{2}:\d{2}\]\s+\[CSI300 动态仓位切换\]\s+"
    r"乘数\s+[\d.]+\s*->\s*([\d.]+),\s*state=([a-zA-Z0-9_]+)\([^)]*\),\s*"
    r"regime_mult=([\d.]+),\s*dd_mult=([\d.]+)"
)


def _sf(value: Any, digits: Optional[int] = None) -> Optional[float]:
    if value is None:
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num):
        return None
    return round(num, digits) if digits is not None else num


def _resolve_mdhub_root(run_manifest: Dict[str, Any]) -> Optional[Path]:
    candidates = [
        run_manifest.get("data_dir"),
        os.getenv("MDHUB_DATA_DIR"),
        "/home/shengli/code/mdhub/data",
    ]
    for raw in candidates:
        if not raw:
            continue
        try:
            p = Path(str(raw)).expanduser().resolve()
            if p.is_dir() and (p / "trading_calendar.txt").is_file():
                return p
        except Exception:
            continue
    return None


def _compute_daily_stock_pnl(
    dates: Sequence[str],
    positions_by_date: Dict[str, List[List[Any]]],
    norm_trades: Sequence[Dict[str, Any]],
    events: Sequence[Dict[str, Any]],
) -> Tuple[Dict[str, Dict[str, float]], Dict[str, float]]:
    """计算精确每日单标的 PnL（元）及每只标的累计总 PnL（已实现+浮盈）。

    恒等式：DailyPnL(s, t) = MV(s, t) - MV(s, t-1) + SellCash(s, t) - BuyCash(s, t) - Fee(s, t) + DivCash(s, t)
    在任意时间段 [t1, t2] 上求和精确等于区间内市值变动与现金流净额。
    """
    trades_by_day_code: Dict[str, Dict[str, float]] = defaultdict(lambda: defaultdict(float))
    for tr in norm_trades:
        d = tr["date"]
        code = tr["code"]
        side = tr["side"]
        turn = float(tr["turnover"])
        fee = float(tr["fee"])
        # 买入消耗现金(-turn - fee)，卖出回收现金(+turn - fee)
        cf = (turn - fee) if side < 0 else (-turn - fee)
        trades_by_day_code[d][code] += cf

    div_by_day_code: Dict[str, Dict[str, float]] = defaultdict(lambda: defaultdict(float))
    for ev in events or []:
        if not isinstance(ev, dict):
            continue
        if ev.get("event_type") == "现金分红":
            d = str(ev.get("strategy_time") or ev.get("event_date") or "")[:10]
            code = str(ev.get("code") or "").strip()
            cash_in = _sf(ev.get("cash_in")) or 0.0
            if d and code:
                div_by_day_code[d][code] += cash_in

    daily_stock_pnl: Dict[str, Dict[str, float]] = {}
    total_stock_pnl: Dict[str, float] = defaultdict(float)
    prev_mv: Dict[str, float] = {}

    for d in dates:
        cur_mv: Dict[str, float] = {}
        for row in positions_by_date.get(d, ()):
            cur_mv[row[0]] = float(row[4] or 0.0)
        day_cf = trades_by_day_code.get(d, {})
        day_div = div_by_day_code.get(d, {})
        active_codes = set(prev_mv.keys()) | set(cur_mv.keys()) | set(day_cf.keys()) | set(day_div.keys())
        day_pnl: Dict[str, float] = {}
        for code in active_codes:
            pnl = cur_mv.get(code, 0.0) - prev_mv.get(code, 0.0) + day_cf.get(code, 0.0) + day_div.get(code, 0.0)
            if abs(pnl) > 1e-6:
                day_pnl[code] = pnl
                total_stock_pnl[code] += pnl
        daily_stock_pnl[d] = day_pnl
        prev_mv = cur_mv

    return daily_stock_pnl, dict(total_stock_pnl)


def _compute_concentration_and_ex_top(
    dates: Sequence[str],
    total_vals: Sequence[Optional[float]],
    base_total_value: float,
    daily_stock_pnl: Dict[str, Dict[str, float]],
    total_stock_pnl: Dict[str, float],
    name_map: Dict[str, str],
) -> Dict[str, Any]:
    """计算收益集中度（帕累托）及剔除 Top3/Top5 盈利股后的模拟收益曲线。"""
    sorted_items = sorted(total_stock_pnl.items(), key=lambda kv: kv[1], reverse=True)
    pos_items = [(c, v) for c, v in sorted_items if v > 0]
    neg_items = [(c, v) for c, v in sorted_items if v < 0]
    gross_profit = sum(v for _, v in pos_items)
    gross_loss = sum(v for _, v in neg_items)
    net_profit = gross_profit + gross_loss

    def _share(items: Sequence[Tuple[str, float]], n: int, denom: float) -> Optional[float]:
        if denom <= 1e-9 or not items:
            return None
        return round(sum(v for _, v in items[:n]) / denom * 100.0, 2)

    pareto_points = []
    cum = 0.0
    for idx, (code, val) in enumerate(pos_items[:30], start=1):
        cum += val
        pareto_points.append(
            {
                "rank": idx,
                "code": code,
                "name": name_map.get(code, ""),
                "pnl": round(val, 2),
                "cum_pct": round(cum / gross_profit * 100.0, 2) if gross_profit > 1e-9 else 0.0,
            }
        )

    # 构造 Ex-Top-3 / Ex-Top-5 净值与收益率曲线（按每日剔除对应标的精确 PnL）
    top3_codes = {c for c, _ in pos_items[:3]}
    top5_codes = {c for c, _ in pos_items[:5]}
    ex3_ret_pct: List[Optional[float]] = []
    ex5_ret_pct: List[Optional[float]] = []
    cum_removed_3 = 0.0
    cum_removed_5 = 0.0
    ex3_vals: List[float] = []
    ex5_vals: List[float] = []

    for i, d in enumerate(dates):
        tv = float(total_vals[i]) if total_vals[i] is not None else base_total_value
        day_map = daily_stock_pnl.get(d, {})
        for c in top3_codes:
            cum_removed_3 += day_map.get(c, 0.0)
        for c in top5_codes:
            cum_removed_5 += day_map.get(c, 0.0)
        v3 = tv - cum_removed_3
        v5 = tv - cum_removed_5
        ex3_vals.append(v3)
        ex5_vals.append(v5)
        ex3_ret_pct.append(round((v3 / base_total_value - 1.0) * 100.0, 2) if base_total_value > 0 else 0.0)
        ex5_ret_pct.append(round((v5 / base_total_value - 1.0) * 100.0, 2) if base_total_value > 0 else 0.0)

    def _max_dd(vals: Sequence[float]) -> float:
        if not vals:
            return 0.0
        peak = vals[0]
        mdd = 0.0
        for v in vals:
            if v > peak:
                peak = v
            if peak > 0:
                dd = (v - peak) / peak * 100.0
                if dd < mdd:
                    mdd = dd
        return round(mdd, 2)

    return {
        "positive_stock_count": len(pos_items),
        "negative_stock_count": len(neg_items),
        "gross_profit": round(gross_profit, 2),
        "gross_loss": round(gross_loss, 2),
        "net_profit": round(net_profit, 2),
        "top3_gross_share_pct": _share(pos_items, 3, gross_profit),
        "top5_gross_share_pct": _share(pos_items, 5, gross_profit),
        "top10_gross_share_pct": _share(pos_items, 10, gross_profit),
        "top3_codes": [
            {"code": c, "name": name_map.get(c, ""), "pnl": round(v, 2)} for c, v in pos_items[:3]
        ],
        "top5_codes": [
            {"code": c, "name": name_map.get(c, ""), "pnl": round(v, 2)} for c, v in pos_items[:5]
        ],
        "pareto": pareto_points,
        "ex_top3_returns_pct": ex3_ret_pct,
        "ex_top5_returns_pct": ex5_ret_pct,
        "ex_top3_final_return_pct": ex3_ret_pct[-1] if ex3_ret_pct else 0.0,
        "ex_top5_final_return_pct": ex5_ret_pct[-1] if ex5_ret_pct else 0.0,
        "ex_top3_max_dd_pct": _max_dd(ex3_vals),
        "ex_top5_max_dd_pct": _max_dd(ex5_vals),
    }


def _compute_roundtrips(
    dates: Sequence[str],
    norm_trades: Sequence[Dict[str, Any]],
    positions_by_date: Dict[str, List[List[Any]]],
    name_map: Dict[str, str],
    industry_map: Dict[str, str],
) -> Dict[str, Any]:
    """将交易拆解为完整持仓回合（建仓 -> 加减仓 -> 清仓），附带持有天数与 MAE/MFE。"""
    date_to_idx = {d: i for i, d in enumerate(dates)}

    # 建立 (code, date) -> (price, floating_pnl_pct) 查表，用于计算回合期间 MAE / MFE
    pos_series_by_code: Dict[str, List[Tuple[int, float, Optional[float]]]] = defaultdict(list)
    for d, rows in positions_by_date.items():
        didx = date_to_idx.get(d)
        if didx is None:
            continue
        for row in rows:
            # row: [code, amt, avg_cost, price, mv, fpnl, fpnl_pct]
            pos_series_by_code[row[0]].append((didx, float(row[3] or 0.0), _sf(row[6], 2)))
    for code in pos_series_by_code:
        pos_series_by_code[code].sort(key=lambda item: item[0])

    open_state: Dict[str, Dict[str, Any]] = {}
    roundtrips: List[Dict[str, Any]] = []

    def _calc_mae_mfe(code: str, start_date: str, end_date: str) -> Tuple[Optional[float], Optional[float]]:
        s_i = date_to_idx.get(start_date, -1)
        e_i = date_to_idx.get(end_date, 10**9)
        pts = pos_series_by_code.get(code)
        if not pts:
            return None, None
        pcts = [p for di, _, p in pts if s_i <= di <= e_i and p is not None]
        if not pcts:
            return None, None
        return round(min(pcts), 2), round(max(pcts), 2)

    def _hold_days(start_date: str, end_date: str) -> int:
        s_i = date_to_idx.get(start_date)
        e_i = date_to_idx.get(end_date)
        if s_i is not None and e_i is not None:
            return max(1, e_i - s_i + 1)
        return 1

    for tr in norm_trades:
        code = tr["code"]
        d = tr["date"]
        side = tr["side"]
        amt = int(tr["amount"])
        price = float(tr["price"])
        turn = float(tr["turnover"])
        fee = float(tr["fee"])

        st = open_state.get(code)
        if side > 0:
            if st is None:
                st = {
                    "code": code,
                    "open_date": d,
                    "qty": 0,
                    "avg_cost": 0.0,
                    "buy_turnover": 0.0,
                    "sell_turnover": 0.0,
                    "peak_cost": 0.0,
                    "realized_pnl": 0.0,
                    "fees": 0.0,
                    "trade_count": 0,
                }
                open_state[code] = st
            total_cost = st["avg_cost"] * st["qty"] + price * amt
            st["qty"] += amt
            st["avg_cost"] = total_cost / st["qty"] if st["qty"] > 0 else 0.0
            st["buy_turnover"] += turn
            st["peak_cost"] = max(st["peak_cost"], st["avg_cost"] * st["qty"])
            st["realized_pnl"] -= fee
            st["fees"] += fee
            st["trade_count"] += 1
        else:
            if st is None:
                continue
            sell_qty = min(amt, st["qty"]) if st["qty"] > 0 else amt
            st["realized_pnl"] += (price - st["avg_cost"]) * sell_qty - fee
            st["sell_turnover"] += turn
            st["fees"] += fee
            st["trade_count"] += 1
            st["qty"] = max(0, st["qty"] - sell_qty)
            if st["qty"] == 0:
                denom = max(st["peak_cost"], st["buy_turnover"], 1.0)
                ret_pct = round(st["realized_pnl"] / denom * 100.0, 2)
                mae, mfe = _calc_mae_mfe(code, st["open_date"], d)
                roundtrips.append(
                    {
                        "code": code,
                        "name": name_map.get(code, ""),
                        "industry": industry_map.get(code, "未知"),
                        "open_date": st["open_date"],
                        "close_date": d,
                        "hold_days": _hold_days(st["open_date"], d),
                        "capital": round(denom, 2),
                        "pnl": round(st["realized_pnl"], 2),
                        "return_pct": ret_pct,
                        "mae_pct": mae if mae is not None else min(0.0, ret_pct),
                        "mfe_pct": mfe if mfe is not None else max(0.0, ret_pct),
                        "fees": round(st["fees"], 2),
                        "trade_count": st["trade_count"],
                        "is_open": False,
                    }
                )
                del open_state[code]

    # 期末尚未平仓的持仓回合，按末日收盘价计入未平仓回合
    last_date = dates[-1] if dates else ""
    last_pos_map = {r[0]: r for r in positions_by_date.get(last_date, ())} if last_date else {}
    for code, st in open_state.items():
        if st["qty"] <= 0:
            continue
        pos_row = last_pos_map.get(code)
        close_px = float(pos_row[3]) if pos_row else st["avg_cost"]
        total_pnl = st["realized_pnl"] + (close_px - st["avg_cost"]) * st["qty"]
        denom = max(st["peak_cost"], st["buy_turnover"], 1.0)
        ret_pct = round(total_pnl / denom * 100.0, 2)
        mae, mfe = _calc_mae_mfe(code, st["open_date"], last_date)
        roundtrips.append(
            {
                "code": code,
                "name": name_map.get(code, ""),
                "industry": industry_map.get(code, "未知"),
                "open_date": st["open_date"],
                "close_date": last_date,
                "hold_days": _hold_days(st["open_date"], last_date),
                "capital": round(denom, 2),
                "pnl": round(total_pnl, 2),
                "return_pct": ret_pct,
                "mae_pct": mae if mae is not None else min(0.0, ret_pct),
                "mfe_pct": mfe if mfe is not None else max(0.0, ret_pct),
                "fees": round(st["fees"], 2),
                "trade_count": st["trade_count"],
                "is_open": True,
            }
        )

    # 持有期分桶统计
    bucket_defs = [
        ("1-5天", 1, 5),
        ("6-15天", 6, 15),
        ("16-30天", 16, 30),
        ("31-60天", 31, 60),
        ("60天以上", 61, 10**9),
    ]
    buckets = []
    for label, lo, hi in bucket_defs:
        grp = [rt for rt in roundtrips if lo <= rt["hold_days"] <= hi]
        cnt = len(grp)
        wins = sum(1 for rt in grp if rt["pnl"] > 0)
        total_pnl = sum(rt["pnl"] for rt in grp)
        avg_ret = sum(rt["return_pct"] for rt in grp) / cnt if cnt else 0.0
        avg_mae = sum(rt["mae_pct"] for rt in grp) / cnt if cnt else 0.0
        avg_mfe = sum(rt["mfe_pct"] for rt in grp) / cnt if cnt else 0.0
        buckets.append(
            {
                "label": label,
                "count": cnt,
                "win_count": wins,
                "win_rate": round(wins / cnt * 100.0, 1) if cnt else 0.0,
                "total_pnl": round(total_pnl, 2),
                "avg_return_pct": round(avg_ret, 2),
                "avg_mae_pct": round(avg_mae, 2),
                "avg_mfe_pct": round(avg_mfe, 2),
            }
        )

    closed_cnt = sum(1 for rt in roundtrips if not rt["is_open"])
    win_rts = [rt for rt in roundtrips if rt["pnl"] > 0]
    loss_rts = [rt for rt in roundtrips if rt["pnl"] <= 0]
    avg_hold = round(sum(rt["hold_days"] for rt in roundtrips) / len(roundtrips), 1) if roundtrips else 0.0
    avg_win_hold = round(sum(rt["hold_days"] for rt in win_rts) / len(win_rts), 1) if win_rts else 0.0
    avg_loss_hold = round(sum(rt["hold_days"] for rt in loss_rts) / len(loss_rts), 1) if loss_rts else 0.0
    avg_win_ret = round(sum(rt["return_pct"] for rt in win_rts) / len(win_rts), 2) if win_rts else 0.0
    avg_loss_ret = round(sum(rt["return_pct"] for rt in loss_rts) / len(loss_rts), 2) if loss_rts else 0.0

    # 紧凑形式传给前端（避免 JSON 膨胀）
    compact_rts = [
        [
            rt["code"],
            rt["open_date"],
            rt["close_date"],
            rt["hold_days"],
            rt["capital"],
            rt["pnl"],
            rt["return_pct"],
            rt["mae_pct"],
            rt["mfe_pct"],
            1 if rt["is_open"] else 0,
        ]
        for rt in sorted(roundtrips, key=lambda x: x["pnl"], reverse=True)
    ]

    return {
        "total_count": len(roundtrips),
        "closed_count": closed_cnt,
        "open_count": len(roundtrips) - closed_cnt,
        "win_count": len(win_rts),
        "win_rate": round(len(win_rts) / len(roundtrips) * 100.0, 2) if roundtrips else 0.0,
        "avg_hold_days": avg_hold,
        "avg_win_hold_days": avg_win_hold,
        "avg_loss_hold_days": avg_loss_hold,
        "avg_win_return_pct": avg_win_ret,
        "avg_loss_return_pct": avg_loss_ret,
        "buckets": buckets,
        "items": compact_rts,
    }


def _parse_backtest_log_states(
    dates: Sequence[str],
    candidate_dirs: Sequence[Optional[str]],
) -> Dict[str, Any]:
    """解析同目录 backtest.log 中的每日牛熊模型、MA窗口、市场状态和动态仓位乘数。"""
    log_path = None
    for d in candidate_dirs:
        if d and os.path.isfile(os.path.join(d, "backtest.log")):
            log_path = os.path.join(d, "backtest.log")
            break
    if not log_path:
        return {"available": False}

    init_pos_state: Optional[str] = None
    init_mult: Optional[float] = None
    has_dyn_pos = False
    daily_ma: Dict[str, Tuple[int, str, str]] = {}  # date -> (ma_window, market_state, regime)
    switch_events: Dict[str, Tuple[float, str, float, float]] = {}  # date -> (mult, pos_state, regime_mult, dd_mult)

    try:
        with open(log_path, "r", encoding="utf-8", errors="ignore") as fp:
            for line in fp:
                if "MA牛熊识别:" in line:
                    m = _RE_MA_REGIME.search(line)
                    if m:
                        d_str, ma_w, m_state, regime = m.groups()
                        daily_ma[d_str] = (int(ma_w), m_state, regime)
                elif "策略初始化完成" in line:
                    m = _RE_INIT_DYN.search(line)
                    if m and m.group(4) == "True":
                        has_dyn_pos = True
                        init_pos_state = m.group(5)
                        init_mult = float(m.group(6))
                elif "动态仓位切换" in line:
                    m = _RE_DYN_SWITCH.search(line)
                    if m:
                        has_dyn_pos = True
                        d_str, mult_s, p_state, reg_m, dd_m = m.groups()
                        switch_events[d_str] = (float(mult_s), p_state, float(reg_m), float(dd_m))
    except Exception:
        return {"available": False}

    if not daily_ma and not switch_events:
        return {"available": False}

    # 按日期前向填充，得到每日完整状态序列
    regimes: List[Optional[str]] = []
    ma_windows: List[Optional[int]] = []
    market_states: List[Optional[str]] = []
    pos_states: List[Optional[str]] = []
    target_mults: List[Optional[float]] = []
    dd_mults: List[Optional[float]] = []

    cur_ma: Optional[int] = None
    cur_mstate: Optional[str] = None
    cur_regime: Optional[str] = None
    cur_pstate: Optional[str] = init_pos_state
    cur_mult: Optional[float] = init_mult if has_dyn_pos else 1.0
    cur_dd_mult: Optional[float] = 1.0

    for d in dates:
        if d in daily_ma:
            cur_ma, cur_mstate, cur_regime = daily_ma[d]
        if d in switch_events:
            cur_mult, cur_pstate, _, cur_dd_mult = switch_events[d]
        regimes.append(cur_regime)
        ma_windows.append(cur_ma)
        market_states.append(cur_mstate)
        pos_states.append(cur_pstate if has_dyn_pos else None)
        target_mults.append(round(cur_mult, 4) if cur_mult is not None else None)
        dd_mults.append(round(cur_dd_mult, 4) if has_dyn_pos and cur_dd_mult is not None else None)

    return {
        "available": True,
        "has_dynamic_pos": has_dyn_pos,
        "switch_count": len(switch_events),
        "regimes": regimes,
        "ma_windows": ma_windows,
        "market_states": market_states,
        "pos_states": pos_states,
        "target_mults": target_mults,
        "dd_mults": dd_mults,
    }


def _segment_perf_table(
    labels: Sequence[Optional[str]],
    daily_rets: Sequence[float],
    bench_daily_rets: Sequence[Optional[float]],
    pos_ratios: Sequence[float],
) -> List[Dict[str, Any]]:
    """按离散状态标签（如 bull/bear、仓位档位、MA窗口）统计分段绩效。"""
    groups: Dict[str, List[int]] = defaultdict(list)
    for i, lbl in enumerate(labels):
        if lbl is None or str(lbl) == "":
            continue
        groups[str(lbl)].append(i)

    total_n = max(1, len(labels))
    rows: List[Dict[str, Any]] = []
    for lbl, idxs in groups.items():
        n = len(idxs)
        s_rets = [daily_rets[i] for i in idxs]
        eq = 1.0
        peak = 1.0
        mdd = 0.0
        wins = 0
        for r in s_rets:
            if r > 0:
                wins += 1
            eq *= 1.0 + r
            if eq > peak:
                peak = eq
            dd = (eq - peak) / peak * 100.0
            if dd < mdd:
                mdd = dd
        cum_ret = (eq - 1.0) * 100.0
        years = n / 250.0
        ann_ret = (pow(eq, 1.0 / years) - 1.0) * 100.0 if years > 0 and eq > 0 else 0.0

        b_vals = [bench_daily_rets[i] for i in idxs if bench_daily_rets[i] is not None]
        if b_vals:
            beq = 1.0
            for br in b_vals:
                beq *= 1.0 + br
            b_cum = (beq - 1.0) * 100.0
            excess = cum_ret - b_cum
        else:
            b_cum = None
            excess = None

        avg_pos = sum(pos_ratios[i] for i in idxs) / n
        rows.append(
            {
                "label": lbl,
                "days": n,
                "days_pct": round(n / total_n * 100.0, 1),
                "cum_return_pct": round(cum_ret, 2),
                "ann_return_pct": round(ann_ret, 2),
                "bench_return_pct": round(b_cum, 2) if b_cum is not None else None,
                "excess_return_pct": round(excess, 2) if excess is not None else None,
                "win_rate_pct": round(wins / n * 100.0, 1),
                "max_dd_pct": round(mdd, 2),
                "avg_pos_pct": round(avg_pos, 1),
            }
        )
    rows.sort(key=lambda r: r["days"], reverse=True)
    return rows


def _compress_state_bands(dates: Sequence[str], labels: Sequence[Optional[str]]) -> List[Dict[str, Any]]:
    """将每日状态序列合并为连续区间带 [start, end, label]，供净值图背景色带使用。"""
    bands: List[Dict[str, Any]] = []
    if not dates or not labels:
        return bands
    cur_label = labels[0]
    start_d = dates[0]
    for i in range(1, len(dates)):
        if labels[i] != cur_label:
            if cur_label is not None:
                bands.append({"start": start_d, "end": dates[i - 1], "label": str(cur_label)})
            cur_label = labels[i]
            start_d = dates[i]
    if cur_label is not None:
        bands.append({"start": start_d, "end": dates[-1], "label": str(cur_label)})
    return bands


def _compute_timing_and_regime_attribution(
    dates: Sequence[str],
    daily_rets: Sequence[float],
    bench_daily_rets: Sequence[Optional[float]],
    pos_ratios: Sequence[float],
    actual_returns_pct: Sequence[Optional[float]],
    actual_max_dd_pct: float,
    candidate_dirs: Sequence[Optional[str]],
) -> Dict[str, Any]:
    """计算满仓对比择时归因 + 日志牛熊/市场状态/动态控仓分段归因。"""
    # 1. 假设每日恒定满仓（按昨日仓位占比反推股票组合纯收益）
    full_eq = 1.0
    full_peak = 1.0
    full_mdd = 0.0
    full_rets: List[float] = []
    full_returns_pct: List[float] = []
    timing_daily_diff: List[float] = []

    for i, r in enumerate(daily_rets):
        w_eff = (pos_ratios[i - 1] if i > 0 else pos_ratios[i]) / 100.0
        if w_eff >= 0.10:
            r_stock = max(-0.25, min(0.25, r / w_eff))
        else:
            r_stock = r
        full_rets.append(r_stock)
        full_eq *= 1.0 + r_stock
        if full_eq > full_peak:
            full_peak = full_eq
        dd = (full_eq - full_peak) / full_peak * 100.0
        if dd < full_mdd:
            full_mdd = dd
        full_returns_pct.append(round((full_eq - 1.0) * 100.0, 2))
        timing_daily_diff.append(r - r_stock)

    actual_final = float(actual_returns_pct[-1]) if actual_returns_pct and actual_returns_pct[-1] is not None else 0.0
    full_final = full_returns_pct[-1] if full_returns_pct else 0.0
    n_days = max(1, len(daily_rets))
    full_std = float(np.std(full_rets, ddof=1) * np.sqrt(250)) if len(full_rets) > 1 else 0.0
    full_ann = (pow(full_eq, 250.0 / n_days) - 1.0) if full_eq > 0 else 0.0
    full_sharpe = (full_ann - 0.04) / full_std if full_std > 1e-9 else 0.0

    # 解析 backtest.log 状态
    log_states = _parse_backtest_log_states(dates, candidate_dirs)

    regime_table: List[Dict[str, Any]] = []
    market_state_table: List[Dict[str, Any]] = []
    pos_state_table: List[Dict[str, Any]] = []
    ma_window_table: List[Dict[str, Any]] = []
    regime_bands: List[Dict[str, Any]] = []
    pos_state_bands: List[Dict[str, Any]] = []

    if log_states.get("available"):
        regime_table = _segment_perf_table(log_states["regimes"], daily_rets, bench_daily_rets, pos_ratios)
        market_state_table = _segment_perf_table(log_states["market_states"], daily_rets, bench_daily_rets, pos_ratios)
        ma_labels = [f"MA{w}" if w is not None else None for w in log_states["ma_windows"]]
        ma_window_table = _segment_perf_table(ma_labels, daily_rets, bench_daily_rets, pos_ratios)
        regime_bands = _compress_state_bands(dates, log_states["regimes"])
        if log_states.get("has_dynamic_pos"):
            pos_state_table = _segment_perf_table(log_states["pos_states"], daily_rets, bench_daily_rets, pos_ratios)
            pos_state_bands = _compress_state_bands(dates, log_states["pos_states"])

    return {
        "full_invested": {
            "returns_pct": full_returns_pct,
            "final_return_pct": round(full_final, 2),
            "actual_return_pct": round(actual_final, 2),
            "timing_return_delta_pct": round(actual_final - full_final, 2),
            "full_max_dd_pct": round(full_mdd, 2),
            "actual_max_dd_pct": round(actual_max_dd_pct, 2),
            "dd_improvement_pct": round(actual_max_dd_pct - full_mdd, 2),  # 正值代表回撤缩小
            "full_sharpe": round(full_sharpe, 3),
        },
        "log_available": bool(log_states.get("available")),
        "has_dynamic_pos": bool(log_states.get("has_dynamic_pos")),
        "switch_count": int(log_states.get("switch_count") or 0),
        "target_mults": log_states.get("target_mults") or [],
        "dd_mults": log_states.get("dd_mults") or [],
        "regime_table": regime_table,
        "market_state_table": market_state_table,
        "pos_state_table": pos_state_table,
        "ma_window_table": ma_window_table,
        "regime_bands": regime_bands,
        "pos_state_bands": pos_state_bands,
    }


def _load_industry_map(
    mdhub_root: Optional[Path],
    dates: Sequence[str],
    codes_needed: set,
) -> Tuple[Dict[str, str], Dict[str, float]]:
    """加载申万一级行业映射（code -> sw_l1_name）及沪深300成分行业基准参考权重。"""
    if not mdhub_root or not codes_needed:
        return {}, {}
    ind_root = mdhub_root / "industry" / "sw" / "daily"
    if not ind_root.is_dir():
        return {}, {}

    code_to_ind: Dict[str, str] = {}
    bench_ind_weights: Dict[str, float] = {}

    # 1. 从 000300.XSHG 抽样月度快照（最多 ~36 个极小 parquet，耗时 < 50ms）覆盖历史调入调出成分
    csi_dir = ind_root / "000300.XSHG"
    if csi_dir.is_dir():
        all_files = sorted(csi_dir.glob("*.parquet"))
        if all_files:
            start_d = dates[0] if dates else "2020-01-01"
            end_d = dates[-1] if dates else "2099-12-31"
            in_range = [p for p in all_files if start_d <= p.stem <= end_d]
            if not in_range:
                in_range = [all_files[-1]]
            # 每月取一个快照 + 首尾
            picked_by_ym: Dict[str, Path] = {}
            for p in in_range:
                picked_by_ym[p.stem[:7]] = p
            sampled = sorted(set([in_range[0], in_range[-1], *picked_by_ym.values()]))
            for p in reversed(sampled):  # 最新优先
                try:
                    idf = pd.read_parquet(p, columns=["instrument", "sw_l1_name"])
                    for code, ind in zip(idf["instrument"], idf["sw_l1_name"]):
                        c_s = str(code).strip()
                        i_s = str(ind).strip() if pd.notna(ind) else ""
                        if c_s and i_s and c_s not in code_to_ind:
                            code_to_ind[c_s] = i_s
                except Exception:
                    continue

            # 计算基准沪深300行业分布（用最后一个区间内快照按流通市值或成分数加权）
            latest_csi = in_range[-1]
            try:
                idf = pd.read_parquet(latest_csi, columns=["instrument", "sw_l1_name"])
                val_path = mdhub_root / "valuation" / f"{latest_csi.stem}.parquet"
                if val_path.is_file():
                    vdf = pd.read_parquet(val_path, columns=["code", "circulating_market_cap"])
                    merged = idf.merge(vdf, left_on="instrument", right_on="code", how="left")
                    merged["w"] = pd.to_numeric(merged["circulating_market_cap"], errors="coerce").fillna(0.0)
                    tot_w = float(merged["w"].sum())
                    if tot_w > 0:
                        grp = merged.groupby("sw_l1_name")["w"].sum()
                        bench_ind_weights = {str(k): round(float(v) / tot_w * 100.0, 2) for k, v in grp.items() if pd.notna(k)}
                if not bench_ind_weights:
                    counts = idf["sw_l1_name"].dropna().value_counts()
                    tot_c = float(counts.sum())
                    if tot_c > 0:
                        bench_ind_weights = {str(k): round(float(v) / tot_c * 100.0, 2) for k, v in counts.items()}
            except Exception:
                pass

    # 2. 对仍未命中的标的，兜底扫描 CYKC500 / KC200 最新快照
    missing = codes_needed - set(code_to_ind.keys())
    if missing:
        for sub_name in ("CYKC500", "KC200"):
            sub_dir = ind_root / sub_name
            if not sub_dir.is_dir() or not missing:
                continue
            files = sorted(sub_dir.glob("*.parquet"))
            if not files:
                continue
            for p in (files[-1], files[0]):
                try:
                    idf = pd.read_parquet(p, columns=["instrument", "sw_l1_name"])
                    for code, ind in zip(idf["instrument"], idf["sw_l1_name"]):
                        c_s = str(code).strip()
                        i_s = str(ind).strip() if pd.notna(ind) else ""
                        if c_s in missing and i_s:
                            code_to_ind[c_s] = i_s
                    missing = codes_needed - set(code_to_ind.keys())
                except Exception:
                    continue

    return code_to_ind, bench_ind_weights


def _compute_industry_and_style_attribution(
    mdhub_root: Optional[Path],
    dates: Sequence[str],
    positions_by_date: Dict[str, List[List[Any]]],
    daily_total_map: Dict[str, float],
    daily_stock_pnl: Dict[str, Dict[str, float]],
    codes_seen: set,
) -> Tuple[Dict[str, str], Dict[str, Any]]:
    """计算申万一级行业归因（盈亏/权重/超低配/权重演变）与市值/PE/PB 风格暴露。"""
    industry_map, bench_ind_weights = _load_industry_map(mdhub_root, dates, codes_seen)

    # 行业累计盈亏与每日权重
    ind_pnl: Dict[str, float] = defaultdict(float)
    ind_weight_sum: Dict[str, float] = defaultdict(float)
    ind_eq_weight_sum: Dict[str, float] = defaultdict(float)
    ind_max_weight: Dict[str, float] = defaultdict(float)
    ind_days: Dict[str, int] = defaultdict(int)
    daily_ind_weights: Dict[str, Dict[str, float]] = {}

    pos_day_count = 0
    for d in dates:
        day_pnl = daily_stock_pnl.get(d, {})
        for code, val in day_pnl.items():
            ind_pnl[industry_map.get(code, "其他/未分类")] += val

        rows = positions_by_date.get(d)
        tv = daily_total_map.get(d) or 0.0
        if rows and tv > 0:
            pos_day_count += 1
            pv_day = sum(float(r[4] or 0.0) for r in rows)
            w_by_ind: Dict[str, float] = defaultdict(float)
            eq_w_by_ind: Dict[str, float] = defaultdict(float)
            for r in rows:
                mv_i = float(r[4] or 0.0)
                ind_name = industry_map.get(r[0], "其他/未分类")
                w_by_ind[ind_name] += mv_i / tv * 100.0
                if pv_day > 0:
                    eq_w_by_ind[ind_name] += mv_i / pv_day * 100.0
            daily_ind_weights[d] = dict(w_by_ind)
            for ind, w in w_by_ind.items():
                ind_weight_sum[ind] += w
                ind_eq_weight_sum[ind] += eq_w_by_ind.get(ind, 0.0)
                if w > ind_max_weight[ind]:
                    ind_max_weight[ind] = w
                ind_days[ind] += 1

    industry_summary = []
    if industry_map:
        all_inds = set(ind_pnl.keys()) | set(ind_weight_sum.keys())
        for ind in all_inds:
            avg_w = ind_weight_sum[ind] / max(1, pos_day_count)
            eq_avg_w = ind_eq_weight_sum[ind] / max(1, pos_day_count)
            bench_w = bench_ind_weights.get(ind, 0.0)
            industry_summary.append(
                {
                    "industry": ind,
                    "pnl": round(ind_pnl[ind], 2),
                    "avg_weight_pct": round(avg_w, 2),
                    "equity_weight_pct": round(eq_avg_w, 2),
                    "bench_weight_pct": round(bench_w, 2),
                    "active_weight_pct": round(eq_avg_w - bench_w, 2),
                    "max_weight_pct": round(ind_max_weight[ind], 2),
                    "holding_days": ind_days[ind],
                }
            )
        industry_summary.sort(key=lambda item: item["pnl"], reverse=True)

    # 行业权重时间序列（每5个交易日采样，保留平均权重 Top 8 行业 + 其他）
    ind_ts: Dict[str, Any] = {"dates": [], "series": []}
    if industry_summary and daily_ind_weights:
        top8 = [item["industry"] for item in sorted(industry_summary, key=lambda x: x["avg_weight_pct"], reverse=True)[:8]]
        top8_set = set(top8)
        sample_idxs = sorted(set(list(range(0, len(dates), 5)) + ([len(dates) - 1] if dates else [])))
        ts_dates = [dates[i] for i in sample_idxs if dates[i] in daily_ind_weights]
        series_map: Dict[str, List[float]] = {ind: [] for ind in top8}
        series_map["其他"] = []
        for d in ts_dates:
            w_map = daily_ind_weights[d]
            other = 0.0
            for ind in top8:
                series_map[ind].append(round(w_map.get(ind, 0.0), 2))
            for ind, w in w_map.items():
                if ind not in top8_set:
                    other += w
            series_map["其他"].append(round(other, 2))
        ind_ts = {
            "dates": ts_dates,
            "series": [{"name": k, "values": v} for k, v in series_map.items() if any(x > 0 for x in v)],
        }

    # 市值 & PE / PB 风格暴露（从 valuation/*.parquet 周频抽样，耗时 < 0.3s）
    style_data: Dict[str, Any] = {"available": False}
    val_dir = (mdhub_root / "valuation") if mdhub_root else None
    idx_dir = (mdhub_root / "index_stocks" / "000300.XSHG") if mdhub_root else None
    if val_dir and val_dir.is_dir() and positions_by_date:
        sample_idxs = sorted(set(list(range(0, len(dates), 5)) + ([len(dates) - 1] if dates else [])))
        s_dates: List[str] = []
        port_mcap: List[Optional[float]] = []
        bench_mcap: List[Optional[float]] = []
        port_mcap_pctile: List[Optional[float]] = []
        port_pe: List[Optional[float]] = []
        bench_pe: List[Optional[float]] = []
        port_pb: List[Optional[float]] = []
        bench_pb: List[Optional[float]] = []

        for idx in sample_idxs:
            d = dates[idx]
            rows = positions_by_date.get(d)
            vpath = val_dir / f"{d}.parquet"
            if not rows or not vpath.is_file():
                continue
            try:
                vdf = pd.read_parquet(vpath, columns=["code", "circulating_market_cap", "pe_ratio", "pb_ratio"])
                vdf = vdf.drop_duplicates("code").set_index("code")
                # 沪深300成分作为可比基准
                bench_codes = None
                if idx_dir and (idx_dir / f"{d}.txt").is_file():
                    bench_codes = [c.strip() for c in (idx_dir / f"{d}.txt").read_text().splitlines() if c.strip()]
                b_sub = vdf.loc[vdf.index.intersection(bench_codes)] if bench_codes else vdf

                w_mcap_num = w_mcap_den = 0.0
                w_pe_num = w_pe_den = 0.0
                w_pb_num = w_pb_den = 0.0
                w_pct_num = w_pct_den = 0.0

                b_mcaps = pd.to_numeric(b_sub["circulating_market_cap"], errors="coerce").dropna().sort_values()
                b_mcaps_arr = b_mcaps.to_numpy()
                for r in rows:
                    c = r[0]
                    mv = float(r[4] or 0.0)
                    if mv <= 0 or c not in vdf.index:
                        continue
                    vrow = vdf.loc[c]
                    mc = _sf(vrow["circulating_market_cap"])
                    pe = _sf(vrow["pe_ratio"])
                    pb = _sf(vrow["pb_ratio"])
                    if mc is not None and mc > 0:
                        w_mcap_num += mv * mc
                        w_mcap_den += mv
                        if len(b_mcaps_arr) > 0:
                            rank_pct = float(np.searchsorted(b_mcaps_arr, mc, side="right")) / len(b_mcaps_arr) * 100.0
                            w_pct_num += mv * rank_pct
                            w_pct_den += mv
                    if pe is not None and 0 < pe < 300:
                        w_pe_num += mv * pe
                        w_pe_den += mv
                    if pb is not None and 0 < pb < 50:
                        w_pb_num += mv * pb
                        w_pb_den += mv

                if w_mcap_den <= 0:
                    continue
                b_pe_clean = pd.to_numeric(b_sub["pe_ratio"], errors="coerce")
                b_pe_clean = b_pe_clean[(b_pe_clean > 0) & (b_pe_clean < 300)].dropna()
                b_pb_clean = pd.to_numeric(b_sub["pb_ratio"], errors="coerce")
                b_pb_clean = b_pb_clean[(b_pb_clean > 0) & (b_pb_clean < 50)].dropna()

                s_dates.append(d)
                port_mcap.append(round(w_mcap_num / w_mcap_den, 1))
                bench_mcap.append(round(float(b_mcaps.median()), 1) if len(b_mcaps) else None)
                port_mcap_pctile.append(round(w_pct_num / w_pct_den, 1) if w_pct_den > 0 else None)
                port_pe.append(round(w_pe_num / w_pe_den, 2) if w_pe_den > 0 else None)
                bench_pe.append(round(float(b_pe_clean.median()), 2) if len(b_pe_clean) else None)
                port_pb.append(round(w_pb_num / w_pb_den, 2) if w_pb_den > 0 else None)
                bench_pb.append(round(float(b_pb_clean.median()), 2) if len(b_pb_clean) else None)
            except Exception:
                continue

        if s_dates:
            def _avg(arr: Sequence[Optional[float]]) -> Optional[float]:
                clean = [x for x in arr if x is not None]
                return round(sum(clean) / len(clean), 2) if clean else None

            style_data = {
                "available": True,
                "dates": s_dates,
                "port_mcap": port_mcap,
                "bench_mcap": bench_mcap,
                "port_mcap_pctile": port_mcap_pctile,
                "port_pe": port_pe,
                "bench_pe": bench_pe,
                "port_pb": port_pb,
                "bench_pb": bench_pb,
                "summary": {
                    "avg_port_mcap": _avg(port_mcap),
                    "avg_bench_mcap": _avg(bench_mcap),
                    "avg_mcap_pctile": _avg(port_mcap_pctile),
                    "avg_port_pe": _avg(port_pe),
                    "avg_bench_pe": _avg(bench_pe),
                    "avg_port_pb": _avg(port_pb),
                    "avg_bench_pb": _avg(bench_pb),
                },
            }

    return industry_map, {
        "industry_available": bool(industry_summary),
        "industry_summary": industry_summary,
        "industry_timeseries": ind_ts,
        "style": style_data,
    }


def _compute_execution_and_cash_drag(
    mdhub_root: Optional[Path],
    dates: Sequence[str],
    norm_trades: Sequence[Dict[str, Any]],
    positions_by_date: Dict[str, List[List[Any]]],
    pos_ratios: Sequence[float],
    cash_vals: Sequence[Optional[float]],
    total_vals: Sequence[Optional[float]],
    daily_rets: Sequence[float],
    target_mults: Sequence[Optional[float]],
    has_dynamic_pos: bool,
) -> Dict[str, Any]:
    """计算盘中时点执行质量（成交价 vs 当日收盘价）与主动/被动现金拖累。"""
    # 1. 构建 (date, code) -> 当日收盘价（优先 daily_positions，卖出清仓股补充查 mdhub price/daily）
    close_map: Dict[Tuple[str, str], float] = {}
    for d, rows in positions_by_date.items():
        for r in rows:
            close_map[(d, r[0])] = float(r[3] or 0.0)

    missing_by_date: Dict[str, set] = defaultdict(set)
    for tr in norm_trades:
        key = (tr["date"], tr["code"])
        if key not in close_map:
            missing_by_date[tr["date"]].add(tr["code"])

    if mdhub_root and missing_by_date:
        daily_dir = mdhub_root / "price" / "daily"
        if daily_dir.is_dir():
            import pyarrow.parquet as pq

            for d, codes in missing_by_date.items():
                p = daily_dir / f"{d}.parquet"
                if not p.is_file():
                    continue
                try:
                    tbl = pq.read_table(p, columns=["code", "close"])
                    c_col = tbl["code"].to_pylist()
                    cl_col = tbl["close"].to_pylist()
                    for c, cl in zip(c_col, cl_col):
                        if c in codes:
                            val = _sf(cl)
                            if val and val > 0:
                                close_map[(d, str(c))] = val
                except Exception:
                    continue

    # 2. 按交易时点（HH:MM）和方向汇总日内执行效果
    # 对买入：(close - exec) / exec > 0 代表买后上涨（正即时浮盈）
    # 对卖出：(exec - close) / exec > 0 代表卖后下跌（成功躲跌）
    slot_stats: Dict[Tuple[str, int], Dict[str, Any]] = {}
    for tr in norm_trades:
        t_hhmm = tr["time"][:5] if len(tr["time"]) >= 5 else "其他"
        side = tr["side"]
        key = (t_hhmm, side)
        st = slot_stats.setdefault(
            key,
            {
                "slot": t_hhmm,
                "side": "买入" if side > 0 else "卖出",
                "count": 0,
                "matched_close": 0,
                "turnover": 0.0,
                "fees": 0.0,
                "weighted_edge_num": 0.0,
                "weighted_edge_den": 0.0,
                "intraday_pnl": 0.0,
                "favorable_count": 0,
            },
        )
        st["count"] += 1
        st["turnover"] += float(tr["turnover"])
        st["fees"] += float(tr["fee"])
        cl = close_map.get((tr["date"], tr["code"]))
        px = float(tr["price"])
        if cl and cl > 0 and px > 0:
            edge = ((cl - px) / px) if side > 0 else ((px - cl) / px)
            pnl_edge = (cl - px) * tr["amount"] if side > 0 else (px - cl) * tr["amount"]
            st["matched_close"] += 1
            st["weighted_edge_num"] += edge * tr["turnover"]
            st["weighted_edge_den"] += tr["turnover"]
            st["intraday_pnl"] += pnl_edge
            if edge > 0:
                st["favorable_count"] += 1

    slots_out = []
    for (_, side), st in sorted(slot_stats.items(), key=lambda kv: (-kv[1]["turnover"])):
        avg_bps = (st["weighted_edge_num"] / st["weighted_edge_den"] * 10000.0) if st["weighted_edge_den"] > 0 else None
        fav_rate = (st["favorable_count"] / st["matched_close"] * 100.0) if st["matched_close"] > 0 else None
        slots_out.append(
            {
                "slot": st["slot"],
                "side": st["side"],
                "count": st["count"],
                "turnover": round(st["turnover"], 2),
                "fees": round(st["fees"], 2),
                "avg_edge_bps": round(avg_bps, 1) if avg_bps is not None else None,
                "intraday_pnl": round(st["intraday_pnl"], 2),
                "favorable_rate_pct": round(fav_rate, 1) if fav_rate is not None else None,
            }
        )

    # 3. 现金拖累拆解（主动控仓预留 vs 被动碎股/摩擦闲置）
    n = len(dates)
    active_cash_pcts: List[float] = []
    passive_cash_pcts: List[float] = []
    total_cash_pcts: List[float] = []
    est_drag_daily_sum = 0.0
    passive_drag_daily_sum = 0.0

    for i in range(n):
        tv = float(total_vals[i]) if total_vals[i] is not None else 0.0
        cash = float(cash_vals[i]) if cash_vals[i] is not None else 0.0
        total_cash_pct = max(0.0, (cash / tv * 100.0) if tv > 0 else (100.0 - pos_ratios[i]))
        t_mult = target_mults[i] if (has_dynamic_pos and i < len(target_mults) and target_mults[i] is not None) else 1.0
        active_target_cash = max(0.0, (1.0 - float(t_mult)) * 100.0)
        active_cash = min(total_cash_pct, active_target_cash)
        passive_cash = max(0.0, total_cash_pct - active_cash)
        total_cash_pcts.append(round(total_cash_pct, 2))
        active_cash_pcts.append(round(active_cash, 2))
        passive_cash_pcts.append(round(passive_cash, 2))

        # 用当日股票组合收益率估算现金闲置机会成本
        w_prev = (pos_ratios[i - 1] if i > 0 else pos_ratios[i]) / 100.0
        if w_prev >= 0.10:
            r_stock = max(-0.25, min(0.25, daily_rets[i] / w_prev))
            est_drag_daily_sum += (total_cash_pct / 100.0) * r_stock
            passive_drag_daily_sum += (passive_cash / 100.0) * r_stock

    avg_total_cash = round(sum(total_cash_pcts) / n, 2) if n else 0.0
    avg_active_cash = round(sum(active_cash_pcts) / n, 2) if n else 0.0
    avg_passive_cash = round(sum(passive_cash_pcts) / n, 2) if n else 0.0
    years = n / 250.0 if n else 1.0
    avg_tv = sum(float(v) for v in total_vals if v is not None) / max(1, n)
    tot_turn = sum(float(t["turnover"]) for t in norm_trades)
    ann_turnover = round((tot_turn / avg_tv) / years, 2) if avg_tv > 0 and years > 0 else 0.0

    return {
        "slots": slots_out,
        "cash_drag": {
            "avg_total_cash_pct": avg_total_cash,
            "avg_active_cash_pct": avg_active_cash,
            "avg_passive_cash_pct": avg_passive_cash,
            "est_total_cash_drag_ann_pct": round((est_drag_daily_sum / years) * 100.0, 2) if years > 0 else 0.0,
            "est_passive_cash_drag_ann_pct": round((passive_drag_daily_sum / years) * 100.0, 2) if years > 0 else 0.0,
            "annualized_turnover": ann_turnover,
            "active_cash_series": active_cash_pcts,
            "passive_cash_series": passive_cash_pcts,
        },
    }


def compute_all_attributions(
    *,
    dates: Sequence[str],
    total_vals: Sequence[Optional[float]],
    cash_vals: Sequence[Optional[float]],
    pos_ratios: Sequence[float],
    daily_rets: Sequence[float],
    bench_daily_rets: Sequence[Optional[float]],
    actual_returns_pct: Sequence[Optional[float]],
    actual_max_dd_pct: float,
    base_total_value: float,
    norm_trades: Sequence[Dict[str, Any]],
    events: Sequence[Dict[str, Any]],
    positions_by_date: Dict[str, List[List[Any]]],
    daily_total_map: Dict[str, float],
    name_map: Dict[str, str],
    codes_seen: set,
    candidate_dirs: Sequence[Optional[str]],
    run_manifest: Dict[str, Any],
) -> Tuple[Dict[str, str], Dict[str, Any]]:
    """统一计算 5 个维度的深度归因数据包。"""
    mdhub_root = _resolve_mdhub_root(run_manifest)

    # 精确每日个股 PnL（支撑集中度、Ex-Top-N、行业累计盈亏）
    daily_stock_pnl, total_stock_pnl = _compute_daily_stock_pnl(
        dates, positions_by_date, norm_trades, events
    )

    # 维度 4：行业与风格（同时返回 industry_map 供其他维度复用）
    industry_map, industry_style = _compute_industry_and_style_attribution(
        mdhub_root, dates, positions_by_date, daily_total_map, daily_stock_pnl, codes_seen
    )

    # 维度 1：集中度、Ex-Top-N、完整持仓回合
    concentration = _compute_concentration_and_ex_top(
        dates, total_vals, base_total_value, daily_stock_pnl, total_stock_pnl, name_map
    )
    roundtrips = _compute_roundtrips(dates, norm_trades, positions_by_date, name_map, industry_map)

    # 维度 3：择时、满仓对比与日志状态分段归因
    timing_regime = _compute_timing_and_regime_attribution(
        dates,
        daily_rets,
        bench_daily_rets,
        pos_ratios,
        actual_returns_pct,
        actual_max_dd_pct,
        candidate_dirs,
    )

    # 维度 5：执行微观结构与资金拖累
    execution = _compute_execution_and_cash_drag(
        mdhub_root,
        dates,
        norm_trades,
        positions_by_date,
        pos_ratios,
        cash_vals,
        total_vals,
        daily_rets,
        timing_regime.get("target_mults") or [],
        bool(timing_regime.get("has_dynamic_pos")),
    )

    return industry_map, {
        "concentration": concentration,
        "roundtrips": roundtrips,
        "timing_regime": timing_regime,
        "industry_style": industry_style,
        "execution": execution,
    }
