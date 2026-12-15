"""交互式回测 HTML 报告生成器。

提供单文件、数据驱动的量化回测分析工作台：
- 紧凑 JSON 数据注入 + 前端按需渲染（大幅减小 DOM 体积、消除卡顿）
- 双端时间窗口、区间收益额与收益率、原始资产与对数坐标、回撤定位、仓位与成交联动
- 年度/月度复利收益分析 + 原生零依赖交互式日收益日历
- 五维深度归因工作台：
  1) 个股归因、帕累托集中度 & Ex-Top-N 剔除极值检验
  2) 任意区间与 Top 5 回撤精确个股/行业/Beta-Alpha 归因
  3) 完整持仓回合（Round-trip + MAE/MFE）与交互式滑点压力测试
  4) 牛熊模型 & 动态控仓择时归因（假设恒定满仓对比 + 分段绩效）
  5) 申万一级行业归因（含超低配与权重演变）& 市值/PE/PB 风格暴露
  6) 盘中执行时点微观结构 & 主动/被动现金拖累（Cash Drag）
- 每日复盘工作台、单标的全周期追踪抽屉、全量明细浏览器与 CSV 导出
"""

from __future__ import annotations

import html as html_lib
import json
import math
import os
from datetime import datetime
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd

from .attribution import compute_all_attributions


PLOTLY_CDN_URL = "https://cdn.plot.ly/plotly-3.3.0.min.js"
PLOTLY_CDN_INTEGRITY = "sha256-bO3dS6yCpk9aK4gUpNELtCiDeSYvGYnK7jFI58NQnHI="


def _safe_float(value: Any, digits: Optional[int] = None) -> Optional[float]:
    if value is None:
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num):
        return None
    if digits is not None:
        return round(num, digits)
    return num


def _safe_int(value: Any, default: int = 0) -> int:
    num = _safe_float(value)
    if num is None:
        return default
    return int(round(num))


def _safe_json_for_script(payload: Any) -> str:
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return (
        raw.replace("</", "<\\/")
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )


def _format_ts(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, pd.Timestamp):
        if pd.isna(value):
            return ""
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    try:
        ts = pd.to_datetime(value, errors="coerce")
        if pd.notna(ts):
            return ts.strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        pass
    return str(value)


def _normalize_date_str(value: Any) -> str:
    if value is None:
        return ""
    try:
        ts = pd.to_datetime(value, errors="coerce")
        if pd.notna(ts):
            return ts.strftime("%Y-%m-%d")
    except Exception:
        pass
    text = str(value).strip()
    return text[:10] if len(text) >= 10 else text


def _collect_name_map(
    results: Dict[str, Any],
    trades: Sequence[Any],
    events: Sequence[Dict[str, Any]],
    candidate_dirs: Sequence[Optional[str]],
    codes_needed: Optional[set] = None,
) -> Dict[str, str]:
    """按优先级收集标的代码到中文名称的映射。"""
    name_map: Dict[str, str] = {}

    def _put(code: Any, name: Any) -> None:
        if code is None or name is None:
            return
        code_str = str(code).strip()
        name_str = str(name).strip()
        if not code_str or not name_str or name_str.lower() == "nan":
            return
        if code_str not in name_map:
            name_map[code_str] = name_str

    for directory in candidate_dirs:
        if not directory or not os.path.isdir(directory):
            continue
        for fname in ("instrument_pnl.csv", "open_counts.csv"):
            fpath = os.path.join(directory, fname)
            if not os.path.isfile(fpath):
                continue
            try:
                cdf = pd.read_csv(fpath, encoding="utf-8-sig")
                code_col = next((c for c in ("标的", "code", "security") if c in cdf.columns), None)
                name_col = next((c for c in ("名称", "name", "display_name") if c in cdf.columns), None)
                if code_col and name_col:
                    for c, n in zip(cdf[code_col], cdf[name_col]):
                        if pd.notna(c) and pd.notna(n):
                            _put(c, n)
            except Exception:
                continue

    dp = results.get("daily_positions")
    if dp is not None and not getattr(dp, "empty", True):
        code_col = next((c for c in ("security", "标的", "code") if c in dp.columns), None)
        name_col = next((c for c in ("name", "名称", "display_name") if c in dp.columns), None)
        if code_col and name_col:
            for c, n in zip(dp[code_col], dp[name_col]):
                if pd.notna(c) and pd.notna(n):
                    _put(c, n)

    for e in events or []:
        if isinstance(e, dict):
            _put(e.get("code") or e.get("security"), e.get("name") or e.get("名称"))

    for t in trades or []:
        if isinstance(t, dict):
            _put(
                t.get("security") or t.get("标的") or t.get("code"),
                t.get("name") or t.get("名称"),
            )
        else:
            _put(getattr(t, "security", None), getattr(t, "name", None))

    missing = (codes_needed - set(name_map.keys())) if codes_needed else set()
    if missing:
        try:
            from ..data import api as data_api

            provider = getattr(data_api, "_provider", None)
            if provider is not None and callable(getattr(provider, "get_all_securities", None)):
                for sec_type in ("stock", "etf", "fund", "lof", "index"):
                    if not missing:
                        break
                    try:
                        sec_df = provider.get_all_securities(types=sec_type)
                        if sec_df is None or sec_df.empty:
                            continue
                        overlap = missing & set(sec_df.index)
                        for code in overlap:
                            row = sec_df.loc[code]
                            nm = row.get("display_name") if "display_name" in sec_df.columns else None
                            if not nm and "name" in sec_df.columns:
                                nm = row.get("name")
                            _put(code, nm)
                        missing = codes_needed - set(name_map.keys())
                    except Exception:
                        continue
        except Exception:
            pass

    return name_map


def _load_run_manifest(candidate_dirs: Sequence[Optional[str]]) -> Dict[str, Any]:
    for directory in candidate_dirs:
        if not directory or not os.path.isdir(directory):
            continue
        path = os.path.join(directory, "run_manifest.json")
        if os.path.isfile(path):
            try:
                with open(path, "r", encoding="utf-8") as fp:
                    data = json.load(fp)
                if isinstance(data, dict):
                    return data
            except Exception:
                continue
    return {}


def _compute_top_drawdowns(
    dates: Sequence[str],
    values: Sequence[Optional[float]],
    top_n: int = 5,
) -> List[Dict[str, Any]]:
    """计算互不重叠的 Top N 最大回撤区间（峰 -> 谷 -> 创新高恢复日）。"""
    clean_vals = [float(v) if v is not None and math.isfinite(v) else np.nan for v in values]
    if not clean_vals:
        return []

    raw_intervals: List[Tuple[int, int, Optional[int], float, float, float]] = []
    peak_idx = 0
    peak_val = clean_vals[0]
    min_dd = 0.0
    min_idx = 0

    for i, v in enumerate(clean_vals):
        if not math.isfinite(v):
            continue
        if not math.isfinite(peak_val) or peak_val <= 0:
            peak_val = v
            peak_idx = i
            min_dd = 0.0
            min_idx = i
            continue
        if v >= peak_val - 1e-9:
            if min_dd < 0:
                raw_intervals.append((peak_idx, min_idx, i, min_dd, peak_val, clean_vals[min_idx]))
            peak_val = v
            peak_idx = i
            min_dd = 0.0
            min_idx = i
        else:
            dd_i = (v - peak_val) / peak_val
            if dd_i < min_dd:
                min_dd = dd_i
                min_idx = i

    if min_dd < 0:
        raw_intervals.append((peak_idx, min_idx, None, min_dd, peak_val, clean_vals[min_idx]))

    raw_intervals.sort(key=lambda item: item[3])
    out: List[Dict[str, Any]] = []
    for rank, (p_idx, t_idx, r_idx, ddv, p_val, t_val) in enumerate(raw_intervals[:top_n], start=1):
        out.append(
            {
                "rank": rank,
                "start": dates[p_idx],
                "end": dates[t_idx],
                "recovery": dates[r_idx] if r_idx is not None else None,
                "dd_pct": round(ddv * 100.0, 2),
                "peak_value": round(p_val, 2),
                "trough_value": round(t_val, 2),
                "fall_days": int(t_idx - p_idx),
                "recovery_days": int(r_idx - t_idx) if r_idx is not None else None,
                "start_idx": p_idx,
                "end_idx": t_idx,
            }
        )
    return out


def _normalize_trades(trades: Sequence[Any]) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for idx, t in enumerate(trades or []):
        if isinstance(t, dict):
            ts_raw = t.get("time") if "time" in t else t.get("时间")
            code = t.get("security") or t.get("标的") or t.get("code") or ""
            amt = _safe_float(t.get("amount") if "amount" in t else t.get("数量")) or 0.0
            price = _safe_float(t.get("price") if "price" in t else t.get("价格")) or 0.0
            commission = _safe_float(t.get("commission") if "commission" in t else t.get("手续费")) or 0.0
            tax = _safe_float(t.get("tax") if "tax" in t else t.get("印花税")) or 0.0
            turnover = _safe_float(t.get("turnover") if "turnover" in t else t.get("金额"))
            cost = _safe_float(t.get("cost") if "cost" in t else t.get("总费用"))
            direction = t.get("direction") or t.get("方向")
        else:
            ts_raw = getattr(t, "time", None)
            code = getattr(t, "security", "") or ""
            amt = _safe_float(getattr(t, "amount", 0)) or 0.0
            price = _safe_float(getattr(t, "price", 0)) or 0.0
            commission = _safe_float(getattr(t, "commission", 0)) or 0.0
            tax = _safe_float(getattr(t, "tax", 0)) or 0.0
            turnover = _safe_float(getattr(t, "turnover", None))
            cost = _safe_float(getattr(t, "cost", None))
            direction = getattr(t, "direction", None)

        ts_str = _format_ts(ts_raw)
        date_str = _normalize_date_str(ts_raw)
        code_str = str(code).strip()
        if not code_str:
            continue
        side = 1 if amt > 0 else (-1 if amt < 0 else (1 if direction == "买入" else -1))
        abs_amt = int(round(abs(amt)))
        if turnover is None:
            turnover = price * abs_amt
        if cost is None:
            cost = commission + tax
        rows.append(
            {
                "idx": idx,
                "ts": ts_str,
                "date": date_str,
                "time": ts_str[11:19] if len(ts_str) >= 19 else ts_str,
                "code": code_str,
                "side": side,
                "signed_amount": side * abs_amt,
                "amount": abs_amt,
                "price": round(price, 4),
                "turnover": round(turnover, 2),
                "commission": round(commission, 2),
                "tax": round(tax, 2),
                "fee": round(cost, 2),
            }
        )
    rows.sort(key=lambda r: (r["ts"], r["idx"]))
    return rows


def _compute_instrument_attribution(
    norm_trades: Sequence[Dict[str, Any]],
    events: Sequence[Dict[str, Any]],
    positions_by_date: Dict[str, List[List[Any]]],
    daily_total_map: Dict[str, float],
    name_map: Dict[str, str],
    industry_map: Dict[str, str],
) -> List[Dict[str, Any]]:
    """计算按标的聚合的已实现盈亏、期末浮盈、买卖次数、胜率、成交额、费用、持有天数与行业。"""
    state: Dict[str, Dict[str, Any]] = {}

    def _st(code: str) -> Dict[str, Any]:
        if code not in state:
            state[code] = {
                "code": code,
                "qty": 0,
                "avg_cost": 0.0,
                "realized": 0.0,
                "buy_count": 0,
                "sell_count": 0,
                "win_count": 0,
                "loss_count": 0,
                "turnover": 0.0,
                "fees": 0.0,
                "holding_days": 0,
                "max_weight_pct": 0.0,
                "last_floating_pnl": 0.0,
            }
        return state[code]

    timeline: List[Tuple[str, int, str, Dict[str, Any]]] = []
    for i, tr in enumerate(norm_trades):
        timeline.append((tr["ts"], i, "trade", tr))
    for j, ev in enumerate(events or []):
        if isinstance(ev, dict):
            ts_str = _format_ts(ev.get("strategy_time") or ev.get("event_date"))
            if ts_str:
                timeline.append((ts_str, j, "event", ev))
    timeline.sort(key=lambda item: (item[0], 0 if item[2] == "event" else 1, item[1]))

    for _, _, kind, item in timeline:
        if kind == "trade":
            code = item["code"]
            s = _st(code)
            amt = int(item["signed_amount"])
            price = float(item["price"])
            fee = float(item["fee"])
            turnover = float(item["turnover"])
            s["turnover"] += turnover
            s["fees"] += fee
            if amt > 0:
                total_cost = s["avg_cost"] * s["qty"] + price * amt
                new_qty = s["qty"] + amt
                s["avg_cost"] = (total_cost / new_qty) if new_qty > 0 else 0.0
                s["qty"] = new_qty
                s["realized"] -= fee
                s["buy_count"] += 1
            elif amt < 0:
                sell_qty = abs(amt)
                trade_pnl = (price - s["avg_cost"]) * sell_qty - fee
                s["realized"] += trade_pnl
                if trade_pnl > 1e-9:
                    s["win_count"] += 1
                elif trade_pnl < -1e-9:
                    s["loss_count"] += 1
                s["qty"] = max(0, s["qty"] - sell_qty)
                s["sell_count"] += 1
        else:
            code = str(item.get("code") or "").strip()
            if not code:
                continue
            s = _st(code)
            et = item.get("event_type")
            if et == "拆分/送转":
                scale = _safe_float(item.get("scale_factor")) or 1.0
                if abs(scale - 1.0) > 1e-9:
                    s["qty"] = int(round(s["qty"] * scale))
                    if s["avg_cost"] > 0:
                        s["avg_cost"] = s["avg_cost"] / scale
            elif et == "现金分红":
                cash_in = _safe_float(item.get("cash_in")) or 0.0
                s["realized"] += cash_in

    sorted_pos_dates = sorted(positions_by_date.keys())
    last_pos_date = sorted_pos_dates[-1] if sorted_pos_dates else None
    for dkey in sorted_pos_dates:
        total_v = daily_total_map.get(dkey) or 0.0
        for row in positions_by_date[dkey]:
            code = row[0]
            mv = float(row[4] or 0.0)
            fpnl = float(row[5] or 0.0)
            s = _st(code)
            s["holding_days"] += 1
            if total_v > 0:
                w = mv / total_v * 100.0
                if w > s["max_weight_pct"]:
                    s["max_weight_pct"] = w
            if dkey == last_pos_date:
                s["last_floating_pnl"] = fpnl

    result: List[Dict[str, Any]] = []
    for code, s in state.items():
        closed = s["win_count"] + s["loss_count"]
        win_rate = round(s["win_count"] / closed * 100.0, 1) if closed > 0 else None
        result.append(
            {
                "code": code,
                "name": name_map.get(code, ""),
                "industry": industry_map.get(code, ""),
                "pnl": round(s["realized"], 2),
                "floating_pnl": round(s["last_floating_pnl"], 2),
                "total_pnl": round(s["realized"] + s["last_floating_pnl"], 2),
                "buy_count": s["buy_count"],
                "sell_count": s["sell_count"],
                "trade_count": s["buy_count"] + s["sell_count"],
                "win_count": s["win_count"],
                "loss_count": s["loss_count"],
                "win_rate": win_rate,
                "turnover": round(s["turnover"], 2),
                "fees": round(s["fees"], 2),
                "holding_days": s["holding_days"],
                "max_weight_pct": round(s["max_weight_pct"], 2),
            }
        )
    result.sort(key=lambda item: item["total_pnl"], reverse=True)
    return result


_HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta http-equiv="X-UA-Compatible" content="IE=edge">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>BulletTrade 回测 - __TITLE__</title>
<script charset="utf-8" src="__PLOTLY_CDN_URL__" integrity="__PLOTLY_CDN_INTEGRITY__" crossorigin="anonymous"></script>
<style>
:root {
  --bg: #f4f6fa;
  --surface: #ffffff;
  --surface-alt: #f8fafc;
  --surface-hover: #f1f5f9;
  --border: #e2e8f0;
  --border-soft: #eef2f7;
  --text: #0f172a;
  --text-sec: #475569;
  --text-muted: #64748b;
  --accent: #2563eb;
  --accent-soft: rgba(37, 99, 235, 0.10);
  --pos: #dc2626;
  --pos-soft: rgba(220, 38, 38, 0.10);
  --neg: #16a34a;
  --neg-soft: rgba(22, 163, 74, 0.10);
  --warn: #d97706;
  --warn-soft: rgba(217, 119, 6, 0.12);
  --shadow: 0 1px 3px rgba(15, 23, 42, 0.05), 0 1px 2px rgba(15, 23, 42, 0.03);
  --shadow-lg: 0 12px 32px rgba(15, 23, 42, 0.14);
  --radius: 12px;
  --radius-sm: 8px;
  --mono: ui-monospace, "SFMono-Regular", Menlo, Monaco, Consolas, monospace;
}
[data-theme="dark"] {
  --bg: #0b1120;
  --surface: #111827;
  --surface-alt: #182235;
  --surface-hover: #1f2b42;
  --border: #26334d;
  --border-soft: #1d283d;
  --text: #f1f5f9;
  --text-sec: #cbd5e1;
  --text-muted: #94a3b8;
  --accent: #60a5fa;
  --accent-soft: rgba(96, 165, 250, 0.16);
  --pos: #f87171;
  --pos-soft: rgba(248, 113, 113, 0.16);
  --neg: #4ade80;
  --neg-soft: rgba(74, 222, 128, 0.15);
  --warn: #fbbf24;
  --warn-soft: rgba(251, 191, 36, 0.15);
  --shadow: 0 1px 3px rgba(0, 0, 0, 0.35);
  --shadow-lg: 0 14px 36px rgba(0, 0, 0, 0.55);
}
* { box-sizing: border-box; }
html { scroll-behavior: smooth; }
body {
  margin: 0;
  background: var(--bg);
  color: var(--text);
  font-family: -apple-system, BlinkMacSystemFont, "PingFang SC", "Noto Sans SC", "Microsoft YaHei", sans-serif;
  font-size: 14px;
  line-height: 1.5;
  -webkit-font-smoothing: antialiased;
}
.page {
  max-width: 1540px;
  margin: 0 auto;
  padding: 18px 22px 64px;
}

/* Header */
.report-header {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  padding: 18px 22px;
  box-shadow: var(--shadow);
  display: flex;
  justify-content: space-between;
  align-items: flex-start;
  flex-wrap: wrap;
  gap: 16px;
}
.brand { display: flex; align-items: flex-start; gap: 14px; min-width: 0; flex: 1 1 480px; }
.brand-logo { width: 42px; height: 42px; flex: 0 0 42px; margin-top: 2px; }
.eyebrow { font-size: 12px; font-weight: 700; color: var(--accent); letter-spacing: 0.08em; text-transform: uppercase; }
.title { font-size: 22px; font-weight: 700; margin-top: 2px; word-break: break-all; }
.subtitle-row { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; margin-top: 8px; }
.full-path { font-size: 12px; color: var(--text-muted); font-family: var(--mono); margin-top: 4px; word-break: break-all; }
.meta-box { text-align: right; font-size: 12.5px; color: var(--text-sec); line-height: 1.7; font-variant-numeric: tabular-nums; }
.chip {
  display: inline-flex; align-items: center; gap: 5px;
  padding: 2px 9px; border-radius: 999px; font-size: 12px; font-weight: 500;
  background: var(--surface-alt); border: 1px solid var(--border); color: var(--text-sec);
}
.chip-accent { background: var(--accent-soft); border-color: transparent; color: var(--accent); }
.chip-info { background: var(--warn-soft); border-color: transparent; color: var(--warn); }

/* Sticky Nav */
.sticky-nav {
  position: sticky; top: 0; z-index: 40; margin-top: 14px;
  background: color-mix(in srgb, var(--surface) 92%, transparent);
  backdrop-filter: blur(10px); -webkit-backdrop-filter: blur(10px);
  border: 1px solid var(--border); border-radius: var(--radius); padding: 8px 14px;
  box-shadow: var(--shadow);
  display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 10px;
}
.nav-links { display: flex; align-items: center; flex-wrap: wrap; gap: 4px; }
.nav-link {
  text-decoration: none; color: var(--text-sec); font-size: 13px; font-weight: 600;
  padding: 6px 12px; border-radius: 8px; transition: all 0.15s ease;
}
.nav-link:hover { background: var(--surface-hover); color: var(--text); }
.nav-link.active { background: var(--accent-soft); color: var(--accent); }
.nav-actions { display: flex; align-items: center; gap: 8px; position: relative; }
.quick-search-wrap { position: relative; }
.input, .select {
  background: var(--surface-alt); color: var(--text); border: 1px solid var(--border);
  border-radius: 8px; padding: 6px 10px; font-size: 13px; outline: none; transition: border-color 0.15s;
}
.input:focus, .select:focus { border-color: var(--accent); }
.quick-search-results {
  position: absolute; top: calc(100% + 4px); right: 0; width: 320px; max-height: 320px;
  overflow-y: auto; background: var(--surface); border: 1px solid var(--border);
  border-radius: var(--radius-sm); box-shadow: var(--shadow-lg); z-index: 60; display: none;
}
.quick-search-item {
  padding: 8px 12px; display: flex; justify-content: space-between; align-items: center;
  cursor: pointer; border-bottom: 1px solid var(--border-soft); font-size: 12.5px;
}
.quick-search-item:last-child { border-bottom: none; }
.quick-search-item:hover { background: var(--surface-hover); }

/* Buttons & Controls */
.btn {
  display: inline-flex; align-items: center; justify-content: center; gap: 5px;
  padding: 6px 12px; border-radius: 8px; border: 1px solid var(--border);
  background: var(--surface); color: var(--text); font-size: 12.5px; font-weight: 600;
  cursor: pointer; transition: all 0.15s ease; white-space: nowrap;
}
.btn:hover:not(:disabled) { background: var(--surface-hover); border-color: var(--accent); }
.btn:disabled { opacity: 0.45; cursor: not-allowed; }
.btn-primary { background: var(--accent); color: #ffffff; border-color: var(--accent); }
.btn-primary:hover:not(:disabled) { filter: brightness(1.06); background: var(--accent); }
.btn-sm { padding: 4px 9px; font-size: 12px; }
.seg-group {
  display: inline-flex; background: var(--surface-alt); border: 1px solid var(--border);
  border-radius: 8px; padding: 2px; gap: 2px; flex-wrap: wrap;
}
.seg-btn {
  border: none; background: transparent; color: var(--text-sec); font-size: 12px;
  font-weight: 600; padding: 5px 10px; border-radius: 6px; cursor: pointer; transition: all 0.15s ease;
}
.seg-btn:hover { color: var(--text); }
.seg-btn.active { background: var(--surface); color: var(--accent); box-shadow: 0 1px 2px rgba(0, 0, 0, 0.08); }
.check-pill {
  display: inline-flex; align-items: center; gap: 5px; font-size: 12.5px; color: var(--text-sec);
  cursor: pointer; user-select: none; padding: 4px 8px; border-radius: 6px;
  border: 1px solid var(--border); background: var(--surface-alt);
}
.check-pill input { margin: 0; accent-color: var(--accent); }

/* Sections & Cards */
.section { margin-top: 20px; scroll-margin-top: 74px; }
.card {
  background: var(--surface); border: 1px solid var(--border);
  border-radius: var(--radius); padding: 16px 18px; box-shadow: var(--shadow);
}
.card + .card { margin-top: 14px; }
.sub-panel {
  background: var(--surface-alt); border: 1px solid var(--border-soft);
  border-radius: var(--radius-sm); padding: 14px;
}
.card-head {
  display: flex; justify-content: space-between; align-items: flex-start;
  flex-wrap: wrap; gap: 10px; margin-bottom: 12px;
}
.card-title { margin: 0; font-size: 16px; font-weight: 700; }
.card-sub { margin: 2px 0 0; font-size: 12px; color: var(--text-muted); }
.toolbar { display: flex; align-items: center; flex-wrap: wrap; gap: 8px; }

/* Hero KPIs */
.hero-grid { display: grid; grid-template-columns: repeat(6, minmax(0, 1fr)); gap: 12px; }
@media (max-width: 1280px) { .hero-grid { grid-template-columns: repeat(3, minmax(0, 1fr)); } }
@media (max-width: 680px) { .hero-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
.kpi-card {
  background: var(--surface); border: 1px solid var(--border); border-radius: var(--radius);
  padding: 14px 16px; box-shadow: var(--shadow);
  display: flex; flex-direction: column; justify-content: space-between;
}
.kpi-label { font-size: 12px; color: var(--text-muted); font-weight: 600; }
.kpi-value { font-size: 23px; font-weight: 700; margin-top: 6px; font-variant-numeric: tabular-nums; letter-spacing: -0.02em; }
.kpi-sub { font-size: 11.5px; color: var(--text-muted); margin-top: 6px; font-variant-numeric: tabular-nums; }
.pos { color: var(--pos) !important; }
.neg { color: var(--neg) !important; }
.num { text-align: right; font-variant-numeric: tabular-nums; font-family: var(--mono); }

/* Expandable All Metrics */
.metrics-details {
  margin-top: 12px; background: var(--surface); border: 1px solid var(--border);
  border-radius: var(--radius); box-shadow: var(--shadow);
}
.metrics-details summary {
  cursor: pointer; padding: 11px 16px; font-weight: 600; font-size: 13.5px; color: var(--text-sec);
  list-style: none; display: flex; justify-content: space-between; align-items: center;
}
.metrics-details summary::-webkit-details-marker { display: none; }
.metrics-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(175px, 1fr)); gap: 9px; padding: 0 16px 16px; }
.metric-item { border: 1px solid var(--border-soft); border-radius: var(--radius-sm); padding: 9px 11px; background: var(--surface-alt); }
.metric-label { font-size: 11.5px; color: var(--text-muted); }
.metric-value { font-size: 15px; font-weight: 700; margin-top: 3px; font-variant-numeric: tabular-nums; }

/* Drawdown Strip */
.dd-strip { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 12px; align-items: center; }
.dd-chip {
  display: inline-flex; align-items: center; gap: 7px; padding: 6px 11px;
  border-radius: 9px; border: 1px solid var(--border); background: var(--surface);
  cursor: pointer; font-size: 12px; transition: all 0.15s ease; box-shadow: var(--shadow);
}
.dd-chip:hover, .dd-chip.active { border-color: var(--neg); background: var(--neg-soft); }
.dd-rank { font-weight: 700; color: var(--text-muted); }
.dd-pct { font-weight: 700; color: var(--neg); font-variant-numeric: tabular-nums; }
.dd-dates { color: var(--text-sec); font-variant-numeric: tabular-nums; }

/* Charts Layout */
.chart-box { width: 100%; min-height: 240px; }
.chart-box-lg { height: 470px; }
.window-tools, .window-dates, .window-axis, .window-stat > div {
  display: flex; align-items: center; flex-wrap: wrap; gap: 8px;
}
.window-tools, .window-axis { justify-content: space-between; }
.window-tools { padding: 12px 0; border-top: 1px solid var(--border-soft); }
.window-dates { font-size: 12px; color: var(--text-muted); font-variant-numeric: tabular-nums; }
.window-dates input { min-width: 0; font-family: inherit; font-variant-numeric: tabular-nums; }
[data-theme="dark"] .window-dates input { color-scheme: dark; }
.window-nav { --grip: 18px; padding: 0 var(--grip); margin-bottom: 12px; }
.window-rail {
  position: relative; height: 48px; border-radius: 4px; background: var(--surface-alt);
  touch-action: pan-y; user-select: none; cursor: pointer;
}
.window-preview, .window-selection { position: absolute; inset: 0; }
.window-preview { overflow: hidden; }
.window-preview svg { display: block; width: 100%; height: 100%; }
.window-selection {
  left: var(--lo); right: calc(100% - var(--hi)); background: var(--accent-soft);
  border-block: 2px solid var(--accent); box-shadow: 0 0 0 100vw color-mix(in srgb, var(--surface) 60%, transparent);
  cursor: grab;
}
.window-rail:active .window-selection { cursor: grabbing; }
/* 两个手柄位于选区外侧，首末日重合时也可单独拖动。 */
.window-rail input {
  position: absolute; top: 0; margin: 0; padding: 0; border: 0;
  width: calc(100% + var(--grip)); height: 100%;
  appearance: none; background: transparent; outline: none; pointer-events: none;
  --handle: linear-gradient(to right, white 2px, transparent 2px 5px, white 5px)
            center / 7px 16px no-repeat var(--accent);
}
#window-start { left: calc(-1 * var(--grip)); }
#window-end { left: 0; }
.window-rail input::-webkit-slider-thumb {
  appearance: none; pointer-events: auto; width: var(--grip); height: 48px;
  background: var(--handle); border-radius: 5px; cursor: ew-resize; touch-action: none;
}
.window-rail input::-moz-range-thumb {
  pointer-events: auto; width: var(--grip); height: 48px; border: 0;
  background: var(--handle); border-radius: 5px; cursor: ew-resize; touch-action: none;
}
.window-rail input:focus-visible::-webkit-slider-thumb { outline: 2px solid var(--text); outline-offset: 2px; }
.window-rail input:focus-visible::-moz-range-thumb { outline: 2px solid var(--text); outline-offset: 2px; }
.window-axis { margin-top: 4px; font-size: 11px; color: var(--text-muted); font-variant-numeric: tabular-nums; }
.window-stats {
  display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
  gap: 10px 18px; margin-bottom: 8px; padding: 10px 14px; border-radius: 8px;
  background: var(--surface-alt); font-variant-numeric: tabular-nums;
}
.window-stat { min-width: 0; color: var(--text-sec); font-size: 12px; }
.window-stat > span { display: flex; align-items: center; gap: 6px; }
.window-stat > span::before { content: ""; width: 8px; height: 8px; border-radius: 50%; background: var(--series); }
.window-stat strong { color: var(--text); font-size: 19px; letter-spacing: -0.02em; }
.window-stat small { font-size: 12px; font-weight: 500; }
.window-stat > div { column-gap: 10px; row-gap: 0; }
#sec-curves .two-col > .card { margin-top: 0; }
#sec-curves .chart-box-lg { height: clamp(370px, 45vh, 480px); }
@media (max-width: 780px) {
  .page { padding-inline: 10px; }
  #sec-curves .card { padding-inline: 10px; }
  .window-nav { --grip: 23px; }
  .window-stats { grid-template-columns: repeat(2, minmax(0, 1fr)); padding: 8px; }
  .window-stat strong { font-size: 17px; }
  .window-stat > div { flex-direction: column; align-items: flex-start; }
  .window-axis .window-hint { display: none; }
  .window-dates { gap: 5px; }
  .window-dates .input, #range-presets .seg-btn { padding: 5px; font-size: 12px; }
  .sticky-nav { position: static; }
  #sec-curves { scroll-margin-top: 8px; }
}
.chart-box-md { height: 330px; }
.chart-box-sm { height: 260px; }
.two-col { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 14px; }
.two-col-wide { display: grid; grid-template-columns: 1.15fr 0.85fr; gap: 14px; }
@media (max-width: 1080px) { .two-col, .two-col-wide { grid-template-columns: 1fr; } }

/* Native Interactive Daily Calendar */
.calendar-body { overflow-x: auto; padding: 4px 2px 6px; }
.cal-year-block { margin-bottom: 14px; }
.cal-year-block:last-child { margin-bottom: 0; }
.cal-year-head {
  display: flex; align-items: center; justify-content: space-between;
  margin-bottom: 6px; font-size: 13px; font-weight: 700; color: var(--text-sec);
}
.cal-months-row {
  display: grid; grid-template-columns: 24px repeat(53, minmax(22px, 1fr));
  gap: 2px; font-size: 10px; color: var(--text-muted); margin-bottom: 3px; min-width: 1200px;
}
.cal-grid {
  display: grid; grid-template-columns: 24px repeat(53, minmax(22px, 1fr));
  grid-template-rows: repeat(7, 20px); grid-auto-flow: column; gap: 2px; min-width: 1200px;
}
.cal-dow { font-size: 10px; color: var(--text-muted); display: flex; align-items: center; justify-content: flex-end; padding-right: 4px; }
.cal-cell {
  border-radius: 3px; font-size: 8.5px; line-height: 20px; text-align: center;
  font-variant-numeric: tabular-nums; overflow: hidden; user-select: none;
  border: 1px solid transparent; transition: transform 0.1s ease, opacity 0.15s ease;
}
.cal-cell.cal-empty { background: transparent; }
.cal-cell.cal-holiday {
  background: repeating-linear-gradient(-45deg, var(--surface-alt), var(--surface-alt) 3px, var(--border-soft) 3px, var(--border-soft) 5px);
  opacity: 0.65;
}
.cal-cell.cal-trade { cursor: pointer; font-weight: 600; }
.cal-cell.cal-trade:hover { transform: scale(1.25); z-index: 4; border-color: var(--text); box-shadow: 0 2px 8px rgba(0, 0, 0, 0.25); }
.cal-cell.cal-selected { outline: 2px solid var(--accent); outline-offset: 0; z-index: 3; }
.cal-cell.cal-dimmed { opacity: 0.18; }
.cal-legend { display: flex; align-items: center; gap: 6px; font-size: 11px; color: var(--text-muted); }
.cal-swatch { width: 14px; height: 11px; border-radius: 2px; display: inline-block; }
.cal-tooltip {
  position: fixed; pointer-events: none; z-index: 120; background: var(--surface); color: var(--text);
  border: 1px solid var(--border); border-radius: 8px; padding: 8px 11px; box-shadow: var(--shadow-lg);
  font-size: 12px; line-height: 1.55; display: none; min-width: 190px; font-variant-numeric: tabular-nums;
}

/* Attribution Workbench Tabs */
.attr-pane { display: none; }
.attr-pane.active { display: block; }
.slider-box {
  display: flex; flex-wrap: wrap; align-items: center; gap: 12px;
  padding: 12px 14px; border-radius: var(--radius-sm);
  background: var(--surface-alt); border: 1px solid var(--border-soft); margin-bottom: 12px;
}
.slider-box input[type="range"] { width: 200px; accent-color: var(--accent); }

/* Daily Inspector */
.inspector-bar {
  display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
  gap: 10px; padding-bottom: 12px; border-bottom: 1px solid var(--border-soft); margin-bottom: 14px;
}
.day-kpi-strip {
  display: grid; grid-template-columns: repeat(auto-fit, minmax(135px, 1fr));
  gap: 8px; margin-bottom: 14px;
}
.day-kpi {
  background: var(--surface-alt); border: 1px solid var(--border-soft);
  border-radius: var(--radius-sm); padding: 8px 10px;
}
.day-kpi-l { font-size: 11px; color: var(--text-muted); }
.day-kpi-v { font-size: 15px; font-weight: 700; margin-top: 2px; font-variant-numeric: tabular-nums; }

/* Tables */
.table-wrap {
  overflow: auto; max-height: 440px; border: 1px solid var(--border);
  border-radius: var(--radius-sm); background: var(--surface);
}
table.data-table { border-collapse: collapse; width: 100%; font-size: 12.5px; }
table.data-table th, table.data-table td {
  padding: 7px 10px; border-bottom: 1px solid var(--border-soft); white-space: nowrap;
}
table.data-table thead th {
  position: sticky; top: 0; z-index: 2; background: var(--surface-alt); color: var(--text-sec);
  font-weight: 700; text-align: left; border-bottom: 1px solid var(--border); user-select: none;
}
table.data-table thead th.sortable { cursor: pointer; }
table.data-table thead th.sortable:hover { color: var(--accent); }
table.data-table thead th.num { text-align: right; }
table.data-table tbody tr:hover td { background: var(--surface-hover); }
.sort-ind { font-size: 10px; margin-left: 3px; opacity: 0.7; }

.code-link, .date-link { color: var(--accent); font-weight: 600; cursor: pointer; text-decoration: none; }
.code-link:hover, .date-link:hover { text-decoration: underline; }
.sub-name { color: var(--text-muted); font-size: 12px; margin-left: 5px; }
.badge { display: inline-block; padding: 2px 7px; border-radius: 5px; font-size: 11.5px; font-weight: 700; }
.badge-buy { background: var(--pos-soft); color: var(--pos); }
.badge-sell { background: var(--neg-soft); color: var(--neg); }
.badge-cash { background: var(--accent-soft); color: var(--accent); }
.badge-ind { background: var(--surface-alt); border: 1px solid var(--border); color: var(--text-sec); font-weight: 500; }

.weight-cell { display: flex; align-items: center; justify-content: flex-end; gap: 6px; }
.weight-bar { width: 56px; height: 6px; background: var(--border-soft); border-radius: 999px; overflow: hidden; flex-shrink: 0; }
.weight-fill { height: 100%; background: var(--accent); border-radius: 999px; }

/* Tabs & Pagination */
.tab-bar { display: flex; flex-wrap: wrap; gap: 4px; border-bottom: 1px solid var(--border); margin-bottom: 14px; }
.tab-btn {
  border: none; background: transparent; color: var(--text-sec); font-size: 13px; font-weight: 600;
  padding: 9px 14px; cursor: pointer; border-bottom: 2px solid transparent; margin-bottom: -1px; transition: all 0.15s;
}
.tab-btn:hover { color: var(--text); }
.tab-btn.active { color: var(--accent); border-bottom-color: var(--accent); }
.explorer-controls { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 8px; margin-bottom: 10px; }
.explorer-summary { font-size: 12px; color: var(--text-muted); margin-bottom: 8px; font-variant-numeric: tabular-nums; }
.pager { display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 10px; margin-top: 10px; font-size: 12.5px; color: var(--text-sec); }
.empty-state { padding: 26px 16px; text-align: center; color: var(--text-muted); font-size: 13px; }

/* Drawer */
.drawer-backdrop { position: fixed; inset: 0; background: rgba(15, 23, 42, 0.45); z-index: 90; display: none; }
.drawer-backdrop.open { display: block; }
.drawer {
  position: fixed; top: 0; right: 0; width: min(780px, 96vw); height: 100vh;
  background: var(--surface); border-left: 1px solid var(--border); box-shadow: var(--shadow-lg);
  z-index: 100; transform: translateX(102%); transition: transform 0.22s cubic-bezier(0.22, 1, 0.36, 1);
  display: flex; flex-direction: column;
}
.drawer.open { transform: translateX(0); }
.drawer-head { padding: 16px 20px; border-bottom: 1px solid var(--border); display: flex; justify-content: space-between; align-items: center; gap: 12px; }
.drawer-body { padding: 16px 20px 28px; overflow-y: auto; flex: 1; }
.cdn-warning {
  display: none; padding: 12px 16px; border-radius: var(--radius-sm);
  background: var(--warn-soft); color: var(--warn); font-size: 13px; margin-top: 12px;
}
</style>
</head>
<body>
<div class="page">
  <header class="report-header">
    <div class="brand">
      <img class="brand-logo" src="https://bullettrade.cn/favicon.svg" alt="BulletTrade" />
      <div>
        <div class="eyebrow">BulletTrade 回测</div>
        <div class="title" title="__FULL_PATH__">__TITLE__</div>
        <div class="full-path">__FULL_PATH__</div>
        <div class="subtitle-row">
          <span class="chip chip-accent">__DATE_RANGE__</span>
          <span class="chip">Benchmark: __BENCHMARK__</span>
          <span class="chip">交易日: __TRADING_DAYS__</span>
          <span class="chip">成交: __TRADE_COUNT__ 笔</span>
          __EXTRA_BADGES__
        </div>
      </div>
    </div>
    <div class="meta-box">
      <div>Benchmark: __BENCHMARK__</div>
      <div>回测启动: __RUN_STARTED__</div>
      <div>回测结束: __RUN_FINISHED__</div>
      <div>__RUNTIME_TEXT__</div>
    </div>
  </header>

  <nav class="sticky-nav" aria-label="报告导航">
    <div class="nav-links" id="nav-links">
      <a class="nav-link active" href="#sec-overview">全期概览</a>
      <a class="nav-link" href="#sec-curves">净值与仓位</a>
      <a class="nav-link" href="#sec-returns">收益分布</a>
      <a class="nav-link" href="#sec-attribution">深度归因</a>
      <a class="nav-link" href="#sec-inspector">每日复盘</a>
      <a class="nav-link" href="#sec-explorer">明细查询</a>
    </div>
    <div class="nav-actions">
      <div class="quick-search-wrap">
        <input id="global-stock-search" class="input" style="width:215px;" type="text" placeholder="快速检索标的 (代码 / 名称)..." autocomplete="off">
        <div id="global-search-results" class="quick-search-results"></div>
      </div>
      <button id="theme-toggle" class="btn btn-sm" type="button" title="切换亮色/暗色主题">🌙 暗色</button>
    </div>
  </nav>

  <div id="cdn-warning" class="cdn-warning">
    Plotly 图表库未能从 CDN 加载（可能处于离线环境），日历、表格、标的追踪与每日复盘仍可正常使用。
  </div>

  <!-- Section 1: 核心概览 -->
  <section class="section" id="sec-overview">
    <div class="hero-grid" id="hero-kpis"></div>
    <div class="dd-strip" id="dd-strip" style="display:none;"></div>
    <details class="metrics-details" id="all-metrics-details">
      <summary>
        <span>展开全部风险指标 (__METRICS_COUNT__ 项)</span>
        <span style="font-size:12px;color:var(--text-muted);">点击展开 / 收起</span>
      </summary>
      <div class="metrics-grid" id="all-metrics-grid"></div>
    </details>
  </section>

  <!-- Section 2: 净值与仓位联动 -->
  <section class="section" id="sec-curves">
    <div class="card">
      <div class="card-head">
        <div>
          <h3 class="card-title">区间收益与回撤</h3>
          <p class="card-sub">策略和基准各以所选首日收盘资产为起点，收益额与收益率从零计算。点击曲线可复盘当日交易。</p>
        </div>
        <div class="toolbar">
          <div class="seg-group" id="equity-mode-group">
            <button type="button" class="seg-btn active" data-mode="pct">收益率 (%)</button>
            <button type="button" class="seg-btn" data-mode="pnl">收益额 (元)</button>
            <button type="button" class="seg-btn" data-mode="value">原始资产 (元)</button>
          </div>
          <select id="bg-band-select" class="select" style="display:none;" title="在曲线背后叠加市场状态/仓位档位色带">
            <option value="none">背景色带: 关闭</option>
            <option value="regime">背景色带: 牛熊模型</option>
          </select>
          <label class="check-pill" style="display:none"><input type="checkbox" id="toggle-log-y"> 对数坐标</label>
          <label class="check-pill"><input type="checkbox" id="toggle-dd-ann" checked> 回撤标注</label>
        </div>
      </div>
      <div class="window-tools">
        <div class="window-dates">
          <input class="input" type="date" id="window-from" aria-label="区间开始日期">
          <span>至</span>
          <input class="input" type="date" id="window-to" aria-label="区间结束日期">
          <span class="chip chip-accent" id="window-days"></span>
        </div>
        <div class="seg-group" id="range-presets" aria-label="快捷时间窗口"></div>
      </div>
      <div class="window-nav" role="group" aria-label="交易日时间窗口">
        <div id="window-rail" class="window-rail">
          <div class="window-preview" aria-hidden="true">
            <svg id="window-spark" viewBox="0 0 1000 48" preserveAspectRatio="none"></svg>
            <div class="window-selection"></div>
          </div>
          <input id="window-start" type="range" min="0" step="1" aria-label="窗口起始交易日">
          <input id="window-end" type="range" min="0" step="1" aria-label="窗口结束交易日">
        </div>
        <div class="window-axis">
          <span id="window-first"></span>
          <span class="window-hint">拖动两端调整日期 · 拖动选区平移 · 方向键微调一个交易日</span>
          <span id="window-last"></span>
        </div>
      </div>
      <div id="window-stats" class="window-stats" aria-label="所选区间表现"></div>
      <div id="chart-equity" class="chart-box chart-box-lg"></div>
    </div>

    <div class="two-col" style="margin-top:14px;">
      <div class="card">
        <div class="card-head">
          <div>
            <h3 class="card-title">仓位比例与持仓只数</h3>
            <p class="card-sub">左轴：实际仓位占比(%) 与动态目标乘数 · 右轴：当日持仓只数</p>
          </div>
          <span class="chip" id="avg-pos-badge">-</span>
        </div>
        <div id="chart-position" class="chart-box chart-box-sm"></div>
      </div>
      <div class="card">
        <div class="card-head">
          <div>
            <h3 class="card-title">每日交易活跃度</h3>
            <p class="card-sub">点击柱子可跳转到当日成交与持仓</p>
          </div>
          <div class="seg-group" id="activity-mode-group">
            <button type="button" class="seg-btn active" data-mode="count">买卖笔数</button>
            <button type="button" class="seg-btn" data-mode="turnover">成交额 (万元)</button>
          </div>
        </div>
        <div id="chart-activity" class="chart-box chart-box-sm"></div>
      </div>
    </div>
  </section>

  <!-- Section 3: 收益分布 -->
  <section class="section" id="sec-returns">
    <div class="two-col">
      <div class="card">
        <div class="card-head">
          <div>
            <h3 class="card-title">年度复利收益对比</h3>
            <p class="card-sub">按日收益复利计算，与 annual_returns.csv 一致 · 点击年份可缩放净值图</p>
          </div>
        </div>
        <div id="chart-annual" class="chart-box chart-box-md"></div>
      </div>
      <div class="card">
        <div class="card-head">
          <div>
            <h3 class="card-title">月度复利收益热力图</h3>
            <p class="card-sub">正红负绿，无交易月份留空 · 点击单元格可缩放至当月走势</p>
          </div>
        </div>
        <div id="chart-monthly" class="chart-box chart-box-md"></div>
      </div>
    </div>

    <div class="card" id="sec-calendar" style="margin-top:14px;">
      <div class="card-head">
        <div>
          <h3 class="card-title">日收益日历</h3>
          <p class="card-sub">红涨绿跌对数色阶 · 悬停查看当日完整指标 · 点击任意交易日直接联动至「每日复盘」</p>
        </div>
        <div class="toolbar">
          <div class="cal-legend">
            <span>大跌</span>
            <span class="cal-swatch" style="background:#15803d;"></span>
            <span class="cal-swatch" style="background:#86efac;"></span>
            <span class="cal-swatch" style="background:#e2e8f0;"></span>
            <span class="cal-swatch" style="background:#fca5a5;"></span>
            <span class="cal-swatch" style="background:#b91c1c;"></span>
            <span>大涨</span>
          </div>
          <label class="check-pill"><input type="checkbox" id="cal-show-labels" checked> 显示数值</label>
          <label class="check-pill"><input type="checkbox" id="cal-highlight-big"> 仅高亮 |r|≥2%</label>
        </div>
      </div>
      <div class="calendar-body" id="calendar-container"></div>
    </div>
    <div class="cal-tooltip" id="cal-tooltip"></div>
  </section>

  <!-- Section 4: 五维深度归因工作台 -->
  <section class="section" id="sec-attribution">
    <div class="card">
      <div class="card-head">
        <div>
          <h3 class="card-title">五维深度归因分析工作台</h3>
          <p class="card-sub">覆盖集中度与去极值、任意区间/回撤归因、完整回合与滑点压测、牛熊与控仓择时、申万行业与风格、执行时点与现金拖累</p>
        </div>
      </div>

      <div class="tab-bar" id="attr-tabs">
        <button type="button" class="tab-btn active" data-attr-tab="stocks">1. 个股与集中度</button>
        <button type="button" class="tab-btn" data-attr-tab="period">2. 区间与回撤归因</button>
        <button type="button" class="tab-btn" data-attr-tab="roundtrips">3. 回合与滑点压测</button>
        <button type="button" class="tab-btn" data-attr-tab="timing">4. 牛熊与控仓择时</button>
        <button type="button" class="tab-btn" data-attr-tab="industry">5. 行业与风格暴露</button>
        <button type="button" class="tab-btn" data-attr-tab="execution">6. 执行时点与现金拖累</button>
      </div>

      <!-- Tab 1: 个股归因、帕累托集中度与 Ex-Top-N 检验 -->
      <div class="attr-pane active" id="attr-pane-stocks">
        <div class="toolbar" style="justify-content:space-between;margin-bottom:10px;">
          <div class="seg-group" id="pnl-metric-group">
            <button type="button" class="seg-btn active" data-metric="total_pnl">总盈亏 (含浮盈)</button>
            <button type="button" class="seg-btn" data-metric="pnl">已实现盈亏 (元)</button>
            <button type="button" class="seg-btn" data-metric="buy_count">开仓次数</button>
            <button type="button" class="seg-btn" data-metric="turnover">总成交额 (元)</button>
          </div>
          <div class="seg-group" id="pnl-scope-group">
            <button type="button" class="seg-btn active" data-scope="extremes">盈亏两端 (Top15+Bot15)</button>
            <button type="button" class="seg-btn" data-scope="top20">Top 20</button>
            <button type="button" class="seg-btn" data-scope="bottom20">Bottom 20</button>
            <button type="button" class="seg-btn" data-scope="all">全部标的</button>
          </div>
        </div>
        <div id="chart-pnl" class="chart-box chart-box-md"></div>

        <div class="day-kpi-strip" id="conc-kpis" style="margin-top:14px;"></div>
        <div class="two-col">
          <div class="sub-panel">
            <div style="font-size:13.5px;font-weight:700;margin-bottom:4px;">盈利集中度帕累托图（Top 20 盈利标的）</div>
            <div style="font-size:12px;color:var(--text-muted);margin-bottom:6px;">检验盈利是否过度集中在少数大牛股 · 点击柱子打开单标的追踪</div>
            <div id="chart-pareto" class="chart-box chart-box-sm"></div>
          </div>
          <div class="sub-panel">
            <div style="font-size:13.5px;font-weight:700;margin-bottom:4px;">去极值检验：剔除 Top 3 / Top 5 盈利股后的模拟收益曲线</div>
            <div style="font-size:12px;color:var(--text-muted);margin-bottom:6px;">按每日剔除头部盈利股精确 PnL 贡献后的策略剩余 Alpha</div>
            <div id="chart-extop" class="chart-box chart-box-sm"></div>
          </div>
        </div>
      </div>

      <!-- Tab 2: 任意区间与回撤期精确归因 -->
      <div class="attr-pane" id="attr-pane-period">
        <div class="toolbar" style="justify-content:space-between;margin-bottom:12px;">
          <div class="toolbar">
            <span style="font-size:12.5px;font-weight:600;color:var(--text-sec);">分析区间:</span>
            <input id="period-start" class="input" type="date">
            <span style="color:var(--text-muted);">~</span>
            <input id="period-end" class="input" type="date">
            <button id="period-apply" class="btn btn-primary btn-sm" type="button">计算区间归因</button>
          </div>
          <div class="toolbar" id="period-presets"></div>
        </div>
        <div class="day-kpi-strip" id="period-kpis"></div>
        <div class="two-col" style="margin-bottom:14px;">
          <div class="sub-panel">
            <div style="font-size:13.5px;font-weight:700;margin-bottom:6px;">区间个股盈亏贡献 Top 10 拖累 vs Top 10 贡献</div>
            <div id="chart-period-stocks" class="chart-box chart-box-md"></div>
          </div>
          <div class="sub-panel">
            <div style="font-size:13.5px;font-weight:700;margin-bottom:6px;">区间分行业盈亏贡献（申万一级）</div>
            <div id="chart-period-industries" class="chart-box chart-box-md"></div>
          </div>
        </div>
        <div style="font-size:13.5px;font-weight:700;margin-bottom:8px;">区间个股精确盈亏明细（期末市值 − 期初市值 + 卖出 − 买入 − 费用）</div>
        <div class="table-wrap" id="period-table-wrap"></div>
      </div>

      <!-- Tab 3: 完整持仓回合与滑点压力测试 -->
      <div class="attr-pane" id="attr-pane-roundtrips">
        <div class="day-kpi-strip" id="rt-kpis"></div>
        <div class="two-col" style="margin-bottom:14px;">
          <div class="sub-panel">
            <div style="font-size:13.5px;font-weight:700;margin-bottom:4px;">不同持有时长分桶绩效</div>
            <div style="font-size:12px;color:var(--text-muted);margin-bottom:6px;">柱：分桶总盈亏(元) · 折线：回合胜率(%)</div>
            <div id="chart-rt-buckets" class="chart-box chart-box-sm"></div>
          </div>
          <div class="sub-panel">
            <div style="font-size:13.5px;font-weight:700;margin-bottom:4px;">回合最大浮亏 (MAE%) vs 最终收益率 (%)</div>
            <div style="font-size:12px;color:var(--text-muted);margin-bottom:6px;">辅助校准止损与持仓容忍度 · 点击任意散点查看该标的</div>
            <div id="chart-rt-mae" class="chart-box chart-box-sm"></div>
          </div>
        </div>
        <div class="table-wrap" id="rt-buckets-table" style="margin-bottom:16px;"></div>

        <div class="sub-panel">
          <div style="font-size:14px;font-weight:700;margin-bottom:6px;">交互式滑点成本压力测试</div>
          <div class="slider-box">
            <label for="slip-slider" style="font-weight:600;font-size:13px;">假设单边滑点: <b id="slip-bps-val" style="color:var(--accent);">10 bps</b> (千分之 <span id="slip-pct-val">1.0</span>)</label>
            <input id="slip-slider" type="range" min="0" max="30" step="1" value="10">
            <div class="seg-group" id="slip-presets">
              <button type="button" class="seg-btn" data-bps="0">0 bps</button>
              <button type="button" class="seg-btn" data-bps="5">5 bps</button>
              <button type="button" class="seg-btn active" data-bps="10">10 bps</button>
              <button type="button" class="seg-btn" data-bps="15">15 bps</button>
              <button type="button" class="seg-btn" data-bps="20">20 bps</button>
              <button type="button" class="seg-btn" data-bps="30">30 bps</button>
            </div>
          </div>
          <div class="day-kpi-strip" id="slip-kpis"></div>
          <div id="chart-slippage" class="chart-box chart-box-sm"></div>
        </div>
      </div>

      <!-- Tab 4: 牛熊模型与动态控仓择时归因 -->
      <div class="attr-pane" id="attr-pane-timing">
        <div class="day-kpi-strip" id="timing-kpis"></div>
        <div class="sub-panel" style="margin-bottom:14px;">
          <div style="font-size:13.5px;font-weight:700;margin-bottom:4px;">实际仓位收益 vs 假设恒定满仓 (100%) 收益对比</div>
          <div style="font-size:12px;color:var(--text-muted);margin-bottom:6px;">量化动态控仓与现金留存对总收益弹性及最大回撤的真实净影响</div>
          <div id="chart-timing-full" class="chart-box chart-box-md"></div>
        </div>
        <div class="two-col" id="regime-tables-grid"></div>
      </div>

      <!-- Tab 5: 申万行业归因与风格暴露 -->
      <div class="attr-pane" id="attr-pane-industry">
        <div class="day-kpi-strip" id="style-kpis"></div>
        <div class="two-col" style="margin-bottom:14px;">
          <div class="sub-panel">
            <div class="card-head" style="margin-bottom:6px;">
              <div>
                <div style="font-size:13.5px;font-weight:700;">申万一级行业归因</div>
                <div style="font-size:11.5px;color:var(--text-muted);">对比沪深300基准行业权重与累计盈亏贡献</div>
              </div>
              <div class="seg-group" id="ind-metric-group">
                <button type="button" class="seg-btn active" data-ind-m="pnl">累计盈亏 (元)</button>
                <button type="button" class="seg-btn" data-ind-m="active_weight_pct">超配/低配 (%)</button>
                <button type="button" class="seg-btn" data-ind-m="equity_weight_pct">持仓占比 (%)</button>
              </div>
            </div>
            <div id="chart-ind-bar" class="chart-box chart-box-md"></div>
          </div>
          <div class="sub-panel">
            <div style="font-size:13.5px;font-weight:700;margin-bottom:4px;">主要行业持仓权重演变（Top 8 行业堆叠面积图）</div>
            <div style="font-size:11.5px;color:var(--text-muted);margin-bottom:6px;">监控组合在不同阶段的隐性行业集中度漂移</div>
            <div id="chart-ind-area" class="chart-box chart-box-md"></div>
          </div>
        </div>
        <div class="sub-panel" style="margin-bottom:14px;">
          <div class="card-head" style="margin-bottom:6px;">
            <div>
              <div style="font-size:13.5px;font-weight:700;">市值与估值风格暴露走势（组合加权 vs 沪深300成分中位数）</div>
              <div style="font-size:11.5px;color:var(--text-muted);">周频抽样自本地 valuation 数据</div>
            </div>
            <div class="seg-group" id="style-metric-group">
              <button type="button" class="seg-btn active" data-st-m="mcap">流通市值 (亿元)</button>
              <button type="button" class="seg-btn" data-st-m="pe">市盈率 PE(TTM)</button>
              <button type="button" class="seg-btn" data-st-m="pb">市净率 PB</button>
            </div>
          </div>
          <div id="chart-style" class="chart-box chart-box-sm"></div>
        </div>
        <div class="table-wrap" id="ind-table-wrap"></div>
      </div>

      <!-- Tab 6: 执行微观结构与资金利用率（Cash Drag） -->
      <div class="attr-pane" id="attr-pane-execution">
        <div class="day-kpi-strip" id="exec-kpis"></div>
        <div class="two-col" style="margin-bottom:14px;">
          <div class="sub-panel">
            <div style="font-size:13.5px;font-weight:700;margin-bottom:4px;">盘中时点执行质量（成交价相对当日收盘价优势 bps）</div>
            <div style="font-size:11.5px;color:var(--text-muted);margin-bottom:6px;">买入：收盘高于买价为正（买在相对低点）；卖出：卖价高于收盘为正（成功躲跌）</div>
            <div id="chart-exec-slots" class="chart-box chart-box-sm"></div>
          </div>
          <div class="sub-panel">
            <div style="font-size:13.5px;font-weight:700;margin-bottom:4px;">主动控仓现金 vs 被动碎股/摩擦闲置现金 (%)</div>
            <div style="font-size:11.5px;color:var(--text-muted);margin-bottom:6px;">区分“主动降仓预留”与“后复权高单价整手取整导致的被动余钱”</div>
            <div id="chart-cash-drag" class="chart-box chart-box-sm"></div>
          </div>
        </div>
        <div class="table-wrap" id="exec-slots-table"></div>
      </div>
    </div>
  </section>

  <!-- Section 5: 每日复盘工作台 -->
  <section class="section" id="sec-inspector">
    <div class="card">
      <div class="card-head">
        <div>
          <h3 class="card-title">每日复盘工作台（持仓 &amp; 交易联查）</h3>
          <p class="card-sub">按日同步查看收盘持仓、资金占比、浮动盈亏与当日全部成交记录 · 支持键盘 ← / → 快速翻日</p>
        </div>
      </div>
      <div class="inspector-bar">
        <div class="toolbar">
          <button id="day-prev" class="btn btn-sm" type="button">◀ 上一交易日</button>
          <select id="day-select" class="select" style="min-width:175px;"></select>
          <button id="day-next" class="btn btn-sm" type="button">下一交易日 ▶</button>
          <label class="check-pill"><input type="checkbox" id="day-only-traded"> 仅看有交易日</label>
        </div>
        <div class="toolbar" id="day-quick-jumps"></div>
      </div>
      <div class="day-kpi-strip" id="day-kpi-strip"></div>
      <div class="two-col-wide">
        <div>
          <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">
            <strong style="font-size:13.5px;">当日持仓快照</strong>
            <span id="day-pos-meta" style="font-size:12px;color:var(--text-muted);"></span>
          </div>
          <div class="table-wrap" id="day-positions-wrap"></div>
        </div>
        <div>
          <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">
            <strong style="font-size:13.5px;">当日成交明细</strong>
            <span id="day-trades-meta" style="font-size:12px;color:var(--text-muted);"></span>
          </div>
          <div class="table-wrap" id="day-trades-wrap"></div>
        </div>
      </div>
    </div>
  </section>

  <!-- Section 6: 全量明细查询与导出 -->
  <section class="section" id="sec-explorer">
    <div class="card">
      <div class="card-head">
        <div>
          <h3 class="card-title">明细数据浏览器</h3>
          <p class="card-sub">分页极速渲染 · 支持代码/名称/行业搜索、日期区间过滤、表头排序与筛选结果 CSV 导出</p>
        </div>
        <button id="export-csv-btn" class="btn btn-primary btn-sm" type="button">⬇ 导出当前筛选 CSV</button>
      </div>
      <div class="tab-bar" id="explorer-tabs"></div>
      <div class="explorer-controls">
        <div class="toolbar">
          <input id="exp-search" class="input" style="width:225px;" type="text" placeholder="搜索代码 / 名称 / 行业 / 日期...">
          <input id="exp-start" class="input" type="date" title="开始日期">
          <span style="color:var(--text-muted);">~</span>
          <input id="exp-end" class="input" type="date" title="结束日期">
          <select id="exp-filter-extra" class="select" style="display:none;"></select>
          <button id="exp-reset" class="btn btn-sm" type="button">重置筛选</button>
        </div>
        <div class="toolbar">
          <span style="font-size:12px;color:var(--text-muted);">每页</span>
          <select id="exp-page-size" class="select">
            <option value="25">25</option>
            <option value="50" selected>50</option>
            <option value="100">100</option>
            <option value="200">200</option>
          </select>
        </div>
      </div>
      <div class="explorer-summary" id="exp-summary"></div>
      <div class="table-wrap" id="exp-table-wrap"></div>
      <div class="pager" id="exp-pager"></div>
    </div>
  </section>
</div>

<!-- Stock Drill-Down Drawer -->
<div class="drawer-backdrop" id="drawer-backdrop"></div>
<aside class="drawer" id="stock-drawer" aria-hidden="true">
  <div class="drawer-head">
    <div>
      <div style="font-size:17px;font-weight:700;" id="drawer-title">-</div>
      <div style="font-size:12px;color:var(--text-muted);" id="drawer-sub">单标的全周期持仓与交易追踪</div>
    </div>
    <div class="toolbar">
      <button id="drawer-filter-explorer" class="btn btn-sm" type="button">在明细表中筛选</button>
      <button id="drawer-close" class="btn btn-sm" type="button">✕ 关闭</button>
    </div>
  </div>
  <div class="drawer-body">
    <div class="day-kpi-strip" id="drawer-kpis"></div>
    <div class="card" style="padding:12px;margin-bottom:14px;">
      <div style="font-size:13px;font-weight:700;margin-bottom:6px;">持仓市值与买卖时点</div>
      <div id="chart-stock-detail" style="height:240px;"></div>
    </div>
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">
      <strong style="font-size:13.5px;">该标的全部成交记录</strong>
      <span id="drawer-trades-meta" style="font-size:12px;color:var(--text-muted);"></span>
    </div>
    <div class="table-wrap" id="drawer-trades-wrap"></div>
  </div>
</aside>

<script id="report-data" type="application/json">__PAYLOAD_JSON__</script>
<script id="report-chart-schema" type="application/json">__SCHEMA_JSON__</script>
<script>
(function() {
  "use strict";

  const DATA = JSON.parse(document.getElementById("report-data").textContent);
  const SCHEMA = JSON.parse(document.getElementById("report-chart-schema").textContent);
  const D = DATA.daily;
  const M = DATA.meta;
  const ATTR = DATA.attribution || {};
  const NAMES = DATA.names || {};
  const INDUSTRIES = DATA.industries || {};
  const DATES = D.dates || [];
  const DATE_IDX = new Map(DATES.map((d, i) => [d, i]));
  const tradingTimes = DATES.map(d => Date.parse(d));
  const TRADES = DATA.trades || [];
  const POSITIONS = DATA.positions || {};
  const INSTRUMENTS = DATA.instruments || [];
  const INST_MAP = new Map(INSTRUMENTS.map(item => [item.code, item]));

  const TRADES_BY_DATE = new Map();
  const TRADES_BY_CODE = new Map();
  for (const tr of TRADES) {
    if (!TRADES_BY_DATE.has(tr[0])) TRADES_BY_DATE.set(tr[0], []);
    TRADES_BY_DATE.get(tr[0]).push(tr);
    if (!TRADES_BY_CODE.has(tr[2])) TRADES_BY_CODE.set(tr[2], []);
    TRADES_BY_CODE.get(tr[2]).push(tr);
  }

  const state = {
    theme: "light",
    equityMode: "pct",
    bgBand: "none",
    logY: false,
    showDdAnn: true,
    lo: 0,
    hi: DATES.length - 1,
    activeDdRank: null,
    activityMode: "count",
    attrTab: "stocks",
    pnlMetric: "total_pnl",
    pnlScope: "extremes",
    periodStart: (DATA.drawdowns && DATA.drawdowns.length) ? DATA.drawdowns[0].start : (DATES[0] || ""),
    periodEnd: (DATA.drawdowns && DATA.drawdowns.length) ? DATA.drawdowns[0].end : (DATES[DATES.length - 1] || ""),
    slipBps: 10,
    indMetric: "pnl",
    styleMetric: "mcap",
    selectedDate: DATES.length ? DATES[DATES.length - 1] : "",
    highlightSelectedDate: false,
    onlyTradedDays: false,
    calShowLabels: true,
    calHighlightBig: false,
    explorerTab: "trades",
    expSearch: "",
    expStart: "",
    expEnd: "",
    expExtra: "all",
    expSortCol: null,
    expSortDir: "desc",
    expPage: 1,
    expPageSize: 50,
    expFilteredRows: [],
    expColumns: [],
    drawerCode: null,
  };

  function escHtml(s) {
    return String(s == null ? "" : s)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }
  function fmtNum(v, digits = 2) {
    if (v == null || !isFinite(v)) return "-";
    return Number(v).toLocaleString("zh-CN", { minimumFractionDigits: digits, maximumFractionDigits: digits });
  }
  function fmtMoney(v) {
    if (v == null || !isFinite(v)) return "-";
    const abs = Math.abs(v);
    if (abs >= 1e8) return (v / 1e8).toFixed(2) + " 亿";
    if (abs >= 1e4) return (v / 1e4).toFixed(2) + " 万";
    return fmtNum(v, 2);
  }
  function fmtSignedPct(v, digits = 2) {
    if (v == null || !isFinite(v)) return "-";
    const n = Number(v);
    return (n > 0 ? "+" : "") + n.toFixed(digits) + "%";
  }
  function pnlClass(v) {
    if (v == null || !isFinite(v) || Math.abs(v) < 1e-12) return "";
    return v > 0 ? "pos" : "neg";
  }
  function codeLabelHtml(code) {
    const nm = NAMES[code] || "";
    const short = escHtml(code);
    return `<span class="code-link" data-stock="${short}">${short}</span>` +
      (nm ? `<span class="sub-name">${escHtml(nm)}</span>` : "");
  }
  function dateLinkHtml(d) {
    const s = escHtml(d);
    return `<span class="date-link" data-jump-date="${s}">${s}</span>`;
  }
  function hasPlotly() { return typeof window.Plotly !== "undefined"; }
  function themeColors() {
    const dark = state.theme === "dark";
    return {
      paper: dark ? "#111827" : "#ffffff",
      plot: dark ? "#111827" : "#ffffff",
      subBg: dark ? "#182235" : "#f8fafc",
      grid: dark ? "#1f2b42" : "#edf1f7",
      text: dark ? "#cbd5e1" : "#334155",
      muted: dark ? "#94a3b8" : "#64748b",
      pos: dark ? "#f87171" : "#dc2626",
      neg: dark ? "#4ade80" : "#16a34a",
      accent: dark ? "#60a5fa" : "#2563eb",
      bench: dark ? "#fbbf24" : "#f59e0b",
      excess: dark ? "#c084fc" : "#8b5cf6",
      ddLine: dark ? "#fb7185" : "#b91c1c",
      ddFill: dark ? "rgba(251,113,133,0.16)" : "rgba(220,38,38,0.14)",
      ddRect: dark ? "rgba(248,113,113,0.18)" : "rgba(220,38,38,0.14)",
      hoverBg: dark ? "#1e293b" : "#ffffff",
      hoverBorder: dark ? "#334155" : "#cbd5e1",
    };
  }
  function baseLayout(c, extra = {}, inSubPanel = false) {
    const bg = inSubPanel ? c.subBg : c.paper;
    return Object.assign({
      paper_bgcolor: bg,
      plot_bgcolor: bg,
      font: { family: '-apple-system, BlinkMacSystemFont, "PingFang SC", "Microsoft YaHei", sans-serif', color: c.text, size: 12 },
      margin: { l: 64, r: 52, t: 22, b: 42 },
      hoverlabel: { bgcolor: c.hoverBg, bordercolor: c.hoverBorder, font: { color: c.text, size: 12 } },
    }, extra);
  }

  // ===== 1. Overview =====
  function renderOverview() {
    const mm = DATA.metrics_map || {};
    const getVal = (k) => mm[k] ? mm[k].value : null;
    const getFmt = (k) => mm[k] ? mm[k].formatted : "-";

    const heroItems = [
      {
        label: "策略总收益",
        value: getFmt("策略收益"),
        cls: pnlClass(getVal("策略收益")),
        sub: `初始 ${fmtMoney(M.initial_cash)} → 期末 ${fmtMoney(M.final_value)}`,
      },
      {
        label: "策略年化收益",
        value: getFmt("策略年化收益"),
        cls: pnlClass(getVal("策略年化收益")),
        sub: `基准年化 ${getFmt("基准年化收益")} · 波动率 ${getFmt("策略波动率")}`,
      },
      {
        label: "累计超额收益",
        value: getFmt("累计超额收益"),
        cls: pnlClass(getVal("累计超额收益")),
        sub: `基准收益 ${getFmt("基准收益")} (${escHtml(M.benchmark)})`,
      },
      {
        label: "最大回撤",
        value: getFmt("最大回撤"),
        cls: "neg",
        sub: `${escHtml(getFmt("最大回撤区间"))} (${getFmt("最大回撤持续天数")}天)`,
      },
      {
        label: "夏普比率",
        value: getFmt("夏普比率"),
        cls: getVal("夏普比率") != null && getVal("夏普比率") >= 1 ? "pos" : "",
        sub: `索提诺 ${getFmt("索提诺比率")} · Calmar ${getFmt("Calmar比率")}`,
      },
      {
        label: "交易胜率 / 盈亏比",
        value: `${getFmt("交易胜率")} / ${getFmt("盈亏比")}`,
        cls: "",
        sub: `盈 ${getFmt("交易盈利次数")} 次 · 亏 ${getFmt("交易亏损次数")} 次 · 费用 ${fmtMoney(M.total_fees)}`,
      },
    ];
    document.getElementById("hero-kpis").innerHTML = heroItems.map(item => `
      <div class="kpi-card">
        <div class="kpi-label">${item.label}</div>
        <div class="kpi-value ${item.cls}">${item.value}</div>
        <div class="kpi-sub">${item.sub}</div>
      </div>
    `).join("");

    document.getElementById("all-metrics-grid").innerHTML = (DATA.metrics || []).map(item => {
      let cls = "";
      if (typeof item.value === "number" && (item.key.includes("收益") || item.key.includes("回撤"))) cls = pnlClass(item.value);
      return `<div class="metric-item"><div class="metric-label">${escHtml(item.key)}</div><div class="metric-value ${cls}">${escHtml(item.formatted)}</div></div>`;
    }).join("");

    const dds = DATA.drawdowns || [];
    const strip = document.getElementById("dd-strip");
    if (dds.length) {
      strip.style.display = "flex";
      strip.innerHTML = `<span style="font-size:12px;font-weight:700;color:var(--text-muted);">Top ${dds.length} 最大回撤区间（点击缩放并归因）:</span>` +
        dds.map(dd => {
          const recText = dd.recovery ? `修复 ${dd.recovery} (+${dd.recovery_days}日)` : "期末未创新高";
          return `<button type="button" class="dd-chip" data-dd-rank="${dd.rank}" title="点击缩放至该回撤区间、同步加载区间归因与谷底当日复盘 · ${recText}">
            <span class="dd-rank">#${dd.rank}</span>
            <span class="dd-pct">${dd.dd_pct.toFixed(2)}%</span>
            <span class="dd-dates">${dd.start} → ${dd.end} (${dd.fall_days}日)</span>
          </button>`;
        }).join("") +
        `<button type="button" class="btn btn-sm" id="reset-zoom-btn" style="display:none;">↺ 重置全区间</button>`;
    }

    // 配置背景色带下拉选项
    const tr = ATTR.timing_regime || {};
    const bandSel = document.getElementById("bg-band-select");
    if (tr.log_available) {
      bandSel.style.display = "inline-block";
      if (tr.has_dynamic_pos) {
        const opt = document.createElement("option");
        opt.value = "pos_state";
        opt.textContent = "背景色带: 动态控仓档位";
        bandSel.appendChild(opt);
      }
    }
  }

  function renderRangePresets() {
    const years = [...new Set(DATES.map(d => d.slice(0, 4)))];
    const presets = [
      { id: "1m", label: "近1月" },
      { id: "3m", label: "近3月" },
      { id: "6m", label: "近6月" },
      { id: "1y", label: "近1年" },
      ...years.map(y => ({ id: "y:" + y, label: y })),
      { id: "all", label: "全部" },
    ];
    document.getElementById("range-presets").innerHTML = presets.map(p =>
      `<button type="button" class="seg-btn${p.id === "all" ? " active" : ""}" data-range="${p.id}">${p.label}</button>`
    ).join("");
  }

  function computeRangeBounds(presetId) {
    if (!DATES.length || presetId === "all") return null;
    if (presetId.startsWith("y:")) {
      const yr = presetId.slice(2);
      const inYear = DATES.filter(d => d.startsWith(yr + "-"));
      return inYear.length ? [inYear[0], inYear[inYear.length - 1]] : null;
    }
    const last = new Date(DATES[DATES.length - 1] + "T00:00:00Z");
    const months = { "1m": 1, "3m": 3, "6m": 6, "1y": 12 }[presetId];
    const start = new Date(Date.UTC(last.getUTCFullYear(), last.getUTCMonth() - months, 1));
    const monthEnd = new Date(Date.UTC(start.getUTCFullYear(), start.getUTCMonth() + 1, 0));
    start.setUTCDate(Math.min(last.getUTCDate(), monthEnd.getUTCDate()));
    const startStr = start.toISOString().slice(0, 10);
    const firstValid = DATES.find(d => d >= startStr) || DATES[0];
    return [firstValid, DATES[DATES.length - 1]];
  }

  // Every change starts from the original closing values, never a previous zoom.
  function windowReturns(values) {
    const start = values[0];
    const amount = values.map(v => Number.isFinite(start) && Number.isFinite(v) ? v - start : null);
    const pct = amount.map(v => v != null && start > 0 ? v / start * 100 : null);
    return { amount, pct };
  }

  function windowComparison(daily, lo, hi) {
    const slice = values => values.slice(lo, hi + 1);
    const dates = slice(daily.dates);
    const values = slice(daily.total_value);
    const benchmark = slice(daily.benchmark_value || []);
    const strategy = windowReturns(values);
    const bench = windowReturns(benchmark);
    const diff = (a, b) => a.map((v, i) => v == null || b[i] == null ? null : v - b[i]);
    const excess = { amount: diff(strategy.amount, bench.amount), pct: diff(strategy.pct, bench.pct) };

    // A peak outside the selected interval must not affect its drawdown.
    let peak = 0, trough = 0;
    const drawdown = [], drops = [];
    function finishDrop() {
      if (trough !== peak) drops.push({start: dates[peak], end: dates[trough], dd_pct: drawdown[trough]});
    }
    values.forEach((v, i) => {
      if (!Number.isFinite(v)) { drawdown.push(null); return; }
      if (!(values[peak] > 0) || v >= values[peak]) {
        finishDrop();
        peak = trough = i;
      }
      drawdown.push(values[peak] > 0 ? (v / values[peak] - 1) * 100 : null);
      if (drawdown[i] < drawdown[trough]) trough = i;
    });
    finishDrop();
    drops.sort((a, b) => a.dd_pct - b.dd_pct);
    return { dates, values, benchmark, strategy, bench, excess, drawdown, drops, slice };
  }

  let currentWindow = windowComparison(D, state.lo, state.hi);
  let chartFrame = 0;
  let detailTimer = 0;
  function renderWindowSummary() {
    const w = currentWindow, c = themeColors(), end = w.dates.length - 1;
    const stats = document.getElementById("window-stats");
    if (end < 0) { stats.hidden = true; return; }
    function stat(key, label, color, rate, detail) {
      const text = key === "excess" ? fmtSignedPct(rate).replace("%", "<small> 个百分点</small>") : fmtSignedPct(rate);
      return `<div class="window-stat" data-series="${key}" style="--series:${color}">
        <span>${escHtml(label)}</span>
        <div><strong class="${pnlClass(rate)}">${text}</strong><span>${detail}</span></div>
      </div>`;
    }
    function amount(series) {
      const n = series.amount[end];
      return n == null ? "—" : (n > 0 ? "+" : "") + fmtNum(n) + " 元";
    }
    let html = stat("strategy", "策略收益", c.accent, w.strategy.pct[end], amount(w.strategy));
    if (M.has_benchmark) {
      html += stat("benchmark", "基准收益 · " + M.benchmark, c.bench, w.bench.pct[end], amount(w.bench));
      html += stat("excess", "策略 − 基准", c.excess, w.excess.pct[end], amount(w.excess));
    }
    const worst = w.drops[0];
    html += stat("drawdown", "区间最大回撤", c.ddLine, worst ? worst.dd_pct : 0,
      worst ? escHtml(worst.start + " → " + worst.end) : "无回撤");
    stats.innerHTML = html;
    const pos = w.slice(D.position_ratio).filter(Number.isFinite);
    const avg = pos.reduce((a, b) => a + b, 0) / pos.length;
    document.getElementById("avg-pos-badge").textContent = pos.length
      ? `均值 ${avg.toFixed(1)}% · 区间 ${Math.min(...pos).toFixed(1)}% ~ ${Math.max(...pos).toFixed(1)}%` : "—";
  }

  function renderWindowPreview() {
    const colors = themeColors();
    const series = [[windowReturns(D.total_value).pct, colors.accent]];
    if (M.has_benchmark) series.push([windowReturns(D.benchmark_value).pct, colors.bench]);
    const all = series.flatMap(([values]) => values.filter(Number.isFinite));
    const min = Math.min(0, ...all), extent = Math.max(0, ...all) - min || 1;
    document.getElementById("window-spark").innerHTML = series.map(([values, color]) => {
      let path = "";
      values.forEach((value, i) => {
        if (!Number.isFinite(value)) return;
        const x = i * 1000 / Math.max(1, DATES.length - 1);
        const y = 44 - 40 * (value - min) / extent;
        path += (Number.isFinite(values[i - 1]) ? "L" : "M") + x.toFixed(2) + " " + y.toFixed(2);
      });
      return `<path d="${path}" stroke="${color}" stroke-width="1.5" vector-effect="non-scaling-stroke" fill="none"/>`;
    }).join("");
  }

  function syncWindowControls(preset) {
    const {lo, hi} = state;
    if (!DATES.length) return;
    const rail = document.getElementById("window-rail");
    const last = DATES.length - 1;
    rail.style.setProperty("--lo", (last ? lo / last * 100 : 0) + "%");
    rail.style.setProperty("--hi", (last ? hi / last * 100 : 100) + "%");
    for (const [key, index] of [["start", lo], ["end", hi]]) {
      const thumb = document.getElementById("window-" + key);
      thumb.value = index;
      thumb.setAttribute("aria-valuetext", DATES[index]);
      thumb.title = DATES[index];
    }
    const from = document.getElementById("window-from"), to = document.getElementById("window-to");
    from.value = to.min = DATES[lo];
    to.value = from.max = DATES[hi];
    document.getElementById("window-days").textContent = (hi - lo + 1) + " 个交易日";
    const full = lo === 0 && hi === last;
    const btn = document.getElementById("reset-zoom-btn");
    if (btn) btn.style.display = full ? "none" : "inline-flex";
    document.querySelectorAll("#range-presets .seg-btn").forEach(b => {
      const active = b.dataset.range === (preset || (full ? "all" : null));
      b.classList.toggle("active", active);
      b.setAttribute("aria-pressed", String(active));
    });
    document.querySelectorAll(".dd-chip").forEach(ch => ch.classList.toggle("active", Number(ch.dataset.ddRank) === state.activeDdRank));
  }

  function setWindow(lo, hi, preset = null, ddRank = null) {
    if (!DATES.length) return;
    state.lo = Math.max(0, Math.min(lo, DATES.length - 1));
    state.hi = Math.max(state.lo, Math.min(hi, DATES.length - 1));
    state.activeDdRank = ddRank;
    syncWindowControls(preset);
    currentWindow = windowComparison(D, state.lo, state.hi);
    renderWindowSummary();
    // Keep the line chart live, but avoid rebuilding hundreds of SVG bars on
    // every pointer move. The two smaller charts catch up when dragging pauses.
    if (!chartFrame) chartFrame = requestAnimationFrame(() => {
      chartFrame = 0;
      renderEquityChart();
      clearTimeout(detailTimer);
      if (document.getElementById("window-rail").matches(":active")) {
        detailTimer = setTimeout(renderWindowDetails, 90);
      } else renderWindowDetails();
    });
  }

  function renderWindowDetails() {
    clearTimeout(detailTimer);
    detailTimer = 0;
    renderPositionChart();
    renderActivityChart();
  }

  function setupWindowControls() {
    const last = DATES.length - 1;
    if (last < 0) return;
    document.getElementById("window-first").textContent = DATES[0];
    document.getElementById("window-last").textContent = DATES[last];
    const from = document.getElementById("window-from"), to = document.getElementById("window-to");
    from.min = DATES[0]; to.max = DATES[last];
    from.addEventListener("change", () => {
      const i = DATES.findIndex(d => d >= from.value);
      setWindow(from.value ? (i < 0 ? state.hi : Math.min(i, state.hi)) : state.lo, state.hi);
    });
    to.addEventListener("change", () => {
      const i = DATES.findIndex(d => d > to.value);
      setWindow(state.lo, !to.value ? state.hi : (i < 0 ? last : i - 1));
    });

    for (const side of ["start", "end"]) {
      const input = document.getElementById("window-" + side);
      input.max = last;
      input.disabled = !last;
      input.addEventListener("input", () => {
        if (side === "start") setWindow(Math.min(input.valueAsNumber, state.hi), state.hi);
        else setWindow(state.lo, Math.max(input.valueAsNumber, state.lo));
      });
    }
    const rail = document.getElementById("window-rail");
    let drag = null;
    rail.addEventListener("change", () => { if (detailTimer && !chartFrame) renderWindowDetails(); });
    rail.addEventListener("pointerdown", ev => {
      if (!last || ev.target.tagName === "INPUT" || !ev.isPrimary || ev.button !== 0) return;
      const rect = rail.getBoundingClientRect();
      const hit = Math.round((ev.clientX - rect.left) / rect.width * last);
      if (hit < state.lo) setWindow(hit, state.hi);
      else if (hit > state.hi) setWindow(state.lo, hit);
      drag = { id: ev.pointerId, x: ev.clientX, width: rect.width, lo: state.lo, span: state.hi - state.lo };
      rail.setPointerCapture(ev.pointerId);
    });
    rail.addEventListener("pointermove", ev => {
      if (!drag || drag.id !== ev.pointerId) return;
      const shift = Math.round((ev.clientX - drag.x) / drag.width * last);
      const lo = Math.max(0, Math.min(last - drag.span, drag.lo + shift));
      if (lo !== state.lo) setWindow(lo, lo + drag.span);
    });
    rail.addEventListener("lostpointercapture", ev => {
      if (drag && drag.id === ev.pointerId) {
        drag = null;
        if (detailTimer && !chartFrame) renderWindowDetails();
      }
    });
    syncWindowControls("all");
  }


  // ===== 2. Main Linked Charts =====
  function selectedDateMarkerShape(c) {
    if (!state.highlightSelectedDate || !state.selectedDate ||
        state.selectedDate < DATES[state.lo] || state.selectedDate > DATES[state.hi]) return [];
    return [{
      type: "line", xref: "x", yref: "paper",
      x0: state.selectedDate, x1: state.selectedDate, y0: 0, y1: 1,
      line: { color: c.accent, width: 1.5, dash: "dot" },
    }];
  }

  // Edge before trading day i. Neighbours share the same midpoint across
  // weekends and holidays; the visible axis keeps its half-day outer padding.
  function windowBoundary(i) {
    const halfDay = 12 * 60 * 60 * 1000;
    let time;
    if (i <= state.lo) time = tradingTimes[state.lo] - halfDay;
    else if (i > state.hi) time = tradingTimes[state.hi] + halfDay;
    else time = (tradingTimes[i - 1] + tradingTimes[i]) / 2;
    return new Date(time).toISOString().slice(0, 19);
  }

  function stateBandShapes() {
    const tr = ATTR.timing_regime || {};
    if (state.bgBand === "none" || !tr.log_available) return [];
    const dark = state.theme === "dark";
    const bands = state.bgBand === "pos_state" ? (tr.pos_state_bands || []) : (tr.regime_bands || []);
    const palette = state.bgBand === "pos_state"
      ? {
          offensive: dark ? "rgba(239,68,68,0.10)" : "rgba(239,68,68,0.08)",
          stabilizing: dark ? "rgba(59,130,246,0.10)" : "rgba(59,130,246,0.08)",
          downtrend: dark ? "rgba(168,85,247,0.12)" : "rgba(168,85,247,0.09)",
          panic_crash: dark ? "rgba(16,185,129,0.16)" : "rgba(16,185,129,0.14)",
          panic: dark ? "rgba(16,185,129,0.16)" : "rgba(16,185,129,0.14)",
        }
      : {
          bull: dark ? "rgba(239,68,68,0.09)" : "rgba(239,68,68,0.07)",
          bear: dark ? "rgba(59,130,246,0.10)" : "rgba(59,130,246,0.07)",
        };
    const shapes = [];
    for (const b of bands) {
      const first = DATE_IDX.get(b.start), last = DATE_IDX.get(b.end);
      if (first == null || last == null || last < state.lo || first > state.hi) continue;
      // Both endpoints in the report are inclusive, even for a one-day regime.
      shapes.push({
        type: "rect", xref: "x", yref: "paper",
        x0: windowBoundary(first), x1: windowBoundary(last + 1), y0: 0, y1: 1,
        fillcolor: palette[b.label] || "rgba(148,163,184,0.08)",
        line: { width: 0 },
        layer: "below",
      });
    }
    return shapes;
  }

  function windowAxis(c, main = false) {
    const span = state.hi - state.lo;
    const count = Math.min(span + 1, window.innerWidth < 720 ? 3 : (main ? 8 : 5));
    const ticks = Array.from({length: count}, (_, i) => DATES[state.lo + Math.round(span * i / Math.max(1, count - 1))]);
    return {
      type: "date", gridcolor: c.grid, autorange: false,
      range: [windowBoundary(state.lo), windowBoundary(state.hi + 1)], hoverformat: "%Y-%m-%d",
      tickmode: "array", tickvals: ticks, tickformat: "%Y-%m-%d",
      tickfont: {size: 11, color: c.muted}, tickangle: 0, automargin: true,
    };
  }

  function renderEquityChart() {
    if (!hasPlotly()) return;
    const c = themeColors();
    const w = currentWindow;
    const isPct = state.equityMode === "pct";
    const raw = state.equityMode === "value";
    const useLog = raw && state.logY;
    const mode = w.dates.length === 1 ? "markers" : "lines";
    const traces = [];

    function series(name, values, color, dash, width, hover, other) {
      traces.push({
        x: w.dates, y: values, type: "scatter", mode, name,
        line: {color, width, dash}, marker: {color},
        customdata: other, hovertemplate: hover + "<extra></extra>",
      });
    }
    if (raw) {
      series("总资产", w.values, c.accent, "solid", 2.3, "总资产 ¥%{y:,.2f}");
      if (M.has_benchmark) {
        series("基准资产", w.benchmark, c.bench, "dot", 2, "基准资产 ¥%{y:,.2f}");
        if (!useLog) series("超额资产 (元)", w.slice(D.excess_asset_value), c.excess, "dashdot", 1.7, "超额资产 ¥%{y:,.2f}");
      }
      series("初始资金", w.dates.map(() => M.initial_cash), c.pos, "dash", 1.2, "初始资金 ¥%{y:,.2f}");
    } else {
      function returnsLine(name, values, color, dash, width, unit = "%") {
        const rate = (isPct ? "%{y:.2f}" : "%{customdata:.2f}") + unit;
        const amount = (isPct ? "%{customdata:,.2f}" : "%{y:,.2f}") + " 元";
        series(name, isPct ? values.pct : values.amount, color, dash, width,
          name + "  " + (isPct ? rate + " · " + amount : amount + " · " + rate),
          isPct ? values.amount : values.pct);
      }
      returnsLine("策略", w.strategy, c.accent, "solid", 2.4);
      if (M.has_benchmark) {
        returnsLine("基准", w.bench, c.bench, "solid", 1.9);
        returnsLine("超额", w.excess, c.excess, "dash", 1.7, " 个百分点");
      }
    }

    const ddMin = w.drops.length ? w.drops[0].dd_pct : 0;
    traces.push({
      x: w.dates, y: w.drawdown, type: "scatter", mode, name: "回撤 (%)",
      yaxis: "y2",
      line: { color: c.ddLine, width: 1.4 },
      fill: "tozeroy",
      fillcolor: c.ddFill,
      hovertemplate: "区间回撤 %{y:.2f}%<extra></extra>",
    });

    const shapes = [...stateBandShapes(), ...selectedDateMarkerShape(c)];
    const annotations = [];
    if (state.showDdAnn) {
      const focused = (DATA.drawdowns || []).find(dd => dd.rank === state.activeDdRank);
      const maxLabels = Math.min(5, Math.ceil(w.dates.length / 90), window.innerWidth < 720 ? 1 : 5);
      w.drops.slice(0, maxLabels).forEach((dd, idx) => {
        const isFocused = focused && dd.end === focused.end;
        shapes.push({
          type: "rect", xref: "x", yref: "paper",
          x0: dd.start, x1: dd.end, y0: 0, y1: 0.22,
          fillcolor: isFocused ? "rgba(220,38,38,0.28)" : c.ddRect,
          line: { width: isFocused ? 1.5 : 0, color: c.ddLine },
          layer: "below",
        });
        annotations.push({
          x: dd.end, y: dd.dd_pct, yref: "y2",
          text: `#${idx + 1} ${dd.dd_pct.toFixed(1)}%`,
          showarrow: true, arrowhead: 2, arrowsize: 0.8, arrowcolor: c.ddLine,
          ax: DATE_IDX.get(dd.end) > (state.lo + state.hi) / 2 ? -30 : 30, ay: -22 - (idx % 2) * 12,
          font: { size: 10, color: c.ddLine },
          bgcolor: c.paper, bordercolor: c.ddLine, borderwidth: 1, borderpad: 2,
        });
      });
    }

    const yaxisLeftTitle = raw ? SCHEMA.equity_axis_left.title.text : (isPct ? "区间收益率 (%)" : "区间收益 (元)");
    const layout = baseLayout(c, {
      hovermode: "x unified",
      legend: { orientation: "h", x: 0, y: 1.03, yanchor: "bottom", bgcolor: "rgba(0,0,0,0)", uirevision: state.equityMode },
      xaxis: {
        ...windowAxis(c, true), anchor: "y2",
        showspikes: true, spikemode: "across", spikethickness: 1, spikecolor: c.muted,
      },
      yaxis: {
        title: { text: yaxisLeftTitle },
        domain: [0.32, 1], automargin: true,
        gridcolor: c.grid,
        type: useLog ? "log" : "linear",
        separatethousands: true, fixedrange: true, zerolinecolor: c.muted,
      },
      yaxis2: {
        title: { text: SCHEMA.equity_axis_right.title.text, font: { color: c.ddLine } },
        tickfont: { color: c.ddLine },
        domain: [0, 0.22], side: "left", nticks: 3, zerolinecolor: c.grid,
        range: [Math.min(ddMin * 1.15, -1.0), 0],
        fixedrange: true, showgrid: false,
      },
      shapes,
      annotations,
      margin: { l: window.innerWidth < 720 ? 48 : 70, r: 36, t: window.innerWidth < 720 ? 60 : 36, b: 34 },
    });

    const el = document.getElementById("chart-equity");
    Plotly.react(el, traces, layout, linkedChartOptions);
    bindDateClick(el);
    bindWindowZoom(el);
  }

  function renderPositionChart() {
    if (!hasPlotly()) return;
    const c = themeColors();
    const tr = ATTR.timing_regime || {};
    const {dates, slice} = currentWindow;
    const mode = dates.length === 1 ? "markers" : "lines";
    const traces = [
      {
        x: dates, y: slice(D.position_ratio), type: "scatter", mode, name: "实际仓位 (%)",
        line: { color: c.accent, width: 1.8 },
        fill: "tozeroy",
        fillcolor: state.theme === "dark" ? "rgba(96,165,250,0.16)" : "rgba(37,99,235,0.12)",
        hovertemplate: "实际仓位: %{y:.2f}%<extra></extra>",
      },
    ];
    if (tr.has_dynamic_pos && tr.target_mults && tr.target_mults.length === DATES.length) {
      traces.push({
        x: dates, y: slice(tr.target_mults).map(v => v != null ? +(v * 100).toFixed(1) : null),
        type: "scatter", mode, name: "目标仓位乘数 (%)",
        line: { color: c.pos, width: 1.4, dash: "dash", shape: "hv" },
        hovertemplate: "目标乘数: %{y:.1f}%<extra></extra>",
      });
    }
    if (M.has_positions) {
      traces.push({
        x: dates, y: slice(D.holding_count), type: "scatter", mode, name: "持仓只数",
        yaxis: "y2",
        line: { color: c.bench, width: 1.3, shape: "hv" },
        hovertemplate: "持仓只数: %{y} 只<extra></extra>",
      });
    }
    const layout = baseLayout(c, {
      hovermode: "x unified",
      legend: { orientation: "h", x: 0, y: 1.13 },
      xaxis: windowAxis(c),
      yaxis: { title: { text: "仓位 (%)" }, range: [0, 105], fixedrange: true, gridcolor: c.grid },
      yaxis2: M.has_positions ? { title: { text: "持仓数" }, overlaying: "y", side: "right", showgrid: false, rangemode: "tozero", fixedrange: true } : undefined,
      shapes: [...stateBandShapes(), ...selectedDateMarkerShape(c)],
      margin: { l: 56, r: 52, t: 28, b: 34 },
    });
    const el = document.getElementById("chart-position");
    Plotly.react(el, traces, layout, linkedChartOptions);
    bindDateClick(el);
    bindWindowZoom(el);
  }

  function renderActivityChart() {
    if (!hasPlotly()) return;
    const c = themeColors();
    const {dates, slice} = currentWindow;
    const traces = state.activityMode === "count"
      ? [
          { x: dates, y: slice(D.buy_count), type: "bar", name: "买入笔数", marker: { color: c.pos }, hovertemplate: "买入: %{y} 笔<extra></extra>" },
          { x: dates, y: slice(D.sell_count), type: "bar", name: "卖出笔数", marker: { color: c.neg }, hovertemplate: "卖出: %{y} 笔<extra></extra>" },
        ]
      : [
          { x: dates, y: slice(D.turnover).map(v => +(v / 1e4).toFixed(2)), type: "bar", name: "成交额 (万元)", marker: { color: c.accent }, hovertemplate: "成交额: ¥%{y:,.2f} 万<extra></extra>" },
        ];
    const layout = baseLayout(c, {
      barmode: "stack", hovermode: "x unified", legend: { orientation: "h", x: 0, y: 1.13 },
      xaxis: windowAxis(c),
      yaxis: { title: { text: state.activityMode === "count" ? "成交笔数" : "成交额 (万元)" }, fixedrange: true, gridcolor: c.grid },
      shapes: selectedDateMarkerShape(c),
      margin: { l: 56, r: 24, t: 28, b: 34 },
    });
    const el = document.getElementById("chart-activity");
    Plotly.react(el, traces, layout, linkedChartOptions);
    bindDateClick(el);
    bindWindowZoom(el);
  }

  // ===== 3. Returns & Native Calendar =====
  function renderAnnualChart() {
    if (!hasPlotly()) return;
    const c = themeColors();
    const rows = DATA.annual || [];
    const years = rows.map(r => String(r.year));
    const stratVals = rows.map(r => r.strategy);
    const traces = [{
      x: years, y: stratVals, type: "bar", name: "策略年收益 (%)",
      marker: { color: stratVals.map(v => v >= 0 ? c.pos : c.neg) },
      text: stratVals.map(v => `${v >= 0 ? "+" : ""}${v.toFixed(1)}%`),
      textposition: "outside",
      hovertemplate: "%{x}年 策略: %{y:+.2f}%<extra></extra>",
    }];
    if (rows.some(r => r.benchmark != null)) {
      const bVals = rows.map(r => r.benchmark);
      traces.push({
        x: years, y: bVals, type: "bar", name: `基准 (${M.benchmark})`,
        marker: { color: c.bench, opacity: 0.78 },
        text: bVals.map(v => v != null ? `${v >= 0 ? "+" : ""}${v.toFixed(1)}%` : ""),
        textposition: "outside",
        hovertemplate: "%{x}年 基准: %{y:+.2f}%<extra></extra>",
      });
    }
    const layout = baseLayout(c, {
      barmode: "group", legend: { orientation: "h", x: 0, y: 1.1 },
      xaxis: { title: { text: "年份" }, type: "category" },
      yaxis: { title: { text: "复利收益 (%)" }, gridcolor: c.grid, zerolinecolor: c.muted },
      margin: { l: 58, r: 20, t: 34, b: 42 },
    });
    const el = document.getElementById("chart-annual");
    Plotly.react(el, traces, layout, { responsive: true, displaylogo: false });
    if (!el._clickBound) {
      el._clickBound = true;
      el.on("plotly_click", ev => {
        if (!ev || !ev.points || !ev.points.length) return;
        applyRangePreset("y:" + String(ev.points[0].x));
        document.getElementById("sec-curves").scrollIntoView({ behavior: "smooth" });
      });
    }
  }

  function renderMonthlyHeatmap() {
    if (!hasPlotly()) return;
    const c = themeColors();
    const mon = DATA.monthly || { years: [], months: [], matrix: [] };
    const years = mon.years || [];
    const months = mon.months || [];
    const matrix = mon.matrix || [];
    const textMatrix = matrix.map(row => row.map(v => v == null ? "" : `${v >= 0 ? "+" : ""}${v.toFixed(1)}%`));
    const hoverMatrix = matrix.map((row, yi) => row.map((v, mi) =>
      v == null ? `${years[yi]}-${String(months[mi]).padStart(2, "0")}: 无交易`
                : `${years[yi]}年${months[mi]}月: ${v >= 0 ? "+" : ""}${v.toFixed(2)}%`
    ));
    const trace = {
      type: "heatmap", z: matrix, x: months.map(m => `${m}月`), y: years.map(String),
      text: textMatrix, texttemplate: "%{text}", textfont: { size: 10.5, color: "#0f172a" },
      customdata: hoverMatrix, hovertemplate: "%{customdata}<extra></extra>",
      colorscale: [[0.0, "#16a34a"], [0.5, "#fef9c3"], [1.0, "#dc2626"]],
      zmid: 0, xgap: 2, ygap: 2, colorbar: { title: { text: "收益(%)" }, thickness: 12 },
    };
    const layout = baseLayout(c, {
      xaxis: { title: { text: "月份" }, side: "bottom" },
      yaxis: { title: { text: "年份" }, type: "category", autorange: SCHEMA.monthly_yaxis.autorange },
      margin: { l: 56, r: 64, t: 18, b: 42 },
    });
    const el = document.getElementById("chart-monthly");
    Plotly.react(el, [trace], layout, { responsive: true, displaylogo: false });
    if (!el._clickBound) {
      el._clickBound = true;
      el.on("plotly_click", ev => {
        if (!ev || !ev.points || !ev.points.length) return;
        const pt = ev.points[0];
        const prefix = `${String(pt.y)}-${String(pt.x).replace("月", "").padStart(2, "0")}-`;
        const inMonth = DATES.filter(d => d.startsWith(prefix));
        if (inMonth.length) {
          setCustomRange([inMonth[0], inMonth[inMonth.length - 1]], null);
          selectDay(inMonth[inMonth.length - 1], false);
          document.getElementById("sec-curves").scrollIntoView({ behavior: "smooth" });
        }
      });
    }
  }

  function formatCalendarLabel(raw) {
    if (raw === null || raw === undefined || isNaN(raw)) return "";
    return raw.toFixed(1) + '%';
  }
  function calendarCellStyle(pct, maxAbsLog) {
    const k = 0.25;
    const t = Math.sign(pct) * Math.log1p(Math.abs(pct) / k);
    const norm = maxAbsLog > 0 ? Math.min(1, Math.abs(t) / maxAbsLog) : 0;
    const dark = state.theme === "dark";
    if (Math.abs(pct) < 1e-6) return { bg: dark ? "#1e293b" : "#f1f5f9", fg: dark ? "#94a3b8" : "#475569" };
    const alpha = 0.14 + norm * 0.78;
    if (pct > 0) {
      return {
        bg: dark ? `rgba(239,68,68,${alpha.toFixed(2)})` : `rgba(220,38,38,${alpha.toFixed(2)})`,
        fg: norm > 0.56 ? "#ffffff" : (dark ? "#fee2e2" : "#7f1d1d"),
      };
    }
    return {
      bg: dark ? `rgba(34,197,94,${alpha.toFixed(2)})` : `rgba(22,163,74,${alpha.toFixed(2)})`,
      fg: norm > 0.56 ? "#ffffff" : (dark ? "#dcfce7" : "#14532d"),
    };
  }
  function renderDailyCalendar() {
    const container = document.getElementById("calendar-container");
    if (!container || !DATES.length) {
      if (container) container.innerHTML = `<div class="empty-state">无日收益数据</div>`;
      return;
    }
    const k = 0.25;
    let maxAbsLog = 0.0;
    for (const r of D.daily_returns_pct) {
      const lv = Math.log1p(Math.abs(r || 0) / k);
      if (lv > maxAbsLog) maxAbsLog = lv;
    }
    const years = [...new Set(DATES.map(d => Number(d.slice(0, 4))))].sort((a, b) => a - b);
    const dowLabels = ["一", "", "三", "", "五", "", "日"];
    container.innerHTML = years.map(yr => {
      const yearDates = DATES.filter(d => d.startsWith(yr + "-"));
      let upDays = 0, downDays = 0;
      for (const yd of yearDates) {
        const rv = D.daily_returns_pct[DATE_IDX.get(yd)] || 0;
        if (rv > 1e-6) upDays++; else if (rv < -1e-6) downDays++;
      }
      const annRow = (DATA.annual || []).find(a => a.year === yr);
      const annText = annRow ? `全年复利 ${fmtSignedPct(annRow.strategy, 2)}` : "";
      const jan1 = new Date(Date.UTC(yr, 0, 1));
      const dec31 = new Date(Date.UTC(yr, 11, 31));
      const startDow = (jan1.getUTCDay() + 6) % 7;
      const totalDays = Math.round((dec31 - jan1) / 86400000) + 1;
      const totalCols = Math.ceil((startDow + totalDays) / 7);
      const monthCols = Array(totalCols).fill("");
      for (let m = 0; m < 12; m++) {
        const dayOffset = Math.round((new Date(Date.UTC(yr, m, 1)) - jan1) / 86400000);
        const col = Math.floor((startDow + dayOffset) / 7);
        if (col >= 0 && col < totalCols && !monthCols[col]) monthCols[col] = (m + 1) + "月";
      }
      const monthRowHtml = `<div></div>` + monthCols.map(lbl => `<div>${lbl}</div>`).join("");
      const cells = dowLabels.map(lbl => `<div class="cal-dow">${lbl}</div>`);
      for (let slot = 0; slot < totalCols * 7; slot++) {
        const dayOffset = slot - startDow;
        if (dayOffset < 0 || dayOffset >= totalDays) {
          cells.push(`<div class="cal-cell cal-empty"></div>`);
          continue;
        }
        const ds = new Date(Date.UTC(yr, 0, 1 + dayOffset)).toISOString().slice(0, 10);
        const idx = DATE_IDX.get(ds);
        if (idx == null) {
          cells.push(`<div class="cal-cell cal-holiday" title="${ds} 休市"></div>`);
          continue;
        }
        const r = D.daily_returns_pct[idx] || 0;
        const sty = calendarCellStyle(r, maxAbsLog);
        const label = state.calShowLabels ? formatCalendarLabel(r) : "";
        const isSel = state.highlightSelectedDate && state.selectedDate === ds;
        const isDim = state.calHighlightBig && Math.abs(r) < 2.0;
        cells.push(
          `<div class="cal-cell cal-trade${isSel ? " cal-selected" : ""}${isDim ? " cal-dimmed" : ""}" ` +
          `data-cal-date="${ds}" style="background:${sty.bg};color:${sty.fg};">${label}</div>`
        );
      }
      const colTemplate = `24px repeat(${totalCols}, minmax(22px, 1fr))`;
      return `<div class="cal-year-block">
        <div class="cal-year-head">
          <span>${yr} 年 <span style="font-weight:500;color:var(--text-muted);margin-left:8px;">上涨 ${upDays} 天 · 下跌 ${downDays} 天 · 胜率 ${(yearDates.length ? (upDays / yearDates.length * 100).toFixed(1) : "0.0")}%</span></span>
          <span class="${annRow ? pnlClass(annRow.strategy) : ""}">${annText}</span>
        </div>
        <div class="cal-months-row" style="grid-template-columns:${colTemplate};">${monthRowHtml}</div>
        <div class="cal-grid" style="grid-template-columns:${colTemplate};">${cells.join("")}</div>
      </div>`;
    }).join("");
  }

  // ===== 4. Five-Dimensional Attribution Workbench =====
  function renderActiveAttrTab() {
    document.querySelectorAll("#attr-tabs .tab-btn").forEach(b => b.classList.toggle("active", b.dataset.attrTab === state.attrTab));
    document.querySelectorAll(".attr-pane").forEach(p => p.classList.toggle("active", p.id === "attr-pane-" + state.attrTab));
    if (state.attrTab === "stocks") renderAttrStocksAndConcentration();
    else if (state.attrTab === "period") renderPeriodAttribution();
    else if (state.attrTab === "roundtrips") { renderRoundtripsAttribution(); renderSlippageAnalysis(); }
    else if (state.attrTab === "timing") renderTimingAndRegimeAttribution();
    else if (state.attrTab === "industry") renderIndustryAndStyleAttribution();
    else if (state.attrTab === "execution") renderExecutionAndCashDrag();
  }

  // --- 4.1 Stocks + Pareto Concentration + Ex-Top-N ---
  function renderAttrStocksAndConcentration() {
    renderPnlChart();
    const conc = ATTR.concentration || {};
    const kpiEl = document.getElementById("conc-kpis");
    const top3Names = (conc.top3_codes || []).map(x => `${x.name || x.code}(${fmtMoney(x.pnl)})`).join(" / ");
    kpiEl.innerHTML = [
      { l: "盈利 / 亏损标的数", v: `${conc.positive_stock_count || 0} / ${conc.negative_stock_count || 0}`, c: "" },
      { l: "Top 3 盈利占比", v: conc.top3_gross_share_pct != null ? conc.top3_gross_share_pct.toFixed(1) + "%" : "-", c: "" },
      { l: "Top 5 盈利占比", v: conc.top5_gross_share_pct != null ? conc.top5_gross_share_pct.toFixed(1) + "%" : "-", c: "" },
      { l: "Top 10 盈利占比", v: conc.top10_gross_share_pct != null ? conc.top10_gross_share_pct.toFixed(1) + "%" : "-", c: "" },
      { l: "剔除 Top 3 后收益", v: fmtSignedPct(conc.ex_top3_final_return_pct, 2), c: pnlClass(conc.ex_top3_final_return_pct) },
      { l: "剔除 Top 5 后收益", v: fmtSignedPct(conc.ex_top5_final_return_pct, 2), c: pnlClass(conc.ex_top5_final_return_pct) },
      { l: "前 3 贡献标的", v: top3Names || "-", c: "", small: true },
    ].map(k => `<div class="day-kpi"><div class="day-kpi-l">${k.l}</div><div class="day-kpi-v ${k.c}" style="${k.small ? "font-size:12px;font-weight:600;" : ""}">${escHtml(k.v)}</div></div>`).join("");

    if (!hasPlotly()) return;
    const c = themeColors();
    const pareto = (conc.pareto || []).slice(0, 20);
    const pEl = document.getElementById("chart-pareto");
    if (!pareto.length) {
      pEl.innerHTML = `<div class="empty-state">暂无盈利标的分布数据</div>`;
    } else {
      const codes = pareto.map(x => x.code);
      const xLbls = pareto.map(x => `${x.code.split(".")[0]}<br>${x.name || ""}`);
      Plotly.react(pEl, [
        {
          x: xLbls, y: pareto.map(x => x.pnl), type: "bar", name: "单标的盈利(元)",
          marker: { color: c.pos, opacity: 0.85 },
          hovertemplate: "<b>%{x}</b><br>盈利: ¥%{y:,.2f}<extra></extra>",
        },
        {
          x: xLbls, y: pareto.map(x => x.cum_pct), type: "scatter", mode: "lines+markers",
          name: "累积占总盈利%", yaxis: "y2",
          line: { color: c.accent, width: 2 }, marker: { size: 5 },
          hovertemplate: "累积贡献: %{y:.1f}%<extra></extra>",
        },
      ], baseLayout(c, {
        legend: { orientation: "h", x: 0, y: 1.15 },
        xaxis: { tickangle: -40, automargin: true },
        yaxis: { title: { text: "盈利 (元)" }, gridcolor: c.grid },
        yaxis2: { title: { text: "累积占比 (%)" }, overlaying: "y", side: "right", range: [0, 105], showgrid: false },
        margin: { l: 64, r: 52, t: 28, b: 64 },
      }, true), { responsive: true, displaylogo: false });
      if (!pEl._clickBound) {
        pEl._clickBound = true;
        pEl.on("plotly_click", ev => {
          if (!ev || !ev.points || !ev.points.length) return;
          const code = pEl._codes && pEl._codes[ev.points[0].pointIndex];
          if (code) openStockDrawer(code);
        });
      }
      pEl._codes = codes;
    }

    const exEl = document.getElementById("chart-extop");
    if (!DATES.length || !(conc.ex_top3_returns_pct || []).length) {
      exEl.innerHTML = `<div class="empty-state">无去极值曲线数据</div>`;
    } else {
      const traces = [
        { x: DATES, y: D.returns_pct, type: "scatter", mode: "lines", name: "原始策略 (%)", line: { color: c.accent, width: 2.2 } },
        { x: DATES, y: conc.ex_top3_returns_pct, type: "scatter", mode: "lines", name: `剔除 Top 3 (${fmtSignedPct(conc.ex_top3_final_return_pct, 1)})`, line: { color: c.pos, width: 1.8, dash: "dash" } },
        { x: DATES, y: conc.ex_top5_returns_pct, type: "scatter", mode: "lines", name: `剔除 Top 5 (${fmtSignedPct(conc.ex_top5_final_return_pct, 1)})`, line: { color: c.excess, width: 1.7, dash: "dot" } },
      ];
      if (M.has_benchmark) {
        traces.push({ x: DATES, y: D.benchmark_returns_pct, type: "scatter", mode: "lines", name: `基准 (${M.benchmark})`, line: { color: c.bench, width: 1.3 } });
      }
      Plotly.react(exEl, traces, baseLayout(c, {
        hovermode: "x unified", legend: { orientation: "h", x: 0, y: 1.15 },
        xaxis: { gridcolor: c.grid }, yaxis: { title: { text: "累计收益 (%)" }, gridcolor: c.grid },
        margin: { l: 58, r: 22, t: 28, b: 36 },
      }, true), { responsive: true, displaylogo: false });
    }
  }

  function renderPnlChart() {
    if (!hasPlotly()) return;
    const c = themeColors();
    const el = document.getElementById("chart-pnl");
    if (!INSTRUMENTS.length) {
      el.innerHTML = `<div class="empty-state">暂无分标的交易归因数据</div>`;
      return;
    }
    const metric = state.pnlMetric;
    const sorted = [...INSTRUMENTS].sort((a, b) => (b[metric] || 0) - (a[metric] || 0));
    let slice = sorted;
    if (state.pnlScope === "extremes") {
      if ((metric === "pnl" || metric === "total_pnl") && sorted.length > 30) {
        slice = [...sorted.slice(0, 15), ...sorted.slice(-15)];
      } else {
        slice = sorted.slice(0, 30);
      }
    } else if (state.pnlScope === "top20") slice = sorted.slice(0, 20);
    else if (state.pnlScope === "bottom20") slice = sorted.slice(-20).reverse();

    const xLabels = slice.map(item => `${item.code.split(".")[0]}${item.name ? "<br>" + item.name : ""}`);
    const yVals = slice.map(item => item[metric] || 0);
    const codes = slice.map(item => item.code);
    const isPnlMetric = metric === "pnl" || metric === "total_pnl";
    const colors = isPnlMetric ? yVals.map(v => v >= 0 ? c.pos : c.neg) : yVals.map(() => c.accent);
    const textVals = slice.length <= 35 ? yVals.map(v => metric === "buy_count" ? String(v) : fmtMoney(v)) : undefined;
    const yTitleMap = { total_pnl: "总盈亏含浮盈 (元)", pnl: "已实现盈亏 (元)", buy_count: "开仓次数", turnover: "总成交额 (元)" };

    Plotly.react(el, [{
      type: "bar", x: xLabels, y: yVals, marker: { color: colors }, text: textVals, textposition: "outside",
      customdata: slice.map(it => [
        it.code, it.name || "-", it.industry || "-", fmtNum(it.total_pnl, 2), fmtNum(it.pnl, 2),
        it.buy_count, it.sell_count, it.win_rate != null ? it.win_rate.toFixed(1) + "%" : "-", it.holding_days
      ]),
      hovertemplate:
        "<b>%{customdata[0]} %{customdata[1]}</b> [%{customdata[2]}]<br>" +
        "总盈亏(含浮盈): ¥%{customdata[3]} · 已实现: ¥%{customdata[4]}<br>" +
        "买入/卖出: %{customdata[5]} / %{customdata[6]} 次 · 胜率 %{customdata[7]} · 持有 %{customdata[8]} 日<extra></extra>",
    }], baseLayout(c, {
      xaxis: { tickangle: slice.length > 22 ? -45 : 0, automargin: true },
      yaxis: { title: { text: yTitleMap[metric] || "" }, gridcolor: c.grid, zerolinecolor: c.muted },
      margin: { l: 72, r: 22, t: 26, b: 68 },
    }), { responsive: true, displaylogo: false });
    if (!el._clickBound) {
      el._clickBound = true;
      el.on("plotly_click", ev => {
        if (!ev || !ev.points || !ev.points.length) return;
        const code = el._currentCodes && el._currentCodes[ev.points[0].pointIndex];
        if (code) openStockDrawer(code);
      });
    }
    el._currentCodes = codes;
  }

  // --- 4.2 Period & Drawdown Attribution (Exact client-side calculation for ANY interval!) ---
  function renderPeriodPresets() {
    const btns = [];
    (DATA.drawdowns || []).forEach(dd => {
      btns.push({ label: `#${dd.rank}回撤 (${dd.dd_pct.toFixed(1)}%)`, s: dd.start, e: dd.end });
    });
    const years = [...new Set(DATES.map(d => d.slice(0, 4)))];
    years.forEach(yr => {
      const inY = DATES.filter(d => d.startsWith(yr + "-"));
      if (inY.length) btns.push({ label: yr + "年", s: inY[0], e: inY[inY.length - 1] });
    });
    if (DATES.length) btns.push({ label: "全区间", s: DATES[0], e: DATES[DATES.length - 1] });
    document.getElementById("period-presets").innerHTML = btns.map(b =>
      `<button type="button" class="btn btn-sm" data-p-start="${b.s}" data-p-end="${b.e}">${escHtml(b.label)}</button>`
    ).join("");
  }

  function renderPeriodAttribution() {
    if (!DATES.length) return;
    let sDate = state.periodStart || DATES[0];
    let eDate = state.periodEnd || DATES[DATES.length - 1];
    if (sDate > eDate) [sDate, eDate] = [eDate, sDate];
    document.getElementById("period-start").value = sDate;
    document.getElementById("period-end").value = eDate;

    const sIdx = DATES.findIndex(d => d >= sDate);
    let eIdx = -1;
    for (let i = DATES.length - 1; i >= 0; i--) { if (DATES[i] <= eDate) { eIdx = i; break; } }
    if (sIdx < 0 || eIdx < 0 || sIdx > eIdx) {
      document.getElementById("period-kpis").innerHTML = `<div class="empty-state">所选区间无交易日数据</div>`;
      return;
    }

    const prevIdx = sIdx - 1;
    const prevDate = prevIdx >= 0 ? DATES[prevIdx] : null;
    const endDate = DATES[eIdx];
    const startVal = prevIdx >= 0 ? D.total_value[prevIdx] : M.initial_cash;
    const endVal = D.total_value[eIdx];
    const periodPnl = endVal - startVal;
    const periodRet = startVal > 0 ? (endVal / startVal - 1) * 100 : 0;

    let benchRet = null, avgPos = 0, betaContrib = null, timingContrib = null, alphaContrib = null, excessRet = null;
    const daysCount = eIdx - sIdx + 1;
    for (let i = sIdx; i <= eIdx; i++) avgPos += (D.position_ratio[i] || 0);
    avgPos /= daysCount;
    if (M.has_benchmark && D.benchmark_value.length) {
      const bStart = prevIdx >= 0 ? D.benchmark_value[prevIdx] : M.initial_cash;
      const bEnd = D.benchmark_value[eIdx];
      if (bStart > 0 && bEnd != null) {
        benchRet = (bEnd / bStart - 1) * 100;
        excessRet = periodRet - benchRet;
        const w = avgPos / 100;
        betaContrib = w * benchRet;
        timingContrib = (w - 1) * benchRet;
        alphaContrib = periodRet - betaContrib;
      }
    }

    document.getElementById("period-kpis").innerHTML = [
      { l: "分析区间", v: `${DATES[sIdx]} → ${endDate} (${daysCount}日)`, c: "", small: true },
      { l: "区间盈亏", v: "¥" + fmtMoney(periodPnl), c: pnlClass(periodPnl) },
      { l: "策略区间收益", v: fmtSignedPct(periodRet, 2), c: pnlClass(periodRet) },
      { l: "基准区间收益", v: benchRet != null ? fmtSignedPct(benchRet, 2) : "-", c: pnlClass(benchRet) },
      { l: "区间超额收益", v: excessRet != null ? fmtSignedPct(excessRet, 2) : "-", c: pnlClass(excessRet) },
      { l: "平均仓位", v: avgPos.toFixed(1) + "%", c: "" },
      { l: "纯选股 Alpha", v: alphaContrib != null ? fmtSignedPct(alphaContrib, 2) : "-", c: pnlClass(alphaContrib) },
      { l: "仓位择时贡献", v: timingContrib != null ? fmtSignedPct(timingContrib, 2) : "-", c: pnlClass(timingContrib) },
    ].map(k => `<div class="day-kpi"><div class="day-kpi-l">${k.l}</div><div class="day-kpi-v ${k.c}" style="${k.small ? "font-size:12.5px;" : ""}">${escHtml(k.v)}</div></div>`).join("");

    // 精确区间单标的 PnL = MV(end) - MV(prev) + sum(Sell) - sum(Buy) - sum(Fee)
    const startMv = new Map();
    if (prevDate && POSITIONS[prevDate]) {
      for (const r of POSITIONS[prevDate]) startMv.set(r[0], r[4] || 0);
    }
    const endMv = new Map();
    if (POSITIONS[endDate]) {
      for (const r of POSITIONS[endDate]) endMv.set(r[0], r[4] || 0);
    }
    const cashFlow = new Map();
    const feesMap = new Map();
    const buyAmt = new Map();
    const sellAmt = new Map();
    for (const tr of TRADES) {
      const td = tr[0];
      if (td < DATES[sIdx] || td > endDate) continue;
      const code = tr[2], side = tr[3], turn = tr[6], fee = tr[9];
      const cf = side < 0 ? (turn - fee) : (-turn - fee);
      cashFlow.set(code, (cashFlow.get(code) || 0) + cf);
      feesMap.set(code, (feesMap.get(code) || 0) + fee);
      if (side > 0) buyAmt.set(code, (buyAmt.get(code) || 0) + turn);
      else sellAmt.set(code, (sellAmt.get(code) || 0) + turn);
    }
    const allCodes = new Set([...startMv.keys(), ...endMv.keys(), ...cashFlow.keys()]);
    const stockRows = [];
    const indMap = new Map();
    for (const code of allCodes) {
      const sMv = startMv.get(code) || 0;
      const eMv = endMv.get(code) || 0;
      const cf = cashFlow.get(code) || 0;
      const pnl = eMv - sMv + cf;
      if (Math.abs(pnl) < 0.01 && sMv === 0 && eMv === 0) continue;
      const ind = INDUSTRIES[code] || "其他/未分类";
      indMap.set(ind, (indMap.get(ind) || 0) + pnl);
      stockRows.push({
        code, name: NAMES[code] || "", industry: ind,
        start_mv: sMv, end_mv: eMv, buy: buyAmt.get(code) || 0, sell: sellAmt.get(code) || 0,
        fee: feesMap.get(code) || 0, pnl, contrib_pct: startVal > 0 ? pnl / startVal * 100 : 0,
      });
    }
    stockRows.sort((a, b) => a.pnl - b.pnl);

    const tableWrap = document.getElementById("period-table-wrap");
    if (!stockRows.length) {
      tableWrap.innerHTML = `<div class="empty-state">该区间无持仓与交易记录</div>`;
    } else {
      tableWrap.innerHTML = `<table class="data-table">
        <thead><tr>
          <th>标的</th><th>行业</th><th class="num">期初市值</th><th class="num">期末市值</th>
          <th class="num">区间买入</th><th class="num">区间卖出</th><th class="num">费用</th>
          <th class="num">区间盈亏 (元)</th><th class="num">净值贡献%</th>
        </tr></thead>
        <tbody>${stockRows.slice(0, 120).map(r => `<tr>
          <td>${codeLabelHtml(r.code)}</td>
          <td><span class="badge badge-ind">${escHtml(r.industry)}</span></td>
          <td class="num">${fmtNum(r.start_mv, 0)}</td>
          <td class="num">${fmtNum(r.end_mv, 0)}</td>
          <td class="num">${fmtNum(r.buy, 0)}</td>
          <td class="num">${fmtNum(r.sell, 0)}</td>
          <td class="num">${fmtNum(r.fee, 2)}</td>
          <td class="num ${pnlClass(r.pnl)}">${fmtNum(r.pnl, 2)}</td>
          <td class="num ${pnlClass(r.contrib_pct)}">${fmtSignedPct(r.contrib_pct, 2)}</td>
        </tr>`).join("")}</tbody>
      </table>`;
    }

    if (!hasPlotly()) return;
    const c = themeColors();
    const sEl = document.getElementById("chart-period-stocks");
    const worst10 = stockRows.filter(r => r.pnl < 0).slice(0, 10);
    const best10 = stockRows.filter(r => r.pnl > 0).slice(-10).reverse();
    const combined = [...worst10, ...best10.reverse()];
    if (!combined.length) {
      sEl.innerHTML = `<div class="empty-state">无个股区间盈亏</div>`;
    } else {
      const yLbls = combined.map(r => `${r.name || r.code} (${r.code.split(".")[0]})`);
      const codes = combined.map(r => r.code);
      Plotly.react(sEl, [{
        type: "bar", orientation: "h", y: yLbls, x: combined.map(r => r.pnl),
        marker: { color: combined.map(r => r.pnl >= 0 ? c.pos : c.neg) },
        text: combined.map(r => fmtMoney(r.pnl)), textposition: "outside",
        hovertemplate: "<b>%{y}</b><br>区间盈亏: ¥%{x:,.2f}<extra></extra>",
      }], baseLayout(c, {
        xaxis: { title: { text: "区间盈亏 (元)" }, gridcolor: c.grid, zerolinecolor: c.muted },
        yaxis: { automargin: true },
        margin: { l: 120, r: 58, t: 16, b: 40 },
      }, true), { responsive: true, displaylogo: false });
      if (!sEl._clickBound) {
        sEl._clickBound = true;
        sEl.on("plotly_click", ev => {
          if (!ev || !ev.points || !ev.points.length) return;
          const code = sEl._codes && sEl._codes[ev.points[0].pointIndex];
          if (code) openStockDrawer(code);
        });
      }
      sEl._codes = codes;
    }

    const iEl = document.getElementById("chart-period-industries");
    const indRows = [...indMap.entries()].map(([ind, pnl]) => ({ ind, pnl })).sort((a, b) => a.pnl - b.pnl);
    if (!indRows.length) {
      iEl.innerHTML = `<div class="empty-state">无行业分类数据</div>`;
    } else {
      const showInd = indRows.length > 16 ? [...indRows.slice(0, 8), ...indRows.slice(-8)] : indRows;
      Plotly.react(iEl, [{
        type: "bar", orientation: "h", y: showInd.map(r => r.ind), x: showInd.map(r => r.pnl),
        marker: { color: showInd.map(r => r.pnl >= 0 ? c.pos : c.neg) },
        text: showInd.map(r => fmtMoney(r.pnl)), textposition: "outside",
        hovertemplate: "<b>%{y}</b><br>区间行业盈亏: ¥%{x:,.2f}<extra></extra>",
      }], baseLayout(c, {
        xaxis: { title: { text: "区间盈亏 (元)" }, gridcolor: c.grid, zerolinecolor: c.muted },
        yaxis: { automargin: true },
        margin: { l: 92, r: 58, t: 16, b: 40 },
      }, true), { responsive: true, displaylogo: false });
    }
  }

  // --- 4.3 Roundtrips + Slippage Stress Test ---
  function renderRoundtripsAttribution() {
    const rt = ATTR.roundtrips || {};
    const exec = ATTR.execution || {};
    const cd = exec.cash_drag || {};
    document.getElementById("rt-kpis").innerHTML = [
      { l: "总持仓回合数", v: `${rt.total_count || 0} (在持 ${rt.open_count || 0})`, c: "" },
      { l: "回合胜率", v: fmtNum(rt.win_rate, 2) + "%", c: "" },
      { l: "平均持有天数", v: `${fmtNum(rt.avg_hold_days, 1)} 天`, c: "" },
      { l: "盈利 / 亏损均持仓", v: `${fmtNum(rt.avg_win_hold_days, 1)} / ${fmtNum(rt.avg_loss_hold_days, 1)} 天`, c: "" },
      { l: "盈利回合均收益", v: fmtSignedPct(rt.avg_win_return_pct, 2), c: "pos" },
      { l: "亏损回合均收益", v: fmtSignedPct(rt.avg_loss_return_pct, 2), c: "neg" },
      { l: "年化双边换手率", v: `${fmtNum(cd.annualized_turnover, 1)} 倍`, c: "" },
    ].map(k => `<div class="day-kpi"><div class="day-kpi-l">${k.l}</div><div class="day-kpi-v ${k.c}">${escHtml(k.v)}</div></div>`).join("");

    const buckets = rt.buckets || [];
    document.getElementById("rt-buckets-table").innerHTML = !buckets.length
      ? `<div class="empty-state">暂无回合统计数据</div>`
      : `<table class="data-table">
          <thead><tr>
            <th>持有时长分桶</th><th class="num">回合数</th><th class="num">胜率</th>
            <th class="num">平均收益%</th><th class="num">平均最大浮亏(MAE)</th>
            <th class="num">平均最大浮盈(MFE)</th><th class="num">分桶总盈亏 (元)</th>
          </tr></thead>
          <tbody>${buckets.map(b => `<tr>
            <td><b>${escHtml(b.label)}</b></td>
            <td class="num">${b.count}</td>
            <td class="num">${b.win_rate.toFixed(1)}%</td>
            <td class="num ${pnlClass(b.avg_return_pct)}">${fmtSignedPct(b.avg_return_pct, 2)}</td>
            <td class="num neg">${b.avg_mae_pct.toFixed(2)}%</td>
            <td class="num pos">+${b.avg_mfe_pct.toFixed(2)}%</td>
            <td class="num ${pnlClass(b.total_pnl)}">${fmtNum(b.total_pnl, 2)}</td>
          </tr>`).join("")}</tbody>
        </table>`;

    if (!hasPlotly()) return;
    const c = themeColors();
    const bEl = document.getElementById("chart-rt-buckets");
    if (buckets.length) {
      Plotly.react(bEl, [
        {
          x: buckets.map(b => b.label), y: buckets.map(b => b.total_pnl), type: "bar", name: "总盈亏 (元)",
          marker: { color: buckets.map(b => b.total_pnl >= 0 ? c.pos : c.neg) },
          text: buckets.map(b => fmtMoney(b.total_pnl)), textposition: "outside",
        },
        {
          x: buckets.map(b => b.label), y: buckets.map(b => b.win_rate), type: "scatter", mode: "lines+markers",
          name: "胜率 (%)", yaxis: "y2", line: { color: c.accent, width: 2 }, marker: { size: 7 },
        },
      ], baseLayout(c, {
        legend: { orientation: "h", x: 0, y: 1.16 },
        yaxis: { title: { text: "总盈亏 (元)" }, gridcolor: c.grid },
        yaxis2: { title: { text: "胜率 (%)" }, overlaying: "y", side: "right", range: [0, 100], showgrid: false },
        margin: { l: 64, r: 48, t: 28, b: 36 },
      }, true), { responsive: true, displaylogo: false });
    }

    const mEl = document.getElementById("chart-rt-mae");
    const items = rt.items || [];
    if (!items.length) {
      mEl.innerHTML = `<div class="empty-state">暂无回合散点数据</div>`;
    } else {
      const codes = items.map(it => it[0]);
      Plotly.react(mEl, [{
        type: "scatter", mode: "markers",
        x: items.map(it => it[7]), // mae_pct
        y: items.map(it => it[6]), // return_pct
        marker: {
          size: items.map(it => Math.max(5, Math.min(15, Math.sqrt((it[4] || 1e5) / 1e5) * 4))),
          color: items.map(it => it[5] >= 0 ? c.pos : c.neg),
          opacity: 0.68,
        },
        customdata: items.map(it => [it[0], NAMES[it[0]] || "", it[1], it[2], it[3], fmtMoney(it[5])]),
        hovertemplate: "<b>%{customdata[0]} %{customdata[1]}</b><br>%{customdata[2]} → %{customdata[3]} (%{customdata[4]}天)<br>最大浮亏 MAE: %{x:.2f}% · 最终收益: %{y:+.2f}%<br>盈亏: ¥%{customdata[5]}<extra></extra>",
      }], baseLayout(c, {
        xaxis: { title: { text: "持有期最大浮亏 MAE (%)" }, gridcolor: c.grid, zerolinecolor: c.muted },
        yaxis: { title: { text: "回合最终收益 (%)" }, gridcolor: c.grid, zerolinecolor: c.muted },
        margin: { l: 58, r: 22, t: 18, b: 42 },
      }, true), { responsive: true, displaylogo: false });
      if (!mEl._clickBound) {
        mEl._clickBound = true;
        mEl.on("plotly_click", ev => {
          if (!ev || !ev.points || !ev.points.length) return;
          const code = mEl._codes && mEl._codes[ev.points[0].pointIndex];
          if (code) openStockDrawer(code);
        });
      }
      mEl._codes = codes;
    }
  }

  function renderSlippageAnalysis() {
    const bps = state.slipBps;
    document.getElementById("slip-bps-val").textContent = `${bps} bps`;
    document.getElementById("slip-pct-val").textContent = (bps / 10).toFixed(1);
    document.querySelectorAll("#slip-presets .seg-btn").forEach(b => b.classList.toggle("active", Number(b.dataset.bps) === bps));
    if (!DATES.length) return;

    const rate = bps / 10000.0;
    let eq = 1.0, peak = 1.0, mdd = 0.0, totalSlipCost = 0.0;
    const adjRets = [];
    const adjRetPct = [];
    for (let i = 0; i < DATES.length; i++) {
      const tv = D.total_value[i] || M.initial_cash;
      const prevTv = i > 0 ? (D.total_value[i - 1] || M.initial_cash) : M.initial_cash;
      const dayTurn = D.turnover[i] || 0;
      const slipCost = dayTurn * rate;
      totalSlipCost += slipCost;
      const baseR = (D.daily_returns_pct[i] || 0) / 100.0;
      const dragR = prevTv > 0 ? (slipCost / prevTv) : 0;
      const rAdj = Math.max(-0.99, baseR - dragR);
      adjRets.push(rAdj);
      eq *= (1.0 + rAdj);
      if (eq > peak) peak = eq;
      const dd = (eq - peak) / peak * 100.0;
      if (dd < mdd) mdd = dd;
      adjRetPct.push(+( (eq - 1.0) * 100.0 ).toFixed(2));
    }
    const years = DATES.length / 250.0;
    const finalRet = (eq - 1.0) * 100.0;
    const annRet = years > 0 && eq > 0 ? (Math.pow(eq, 1.0 / years) - 1.0) * 100.0 : 0.0;
    const meanR = adjRets.reduce((a, b) => a + b, 0) / Math.max(1, adjRets.length);
    const variance = adjRets.reduce((a, b) => a + (b - meanR) ** 2, 0) / Math.max(1, adjRets.length - 1);
    const vol = Math.sqrt(variance) * Math.sqrt(250);
    const sharpe = vol > 1e-9 ? ((annRet / 100.0) - 0.04) / vol : 0.0;
    const origRet = D.returns_pct[D.returns_pct.length - 1] || 0;

    document.getElementById("slip-kpis").innerHTML = [
      { l: "原始总收益 (0 bps)", v: fmtSignedPct(origRet, 2), c: pnlClass(origRet) },
      { l: `含 ${bps} bps 滑点总收益`, v: fmtSignedPct(finalRet, 2), c: pnlClass(finalRet) },
      { l: "滑点后年化收益", v: fmtSignedPct(annRet, 2), c: pnlClass(annRet) },
      { l: "滑点后最大回撤", v: fmtNum(mdd, 2) + "%", c: "neg" },
      { l: "滑点后夏普比率", v: fmtNum(sharpe, 3), c: sharpe >= 1 ? "pos" : "" },
      { l: "累计滑点估算损耗", v: "¥" + fmtMoney(totalSlipCost), c: "neg" },
    ].map(k => `<div class="day-kpi"><div class="day-kpi-l">${k.l}</div><div class="day-kpi-v ${k.c}">${escHtml(k.v)}</div></div>`).join("");

    if (!hasPlotly()) return;
    const c = themeColors();
    Plotly.react(document.getElementById("chart-slippage"), [
      { x: DATES, y: D.returns_pct, type: "scatter", mode: "lines", name: "原始回测收益 (%)", line: { color: c.accent, width: 2 } },
      { x: DATES, y: adjRetPct, type: "scatter", mode: "lines", name: `扣除 ${bps} bps 单边滑点 (%)`, line: { color: c.pos, width: 2, dash: "dash" } },
    ], baseLayout(c, {
      hovermode: "x unified", legend: { orientation: "h", x: 0, y: 1.16 },
      xaxis: { gridcolor: c.grid }, yaxis: { title: { text: "累计收益 (%)" }, gridcolor: c.grid },
      margin: { l: 58, r: 22, t: 28, b: 34 },
    }, true), { responsive: true, displaylogo: false });
  }

  // --- 4.4 Timing, Full-Invested Counterfactual & Log Regime/Dynamic-Pos Tables ---
  function renderTimingAndRegimeAttribution() {
    const tr = ATTR.timing_regime || {};
    const fi = tr.full_invested || {};
    document.getElementById("timing-kpis").innerHTML = [
      { l: "实际总收益", v: fmtSignedPct(fi.actual_return_pct, 2), c: pnlClass(fi.actual_return_pct) },
      { l: "假设满仓 (100%) 收益", v: fmtSignedPct(fi.final_return_pct, 2), c: pnlClass(fi.final_return_pct) },
      { l: "仓位择时收益差", v: fmtSignedPct(fi.timing_return_delta_pct, 2), c: pnlClass(fi.timing_return_delta_pct) },
      { l: "满仓最大回撤", v: fmtNum(fi.full_max_dd_pct, 2) + "%", c: "neg" },
      { l: "最大回撤改善", v: (fi.dd_improvement_pct >= 0 ? "缩小 " : "扩大 ") + Math.abs(fi.dd_improvement_pct || 0).toFixed(2) + "%", c: fi.dd_improvement_pct >= 0 ? "pos" : "neg" },
      { l: "假设满仓夏普", v: fmtNum(fi.full_sharpe, 3), c: "" },
      { l: "动态控仓切换次数", v: tr.has_dynamic_pos ? `${tr.switch_count} 次` : "未启用", c: "" },
    ].map(k => `<div class="day-kpi"><div class="day-kpi-l">${k.l}</div><div class="day-kpi-v ${k.c}">${escHtml(k.v)}</div></div>`).join("");

    if (hasPlotly() && DATES.length) {
      const c = themeColors();
      const traces = [
        { x: DATES, y: D.returns_pct, type: "scatter", mode: "lines", name: "实际策略收益 (%)", line: { color: c.accent, width: 2.2 } },
        { x: DATES, y: fi.returns_pct || [], type: "scatter", mode: "lines", name: "假设每日满仓收益 (%)", line: { color: c.pos, width: 1.8, dash: "dash" } },
      ];
      if (M.has_benchmark) {
        traces.push({ x: DATES, y: D.benchmark_returns_pct, type: "scatter", mode: "lines", name: `基准 (${M.benchmark})`, line: { color: c.bench, width: 1.4, dash: "dot" } });
      }
      Plotly.react(document.getElementById("chart-timing-full"), traces, baseLayout(c, {
        hovermode: "x unified", legend: { orientation: "h", x: 0, y: 1.12 },
        xaxis: { gridcolor: c.grid }, yaxis: { title: { text: "累计收益 (%)" }, gridcolor: c.grid },
        margin: { l: 58, r: 22, t: 30, b: 36 },
      }, true), { responsive: true, displaylogo: false });
    }

    const renderSegTable = (title, rows) => {
      if (!rows || !rows.length) return "";
      return `<div class="sub-panel">
        <div style="font-size:13.5px;font-weight:700;margin-bottom:8px;">${escHtml(title)}</div>
        <div class="table-wrap"><table class="data-table">
          <thead><tr>
            <th>状态</th><th class="num">天数 (占比)</th><th class="num">均仓</th>
            <th class="num">区间复利</th><th class="num">基准</th><th class="num">超额</th>
            <th class="num">日胜率</th><th class="num">段内回撤</th>
          </tr></thead>
          <tbody>${rows.map(r => `<tr>
            <td><b>${escHtml(r.label)}</b></td>
            <td class="num">${r.days} (${r.days_pct}%)</td>
            <td class="num">${r.avg_pos_pct}%</td>
            <td class="num ${pnlClass(r.cum_return_pct)}">${fmtSignedPct(r.cum_return_pct, 2)}</td>
            <td class="num ${pnlClass(r.bench_return_pct)}">${r.bench_return_pct != null ? fmtSignedPct(r.bench_return_pct, 2) : "-"}</td>
            <td class="num ${pnlClass(r.excess_return_pct)}">${r.excess_return_pct != null ? fmtSignedPct(r.excess_return_pct, 2) : "-"}</td>
            <td class="num">${r.win_rate_pct}%</td>
            <td class="num neg">${r.max_dd_pct.toFixed(2)}%</td>
          </tr>`).join("")}</tbody>
        </table></div>
      </div>`;
    };

    const grid = document.getElementById("regime-tables-grid");
    if (!tr.log_available) {
      grid.innerHTML = `<div class="sub-panel" style="grid-column:1/-1;"><div class="empty-state">未检测到含牛熊/控仓记录的 backtest.log，仅展示上方基于净值与仓位的满仓对照择时归因。</div></div>`;
    } else {
      grid.innerHTML =
        renderSegTable("牛 / 熊模型分段绩效（来自 backtest.log）", tr.regime_table) +
        renderSegTable("动态控仓档位分段绩效", tr.pos_state_table) +
        renderSegTable("动态 MA 市场状态分段绩效", tr.market_state_table) +
        renderSegTable("动态 MA 窗口分布与绩效", tr.ma_window_table);
    }
  }

  // --- 4.5 Industry & Style Exposure ---
  function renderIndustryAndStyleAttribution() {
    const ins = ATTR.industry_style || {};
    const inds = ins.industry_summary || [];
    const st = ins.style || {};
    const ss = st.summary || {};

    document.getElementById("style-kpis").innerHTML = [
      { l: "覆盖申万一级行业", v: inds.length ? `${inds.length} 个` : "无数据", c: "" },
      { l: "第一盈利行业", v: inds.length ? `${inds[0].industry} (${fmtMoney(inds[0].pnl)})` : "-", c: inds.length ? pnlClass(inds[0].pnl) : "" },
      { l: "组合加权流通市值", v: ss.avg_port_mcap != null ? `${fmtNum(ss.avg_port_mcap, 0)} 亿` : "-", c: "" },
      { l: "沪深300中位市值 / 分位", v: ss.avg_bench_mcap != null ? `${fmtNum(ss.avg_bench_mcap, 0)} 亿 (P${fmtNum(ss.avg_mcap_pctile, 0)})` : "-", c: "" },
      { l: "组合加权 PE vs 基准", v: ss.avg_port_pe != null ? `${fmtNum(ss.avg_port_pe, 1)} vs ${fmtNum(ss.avg_bench_pe, 1)}` : "-", c: "" },
      { l: "组合加权 PB vs 基准", v: ss.avg_port_pb != null ? `${fmtNum(ss.avg_port_pb, 2)} vs ${fmtNum(ss.avg_bench_pb, 2)}` : "-", c: "" },
    ].map(k => `<div class="day-kpi"><div class="day-kpi-l">${k.l}</div><div class="day-kpi-v ${k.c}">${escHtml(k.v)}</div></div>`).join("");

    document.getElementById("ind-table-wrap").innerHTML = !inds.length
      ? `<div class="empty-state">未找到本地申万行业数据（mdhub/data/industry）</div>`
      : `<table class="data-table">
          <thead><tr>
            <th>申万一级行业</th><th class="num">累计盈亏 (元)</th><th class="num">持仓内均权%</th>
            <th class="num">沪深300基准%</th><th class="num">主动超低配%</th>
            <th class="num">总资产均权%</th><th class="num">历史最高权重%</th><th class="num">持有天数</th>
          </tr></thead>
          <tbody>${inds.map(r => `<tr>
            <td><b>${escHtml(r.industry)}</b></td>
            <td class="num ${pnlClass(r.pnl)}">${fmtNum(r.pnl, 2)}</td>
            <td class="num">${r.equity_weight_pct.toFixed(2)}%</td>
            <td class="num">${r.bench_weight_pct.toFixed(2)}%</td>
            <td class="num ${pnlClass(r.active_weight_pct)}">${fmtSignedPct(r.active_weight_pct, 2)}</td>
            <td class="num">${r.avg_weight_pct.toFixed(2)}%</td>
            <td class="num">${r.max_weight_pct.toFixed(2)}%</td>
            <td class="num">${r.holding_days}</td>
          </tr>`).join("")}</tbody>
        </table>`;

    if (!hasPlotly()) return;
    const c = themeColors();
    const barEl = document.getElementById("chart-ind-bar");
    if (!inds.length) {
      barEl.innerHTML = `<div class="empty-state">无行业归因数据</div>`;
    } else {
      const m = state.indMetric;
      const sorted = [...inds].sort((a, b) => (b[m] || 0) - (a[m] || 0)).slice(0, 18).reverse();
      const xTitle = m === "pnl" ? "累计盈亏 (元)" : (m === "active_weight_pct" ? "主动超低配 (%)" : "持仓内均权 (%)");
      Plotly.react(barEl, [{
        type: "bar", orientation: "h", y: sorted.map(r => r.industry), x: sorted.map(r => r[m]),
        marker: { color: m === "equity_weight_pct" ? c.accent : sorted.map(r => r[m] >= 0 ? c.pos : c.neg) },
        text: sorted.map(r => m === "pnl" ? fmtMoney(r[m]) : fmtSignedPct(r[m], 1)),
        textposition: "outside",
      }], baseLayout(c, {
        xaxis: { title: { text: xTitle }, gridcolor: c.grid, zerolinecolor: c.muted },
        yaxis: { automargin: true }, margin: { l: 88, r: 58, t: 14, b: 40 },
      }, true), { responsive: true, displaylogo: false });
    }

    const areaEl = document.getElementById("chart-ind-area");
    const ts = ins.industry_timeseries || {};
    if (!ts.dates || !ts.dates.length) {
      areaEl.innerHTML = `<div class="empty-state">无行业权重时间序列</div>`;
    } else {
      Plotly.react(areaEl, (ts.series || []).map(s => ({
        x: ts.dates, y: s.values, type: "scatter", mode: "lines", stackgroup: "ind", name: s.name,
        hovertemplate: `${s.name}: %{y:.1f}%<extra></extra>`,
      })), baseLayout(c, {
        hovermode: "x unified", legend: { orientation: "h", x: 0, y: 1.15 },
        xaxis: { gridcolor: c.grid }, yaxis: { title: { text: "占总资产权重 (%)" }, range: [0, 105], gridcolor: c.grid },
        margin: { l: 54, r: 18, t: 32, b: 36 },
      }, true), { responsive: true, displaylogo: false });
    }

    const stEl = document.getElementById("chart-style");
    if (!st.available) {
      stEl.innerHTML = `<div class="empty-state">未找到本地估值风格数据（mdhub/data/valuation）</div>`;
    } else {
      const sm = state.styleMetric;
      const cfg = {
        mcap: { port: st.port_mcap, bench: st.bench_mcap, title: "流通市值 (亿元)", pName: "组合加权市值", bName: "沪深300中位市值" },
        pe: { port: st.port_pe, bench: st.bench_pe, title: "市盈率 PE(TTM)", pName: "组合加权 PE", bName: "沪深300中位 PE" },
        pb: { port: st.port_pb, bench: st.bench_pb, title: "市净率 PB", pName: "组合加权 PB", bName: "沪深300中位 PB" },
      }[sm];
      Plotly.react(stEl, [
        { x: st.dates, y: cfg.port, type: "scatter", mode: "lines", name: cfg.pName, line: { color: c.accent, width: 2.1 } },
        { x: st.dates, y: cfg.bench, type: "scatter", mode: "lines", name: cfg.bName, line: { color: c.bench, width: 1.7, dash: "dot" } },
      ], baseLayout(c, {
        hovermode: "x unified", legend: { orientation: "h", x: 0, y: 1.16 },
        xaxis: { gridcolor: c.grid }, yaxis: { title: { text: cfg.title }, gridcolor: c.grid },
        margin: { l: 58, r: 22, t: 28, b: 34 },
      }, true), { responsive: true, displaylogo: false });
    }
  }

  // --- 4.6 Execution Microstructure & Cash Drag ---
  function renderExecutionAndCashDrag() {
    const exec = ATTR.execution || {};
    const slots = exec.slots || [];
    const cd = exec.cash_drag || {};
    document.getElementById("exec-kpis").innerHTML = [
      { l: "平均总现金占比", v: fmtNum(cd.avg_total_cash_pct, 2) + "%", c: "" },
      { l: "主动控仓预留均值", v: fmtNum(cd.avg_active_cash_pct, 2) + "%", c: "" },
      { l: "被动碎股/摩擦闲置", v: fmtNum(cd.avg_passive_cash_pct, 2) + "%", c: "" },
      { l: "估算年化总现金拖累", v: fmtSignedPct(-(cd.est_total_cash_drag_ann_pct || 0), 2), c: pnlClass(-(cd.est_total_cash_drag_ann_pct || 0)) },
      { l: "估算年化碎股拖累", v: fmtSignedPct(-(cd.est_passive_cash_drag_ann_pct || 0), 2), c: pnlClass(-(cd.est_passive_cash_drag_ann_pct || 0)) },
      { l: "年化双边换手率", v: `${fmtNum(cd.annualized_turnover, 1)} 倍`, c: "" },
    ].map(k => `<div class="day-kpi"><div class="day-kpi-l">${k.l}</div><div class="day-kpi-v ${k.c}">${escHtml(k.v)}</div></div>`).join("");

    document.getElementById("exec-slots-table").innerHTML = !slots.length
      ? `<div class="empty-state">暂无盘中时点成交数据</div>`
      : `<table class="data-table">
          <thead><tr>
            <th>交易时点</th><th>方向</th><th class="num">成交笔数</th><th class="num">成交额 (元)</th>
            <th class="num">交易费用</th><th class="num">相对收盘价优势 (bps)</th>
            <th class="num">日内即时盈亏/躲跌 (元)</th><th class="num">日内有利占比</th>
          </tr></thead>
          <tbody>${slots.map(s => `<tr>
            <td><b>${escHtml(s.slot)}</b></td>
            <td>${s.side === "买入" ? '<span class="badge badge-buy">买入</span>' : '<span class="badge badge-sell">卖出</span>'}</td>
            <td class="num">${s.count}</td>
            <td class="num">${fmtNum(s.turnover, 2)}</td>
            <td class="num">${fmtNum(s.fees, 2)}</td>
            <td class="num ${pnlClass(s.avg_edge_bps)}">${s.avg_edge_bps != null ? (s.avg_edge_bps > 0 ? "+" : "") + s.avg_edge_bps.toFixed(1) + " bps" : "-"}</td>
            <td class="num ${pnlClass(s.intraday_pnl)}">${fmtNum(s.intraday_pnl, 2)}</td>
            <td class="num">${s.favorable_rate_pct != null ? s.favorable_rate_pct.toFixed(1) + "%" : "-"}</td>
          </tr>`).join("")}</tbody>
        </table>`;

    if (!hasPlotly()) return;
    const c = themeColors();
    const sEl = document.getElementById("chart-exec-slots");
    if (!slots.length) {
      sEl.innerHTML = `<div class="empty-state">无执行时点数据</div>`;
    } else {
      const validSlots = slots.filter(s => s.avg_edge_bps != null);
      Plotly.react(sEl, [{
        type: "bar",
        x: validSlots.map(s => `${s.slot} ${s.side}`),
        y: validSlots.map(s => s.avg_edge_bps),
        marker: { color: validSlots.map(s => s.avg_edge_bps >= 0 ? c.pos : c.neg) },
        text: validSlots.map(s => `${s.avg_edge_bps >= 0 ? "+" : ""}${s.avg_edge_bps.toFixed(1)} bps`),
        textposition: "outside",
      }], baseLayout(c, {
        yaxis: { title: { text: "相对当日收盘优势 (bps)" }, gridcolor: c.grid, zerolinecolor: c.muted },
        margin: { l: 60, r: 20, t: 24, b: 44 },
      }, true), { responsive: true, displaylogo: false });
    }

    const cEl = document.getElementById("chart-cash-drag");
    if (DATES.length && (cd.passive_cash_series || []).length) {
      Plotly.react(cEl, [
        { x: DATES, y: cd.active_cash_series || [], type: "scatter", mode: "lines", stackgroup: "cash", name: "主动控仓预留 (%)", line: { color: c.accent, width: 1.4 } },
        { x: DATES, y: cd.passive_cash_series || [], type: "scatter", mode: "lines", stackgroup: "cash", name: "被动碎股/摩擦闲置 (%)", line: { color: c.bench, width: 1.4 } },
      ], baseLayout(c, {
        hovermode: "x unified", legend: { orientation: "h", x: 0, y: 1.16 },
        xaxis: { gridcolor: c.grid }, yaxis: { title: { text: "现金占总资产 (%)" }, gridcolor: c.grid },
        margin: { l: 54, r: 18, t: 28, b: 34 },
      }, true), { responsive: true, displaylogo: false });
    }
  }

  // ===== 5. Zoom Sync & Daily Inspector =====
  function bindDateClick(el) {
    if (el._dateClickBound) return;
    el._dateClickBound = true;
    let clickTimer;
    el.on("plotly_click", ev => {
      if (!ev || !ev.points || !ev.points.length) return;
      const d = String(ev.points[0].x).slice(0, 10);
      clearTimeout(clickTimer);
      if (ev.event && ev.event.detail > 1) return;
      if (DATE_IDX.has(d)) clickTimer = setTimeout(() => selectDay(d, true), 320);
    });
    el.on("plotly_doubleclick", () => clearTimeout(clickTimer));
  }
  const linkedChartOptions = { responsive: true, displaylogo: false, doubleClick: "autosize" };
  function bindWindowZoom(el) {
    if (el._windowZoomBound) return;
    el._windowZoomBound = true;
    el.on("plotly_relayout", ev => {
      if (!ev || !DATES.length) return;
      if (ev["xaxis.autorange"]) { applyRangePreset("all"); return; }
      const bounds = ev["xaxis.range"] || [ev["xaxis.range[0]"], ev["xaxis.range[1]"]];
      if (bounds.some(b => b == null)) return;
      // Plotly supplies local wall-clock labels without an offset. Match them to ISO trading dates.
      const times = bounds.map(value => {
        if (typeof value === "number") return value;
        const date = String(value).replace(" ", "T");
        return Date.parse(date.length > 10 && !date.endsWith("Z") ? date + "Z" : date);
      });
      if (!times.every(Number.isFinite)) return;
      const start = Math.min(...times), end = Math.max(...times);
      let lo = tradingTimes.findIndex(t => t >= start);
      let hi = tradingTimes.length - 1;
      while (hi >= 0 && tradingTimes[hi] > end) hi--;
      if (lo < 0 || lo > hi) { // Zoomed into a weekend or outside the data.
        const middle = (start + end) / 2;
        lo = hi = tradingTimes.reduce((best, t, i) =>
          Math.abs(t - middle) < Math.abs(tradingTimes[best] - middle) ? i : best, 0);
      }
      setWindow(lo, hi);
    });
  }
  function setCustomRange(range, ddRank, preset = null) {
    if (!range) setWindow(0, DATES.length - 1, "all");
    else setWindow(DATE_IDX.get(range[0]), DATE_IDX.get(range[1]), preset, ddRank);
  }
  function applyRangePreset(presetId) {
    setCustomRange(computeRangeBounds(presetId), null, presetId);
  }

  function getNavigableDates() { return state.onlyTradedDays ? DATES.filter(d => TRADES_BY_DATE.has(d)) : DATES; }
  function populateDaySelector() {
    const list = getNavigableDates();
    const sel = document.getElementById("day-select");
    sel.innerHTML = list.map(d => {
      const tc = TRADES_BY_DATE.has(d) ? TRADES_BY_DATE.get(d).length : 0;
      const r = D.daily_returns_pct[DATE_IDX.get(d)] || 0;
      return `<option value="${d}">${d} (${r >= 0 ? "+" : ""}${r.toFixed(2)}%${tc ? " · " + tc + "笔" : ""})</option>`;
    }).join("");
    if (!list.includes(state.selectedDate) && list.length) state.selectedDate = list[list.length - 1];
    sel.value = state.selectedDate;
  }
  function renderDayQuickJumps() {
    const jumps = [];
    if (DATA.drawdowns && DATA.drawdowns.length) {
      jumps.push({ label: "最大回撤起点", date: DATA.drawdowns[0].start });
      jumps.push({ label: "最大回撤谷底", date: DATA.drawdowns[0].end });
    }
    if (M.best_day) jumps.push({ label: `最强单日 (${fmtSignedPct(M.best_day.pct)})`, date: M.best_day.date });
    if (M.worst_day) jumps.push({ label: `最弱单日 (${fmtSignedPct(M.worst_day.pct)})`, date: M.worst_day.date });
    if (DATES.length) {
      jumps.push({ label: "首日", date: DATES[0] });
      jumps.push({ label: "末日", date: DATES[DATES.length - 1] });
    }
    document.getElementById("day-quick-jumps").innerHTML = jumps.map(j =>
      `<button type="button" class="btn btn-sm" data-jump-date="${j.date}">${escHtml(j.label)}</button>`
    ).join("");
  }
  function selectDay(dateStr, scrollIntoView = false) {
    if (!DATE_IDX.has(dateStr)) return;
    state.selectedDate = dateStr; state.highlightSelectedDate = true;
    if (state.onlyTradedDays && !TRADES_BY_DATE.has(dateStr)) {
      state.onlyTradedDays = false;
      document.getElementById("day-only-traded").checked = false;
      populateDaySelector();
    }
    document.getElementById("day-select").value = dateStr;
    renderDayInspector(); renderDailyCalendar();
    if (hasPlotly()) { renderEquityChart(); renderPositionChart(); renderActivityChart(); }
    if (scrollIntoView) document.getElementById("sec-inspector").scrollIntoView({ behavior: "smooth", block: "start" });
  }
  function renderDayInspector() {
    const d = state.selectedDate;
    const idx = DATE_IDX.get(d);
    const list = getNavigableDates();
    const posInList = list.indexOf(d);
    document.getElementById("day-prev").disabled = posInList <= 0;
    document.getElementById("day-next").disabled = posInList < 0 || posInList >= list.length - 1;
    if (idx == null) { document.getElementById("day-kpi-strip").innerHTML = `<div class="empty-state">无交易日数据</div>`; return; }

    const tv = D.total_value[idx], cash = D.cash[idx], pv = D.positions_value[idx], pr = D.position_ratio[idx];
    const dr = D.daily_returns_pct[idx], cr = D.returns_pct[idx], dd = D.drawdown_pct[idx];
    const ex = M.has_benchmark ? D.excess_returns_pct[idx] : null;
    const fpnl = D.floating_pnl[idx];
    const dayTrades = TRADES_BY_DATE.get(d) || [];
    const dayPos = POSITIONS[d] || [];

    document.getElementById("day-kpi-strip").innerHTML = [
      { l: "日期", v: d, c: "" },
      { l: "当日总资产", v: "¥" + fmtNum(tv, 2), c: "" },
      { l: "当日收益率", v: fmtSignedPct(dr, 2), c: pnlClass(dr) },
      { l: "累计收益率", v: fmtSignedPct(cr, 2), c: pnlClass(cr) },
      { l: "超额收益", v: ex != null ? fmtSignedPct(ex, 2) : "-", c: pnlClass(ex) },
      { l: "动态回撤", v: fmtNum(dd, 2) + "%", c: dd < 0 ? "neg" : "" },
      { l: "仓位比例", v: fmtNum(pr, 2) + "%", c: "" },
      { l: "可用现金", v: "¥" + fmtNum(cash, 2), c: "" },
      { l: "持仓浮盈", v: M.has_positions ? ("¥" + fmtNum(fpnl, 2)) : "-", c: pnlClass(fpnl) },
    ].map(k => `<div class="day-kpi"><div class="day-kpi-l">${k.l}</div><div class="day-kpi-v ${k.c}">${k.v}</div></div>`).join("");

    const posWrap = document.getElementById("day-positions-wrap");
    if (!M.has_positions) {
      document.getElementById("day-pos-meta").textContent = "无每日持仓快照";
      posWrap.innerHTML = `<div class="empty-state">本次报告未包含 daily_positions.csv</div>`;
    } else {
      const cashW = tv > 0 ? (cash / tv * 100) : 0;
      document.getElementById("day-pos-meta").textContent = `${dayPos.length} 只持仓 · 持仓市值 ¥${fmtNum(pv, 2)} · 现金占比 ${cashW.toFixed(1)}%`;
      let rowsHtml = `<tr>
        <td><span class="badge badge-cash">现金 Cash</span></td><td>-</td>
        <td class="num">-</td><td class="num">-</td><td class="num">-</td>
        <td class="num">${fmtNum(cash, 2)}</td>
        <td class="num"><div class="weight-cell"><span>${cashW.toFixed(1)}%</span><div class="weight-bar"><div class="weight-fill" style="width:${Math.min(100, Math.max(0, cashW))}%"></div></div></div></td>
        <td class="num">0.00</td><td class="num">-</td>
      </tr>`;
      for (const r of dayPos) {
        const [code, amt, avgCost, price, mv, pnl, pnlPct] = r;
        const w = tv > 0 ? (mv / tv * 100) : 0;
        const ind = INDUSTRIES[code] || "";
        rowsHtml += `<tr>
          <td>${codeLabelHtml(code)}</td>
          <td>${ind ? `<span class="badge badge-ind">${escHtml(ind)}</span>` : "-"}</td>
          <td class="num">${amt.toLocaleString("zh-CN")}</td>
          <td class="num">${avgCost != null ? fmtNum(avgCost, 3) : "-"}</td>
          <td class="num">${fmtNum(price, 3)}</td>
          <td class="num">${fmtNum(mv, 2)}</td>
          <td class="num"><div class="weight-cell"><span>${w.toFixed(1)}%</span><div class="weight-bar"><div class="weight-fill" style="width:${Math.min(100, Math.max(0, w))}%"></div></div></div></td>
          <td class="num ${pnlClass(pnl)}">${fmtNum(pnl, 2)}</td>
          <td class="num ${pnlClass(pnlPct)}">${pnlPct != null ? fmtSignedPct(pnlPct, 2) : "-"}</td>
        </tr>`;
      }
      posWrap.innerHTML = `<table class="data-table"><thead><tr>
        <th>标的</th><th>行业</th><th class="num">数量</th><th class="num">成本价</th><th class="num">收盘价</th>
        <th class="num">市值</th><th class="num">占总资产</th><th class="num">浮动盈亏</th><th class="num">浮盈%</th>
      </tr></thead><tbody>${rowsHtml}</tbody></table>`;
    }

    const trWrap = document.getElementById("day-trades-wrap");
    if (!dayTrades.length) {
      document.getElementById("day-trades-meta").textContent = "当日无成交";
      trWrap.innerHTML = `<div class="empty-state">${d} 无买卖成交记录</div>`;
    } else {
      const dayTurn = dayTrades.reduce((a, t) => a + t[6], 0);
      const dayFee = dayTrades.reduce((a, t) => a + t[9], 0);
      document.getElementById("day-trades-meta").textContent = `${dayTrades.length} 笔 · 成交额 ¥${fmtNum(dayTurn, 2)} · 费用 ¥${fmtNum(dayFee, 2)}`;
      trWrap.innerHTML = `<table class="data-table"><thead><tr>
        <th>时间</th><th>方向</th><th>标的</th><th class="num">数量</th>
        <th class="num">价格</th><th class="num">成交额</th><th class="num">费用</th>
      </tr></thead><tbody>${dayTrades.map(t => `<tr>
        <td class="num" style="text-align:left;">${escHtml(t[1])}</td>
        <td>${t[3] > 0 ? '<span class="badge badge-buy">买入</span>' : '<span class="badge badge-sell">卖出</span>'}</td>
        <td>${codeLabelHtml(t[2])}</td>
        <td class="num">${t[4].toLocaleString("zh-CN")}</td>
        <td class="num">${fmtNum(t[5], 3)}</td>
        <td class="num">${fmtNum(t[6], 2)}</td>
        <td class="num">${fmtNum(t[9], 2)}</td>
      </tr>`).join("")}</tbody></table>`;
    }
  }

  // ===== 6. Data Explorer =====
  function buildExplorerTabs() {
    const posTotalRows = Object.values(POSITIONS).reduce((s, arr) => s + arr.length, 0);
    const rtCount = (ATTR.roundtrips && ATTR.roundtrips.items) ? ATTR.roundtrips.items.length : 0;
    const tabs = [
      { id: "trades", label: `交易流水 (${TRADES.length.toLocaleString()})` },
      { id: "instruments", label: `标的归因 (${INSTRUMENTS.length.toLocaleString()})` },
      { id: "roundtrips", label: `持仓回合 (${rtCount.toLocaleString()})` },
      { id: "daily", label: `每日净值 (${DATES.length.toLocaleString()})` },
      { id: "positions", label: `每日持仓 (${posTotalRows.toLocaleString()})` },
      { id: "periodic", label: "月度与年度收益" },
    ];
    if (DATA.events && DATA.events.length) tabs.push({ id: "events", label: `分红/拆分事件 (${DATA.events.length})` });
    document.getElementById("explorer-tabs").innerHTML = tabs.map(t =>
      `<button type="button" class="tab-btn${t.id === state.explorerTab ? " active" : ""}" data-tab="${t.id}">${t.label}</button>`
    ).join("");
  }

  function getExplorerDataset() {
    const q = state.expSearch.trim().toLowerCase();
    const sDate = state.expStart, eDate = state.expEnd, extra = state.expExtra;

    if (state.explorerTab === "trades") {
      const cols = [
        { key: "date", label: "日期", type: "date" }, { key: "time", label: "时间", type: "str" },
        { key: "side", label: "方向", type: "side" }, { key: "code", label: "标的", type: "code" },
        { key: "industry", label: "行业", type: "ind" }, { key: "amount", label: "数量", type: "int" },
        { key: "price", label: "价格", type: "price" }, { key: "turnover", label: "成交额", type: "money" },
        { key: "fee", label: "总费用", type: "money" },
      ];
      const rows = [];
      for (const t of TRADES) {
        const [d, tm, code, side, amt, price, turn, comm, tax, fee] = t;
        if (sDate && d < sDate) continue; if (eDate && d > eDate) continue;
        if (extra === "buy" && side <= 0) continue; if (extra === "sell" && side >= 0) continue;
        const ind = INDUSTRIES[code] || "";
        if (q) {
          const nm = (NAMES[code] || "").toLowerCase();
          if (!code.toLowerCase().includes(q) && !nm.includes(q) && !ind.toLowerCase().includes(q) && !d.includes(q)) continue;
        }
        rows.push({ date: d, time: tm, side, code, name: NAMES[code] || "", industry: ind, amount: amt, price, turnover: turn, commission: comm, tax, fee });
      }
      return { cols, rows };
    }

    if (state.explorerTab === "instruments") {
      const cols = [
        { key: "code", label: "标的", type: "code" }, { key: "industry", label: "行业", type: "ind" },
        { key: "total_pnl", label: "总盈亏(含浮盈)", type: "pnl" }, { key: "pnl", label: "已实现盈亏", type: "pnl" },
        { key: "floating_pnl", label: "期末浮盈", type: "pnl" }, { key: "buy_count", label: "买入次", type: "int" },
        { key: "sell_count", label: "卖出次", type: "int" }, { key: "win_rate", label: "胜率", type: "pct" },
        { key: "turnover", label: "总成交额", type: "money" }, { key: "holding_days", label: "持有天", type: "int" },
      ];
      const rows = INSTRUMENTS.filter(it => {
        if (extra === "profit" && it.total_pnl <= 0) return false;
        if (extra === "loss" && it.total_pnl >= 0) return false;
        if (q) return it.code.toLowerCase().includes(q) || (it.name || "").toLowerCase().includes(q) || (it.industry || "").toLowerCase().includes(q);
        return true;
      });
      return { cols, rows };
    }

    if (state.explorerTab === "roundtrips") {
      const cols = [
        { key: "code", label: "标的", type: "code" }, { key: "industry", label: "行业", type: "ind" },
        { key: "open_date", label: "建仓日", type: "date" }, { key: "close_date", label: "平仓/末日", type: "date" },
        { key: "hold_days", label: "持有天", type: "int" }, { key: "capital", label: "峰值投入", type: "money" },
        { key: "pnl", label: "回合盈亏", type: "pnl" }, { key: "return_pct", label: "收益率%", type: "signed_pct" },
        { key: "mae_pct", label: "最大浮亏%", type: "signed_pct" }, { key: "mfe_pct", label: "最大浮盈%", type: "signed_pct" },
      ];
      const items = (ATTR.roundtrips && ATTR.roundtrips.items) || [];
      const rows = [];
      for (const it of items) {
        const [code, od, cd, hd, cap, pnl, rp, mae, mfe, isOpen] = it;
        if (sDate && cd < sDate) continue; if (eDate && od > eDate) continue;
        if (extra === "profit" && pnl <= 0) continue; if (extra === "loss" && pnl >= 0) continue;
        const ind = INDUSTRIES[code] || "";
        if (q) {
          const nm = (NAMES[code] || "").toLowerCase();
          if (!code.toLowerCase().includes(q) && !nm.includes(q) && !ind.toLowerCase().includes(q) && !od.includes(q) && !cd.includes(q)) continue;
        }
        rows.push({ code, industry: ind, open_date: od, close_date: cd + (isOpen ? "*" : ""), hold_days: hd, capital: cap, pnl, return_pct: rp, mae_pct: mae, mfe_pct: mfe });
      }
      return { cols, rows };
    }

    if (state.explorerTab === "daily") {
      const cols = [
        { key: "date", label: "日期", type: "date" }, { key: "total_value", label: "总资产", type: "money" },
        { key: "cash", label: "现金", type: "money" }, { key: "positions_value", label: "持仓市值", type: "money" },
        { key: "position_ratio", label: "仓位%", type: "pct" }, { key: "daily_returns_pct", label: "当日收益%", type: "signed_pct" },
        { key: "returns_pct", label: "累计收益%", type: "signed_pct" }, { key: "excess_returns_pct", label: "超额收益%", type: "signed_pct" },
        { key: "drawdown_pct", label: "回撤%", type: "signed_pct" }, { key: "holding_count", label: "持仓数", type: "int" },
      ];
      const rows = [];
      for (let i = 0; i < DATES.length; i++) {
        const d = DATES[i];
        if (sDate && d < sDate) continue; if (eDate && d > eDate) continue;
        if (q && !d.includes(q)) continue;
        rows.push({
          date: d, total_value: D.total_value[i], cash: D.cash[i], positions_value: D.positions_value[i],
          position_ratio: D.position_ratio[i], daily_returns_pct: D.daily_returns_pct[i],
          returns_pct: D.returns_pct[i], excess_returns_pct: M.has_benchmark ? D.excess_returns_pct[i] : null,
          drawdown_pct: D.drawdown_pct[i], holding_count: D.holding_count[i],
        });
      }
      return { cols, rows };
    }

    if (state.explorerTab === "positions") {
      const cols = [
        { key: "date", label: "日期", type: "date" }, { key: "code", label: "标的", type: "code" },
        { key: "industry", label: "行业", type: "ind" }, { key: "amount", label: "数量", type: "int" },
        { key: "avg_cost", label: "成本价", type: "price" }, { key: "price", label: "收盘价", type: "price" },
        { key: "value", label: "市值", type: "money" }, { key: "floating_pnl", label: "浮动盈亏", type: "pnl" },
        { key: "floating_pnl_pct", label: "浮盈%", type: "signed_pct" },
      ];
      const rows = [];
      for (const d of DATES) {
        if (sDate && d < sDate) continue; if (eDate && d > eDate) continue;
        const arr = POSITIONS[d];
        if (!arr) continue;
        for (const r of arr) {
          const [code, amt, avgCost, price, mv, pnl, pnlPct] = r;
          if (extra === "profit" && pnl <= 0) continue; if (extra === "loss" && pnl >= 0) continue;
          const ind = INDUSTRIES[code] || "";
          if (q) {
            const nm = (NAMES[code] || "").toLowerCase();
            if (!code.toLowerCase().includes(q) && !nm.includes(q) && !ind.toLowerCase().includes(q) && !d.includes(q)) continue;
          }
          rows.push({ date: d, code, industry: ind, amount: amt, avg_cost: avgCost, price, value: mv, floating_pnl: pnl, floating_pnl_pct: pnlPct });
        }
      }
      return { cols, rows };
    }

    if (state.explorerTab === "periodic") {
      const cols = [
        { key: "year", label: "年份", type: "str" },
        ...Array.from({ length: 12 }, (_, i) => ({ key: "m" + (i + 1), label: (i + 1) + "月", type: "signed_pct" })),
        { key: "annual", label: "全年复利", type: "signed_pct" },
      ];
      const annMap = new Map((DATA.annual || []).map(a => [a.year, a.strategy]));
      const rows = (DATA.monthly.years || []).map((yr, yi) => {
        const row = { year: String(yr), annual: annMap.get(yr) ?? null };
        const mRow = DATA.monthly.matrix[yi] || [];
        for (let m = 0; m < 12; m++) row["m" + (m + 1)] = mRow[m];
        return row;
      });
      return { cols, rows };
    }

    const evs = DATA.events || [];
    const keys = evs.length ? Object.keys(evs[0]) : [];
    return { cols: keys.map(k => ({ key: k, label: k, type: "str" })), rows: evs };
  }

  function configureExtraFilter() {
    const sel = document.getElementById("exp-filter-extra");
    if (state.explorerTab === "trades") {
      sel.style.display = "inline-block";
      sel.innerHTML = `<option value="all">全部方向</option><option value="buy">仅买入</option><option value="sell">仅卖出</option>`;
      sel.value = ["all", "buy", "sell"].includes(state.expExtra) ? state.expExtra : "all";
    } else if (["instruments", "positions", "roundtrips"].includes(state.explorerTab)) {
      sel.style.display = "inline-block";
      sel.innerHTML = `<option value="all">全部盈亏</option><option value="profit">仅盈利</option><option value="loss">仅亏损</option>`;
      sel.value = ["all", "profit", "loss"].includes(state.expExtra) ? state.expExtra : "all";
    } else {
      sel.style.display = "none"; state.expExtra = "all";
    }
  }

  function renderExplorer() {
    configureExtraFilter();
    const { cols, rows } = getExplorerDataset();
    if (state.expSortCol && cols.some(c => c.key === state.expSortCol)) {
      const dir = state.expSortDir === "asc" ? 1 : -1;
      rows.sort((a, b) => {
        const va = a[state.expSortCol], vb = b[state.expSortCol];
        if (va == null && vb == null) return 0;
        if (va == null) return 1; if (vb == null) return -1;
        if (typeof va === "number" && typeof vb === "number") return (va - vb) * dir;
        return String(va).localeCompare(String(vb)) * dir;
      });
    }
    state.expFilteredRows = rows; state.expColumns = cols;

    let summaryText = `共匹配 ${rows.length.toLocaleString("zh-CN")} 条记录`;
    if (state.explorerTab === "trades" && rows.length) {
      let buys = 0, sells = 0, turn = 0, fee = 0;
      for (const r of rows) { if (r.side > 0) buys++; else sells++; turn += r.turnover || 0; fee += r.fee || 0; }
      summaryText += ` · 买入 ${buys} / 卖出 ${sells} · 成交额 ¥${fmtNum(turn, 2)} · 总费用 ¥${fmtNum(fee, 2)}`;
    } else if (state.explorerTab === "instruments" && rows.length) {
      let win = 0, tot = 0;
      for (const r of rows) { if (r.total_pnl > 0) win++; tot += r.total_pnl || 0; }
      summaryText += ` · 盈利标的 ${win} / ${rows.length} · 总盈亏合计 ¥${fmtNum(tot, 2)}`;
    } else if (state.explorerTab === "roundtrips" && rows.length) {
      let win = 0, tot = 0;
      for (const r of rows) { if (r.pnl > 0) win++; tot += r.pnl || 0; }
      summaryText += ` · 胜率 ${(win / rows.length * 100).toFixed(1)}% · 回合盈亏合计 ¥${fmtNum(tot, 2)}`;
    }
    document.getElementById("exp-summary").textContent = summaryText;

    const totalPages = Math.max(1, Math.ceil(rows.length / state.expPageSize));
    if (state.expPage > totalPages) state.expPage = totalPages;
    const startIdx = (state.expPage - 1) * state.expPageSize;
    const pageRows = rows.slice(startIdx, startIdx + state.expPageSize);

    const wrap = document.getElementById("exp-table-wrap");
    if (!pageRows.length) {
      wrap.innerHTML = `<div class="empty-state">当前筛选条件下无匹配数据</div>`;
    } else {
      const thead = cols.map(col => {
        const isNum = ["int", "price", "money", "pnl", "pct", "signed_pct"].includes(col.type);
        const arrow = state.expSortCol === col.key ? (state.expSortDir === "asc" ? "▲" : "▼") : "⇅";
        return `<th class="sortable${isNum ? " num" : ""}" data-sort="${col.key}">${escHtml(col.label)}<span class="sort-ind">${arrow}</span></th>`;
      }).join("");
      const tbody = pageRows.map(r => `<tr>${cols.map(col => {
        const v = r[col.key];
        if (col.type === "date") return `<td>${dateLinkHtml(String(v).replace("*", ""))}</td>`;
        if (col.type === "code") return `<td>${codeLabelHtml(v)}</td>`;
        if (col.type === "ind") return `<td>${v ? `<span class="badge badge-ind">${escHtml(v)}</span>` : "-"}</td>`;
        if (col.type === "side") return `<td>${v > 0 ? '<span class="badge badge-buy">买入</span>' : '<span class="badge badge-sell">卖出</span>'}</td>`;
        if (col.type === "int") return `<td class="num">${v != null ? Number(v).toLocaleString("zh-CN") : "-"}</td>`;
        if (col.type === "price") return `<td class="num">${v != null ? fmtNum(v, 3) : "-"}</td>`;
        if (col.type === "money") return `<td class="num">${v != null ? fmtNum(v, 2) : "-"}</td>`;
        if (col.type === "pnl") return `<td class="num ${pnlClass(v)}">${v != null ? fmtNum(v, 2) : "-"}</td>`;
        if (col.type === "pct") return `<td class="num">${v != null ? fmtNum(v, 2) + "%" : "-"}</td>`;
        if (col.type === "signed_pct") return `<td class="num ${pnlClass(v)}">${v != null ? fmtSignedPct(v, 2) : "-"}</td>`;
        return `<td>${escHtml(v == null ? "-" : v)}</td>`;
      }).join("")}</tr>`).join("");
      wrap.innerHTML = `<table class="data-table"><thead><tr>${thead}</tr></thead><tbody>${tbody}</tbody></table>`;
    }

    document.getElementById("exp-pager").innerHTML = `
      <div>显示第 ${rows.length ? startIdx + 1 : 0} - ${Math.min(rows.length, startIdx + state.expPageSize)} 条，共 ${rows.length.toLocaleString("zh-CN")} 条</div>
      <div class="toolbar">
        <button type="button" class="btn btn-sm" data-page="1" ${state.expPage <= 1 ? "disabled" : ""}>首页</button>
        <button type="button" class="btn btn-sm" data-page="${state.expPage - 1}" ${state.expPage <= 1 ? "disabled" : ""}>上一页</button>
        <span>第 <b>${state.expPage}</b> / ${totalPages} 页</span>
        <button type="button" class="btn btn-sm" data-page="${state.expPage + 1}" ${state.expPage >= totalPages ? "disabled" : ""}>下一页</button>
        <button type="button" class="btn btn-sm" data-page="${totalPages}" ${state.expPage >= totalPages ? "disabled" : ""}>末页</button>
      </div>`;
  }

  function exportFilteredCsv() {
    const cols = state.expColumns, rows = state.expFilteredRows;
    if (!cols.length || !rows.length) return;
    const header = cols.map(c => c.label);
    const hasCodeCol = cols.some(c => c.key === "code");
    const finalHeader = hasCodeCol ? [...header, "名称"] : header;
    const csvCell = v => {
      const s = v == null ? "" : String(v);
      return /[",\n\r]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s;
    };
    const lines = [finalHeader.map(csvCell).join(",")];
    for (const r of rows) {
      const vals = cols.map(c => c.type === "side" ? (r[c.key] > 0 ? "买入" : "卖出") : r[c.key]);
      if (hasCodeCol) vals.push(NAMES[r.code] || "");
      lines.push(vals.map(csvCell).join(","));
    }
    const blob = new Blob(["\uFEFF" + lines.join("\n")], { type: "text/csv;charset=utf-8;" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `${M.title.replace(/\.py$/, "")}_${state.explorerTab}.csv`;
    document.body.appendChild(a);
    a.click();
    a.remove();
    URL.revokeObjectURL(url);
  }

  // ===== 7. Stock Drill-Down Drawer =====
  function openStockDrawer(code) {
    state.drawerCode = code;
    const inst = INST_MAP.get(code) || {
      code, name: NAMES[code] || "", industry: INDUSTRIES[code] || "", pnl: 0, floating_pnl: 0, total_pnl: 0,
      buy_count: 0, sell_count: 0, win_rate: null, turnover: 0, fees: 0, holding_days: 0, max_weight_pct: 0,
    };
    const nm = NAMES[code] || inst.name || "";
    const ind = INDUSTRIES[code] || inst.industry || "";
    document.getElementById("drawer-title").textContent = `${code}${nm ? " · " + nm : ""}${ind ? " [" + ind + "]" : ""}`;
    document.getElementById("drawer-kpis").innerHTML = [
      { l: "总盈亏 (含浮盈)", v: "¥" + fmtNum(inst.total_pnl, 2), c: pnlClass(inst.total_pnl) },
      { l: "已实现 / 浮盈", v: `${fmtMoney(inst.pnl)} / ${fmtMoney(inst.floating_pnl)}`, c: "" },
      { l: "买卖次数", v: `${inst.buy_count} 买 / ${inst.sell_count} 卖`, c: "" },
      { l: "成交胜率", v: inst.win_rate != null ? inst.win_rate.toFixed(1) + "%" : "-", c: "" },
      { l: "总成交额", v: "¥" + fmtMoney(inst.turnover), c: "" },
      { l: "持有天数 / 最大权重", v: `${inst.holding_days} 天 / ${fmtNum(inst.max_weight_pct, 1)}%`, c: "" },
    ].map(k => `<div class="day-kpi"><div class="day-kpi-l">${k.l}</div><div class="day-kpi-v ${k.c}">${k.v}</div></div>`).join("");

    const stockTrades = TRADES_BY_CODE.get(code) || [];
    document.getElementById("drawer-trades-meta").textContent = `共 ${stockTrades.length} 笔成交`;
    document.getElementById("drawer-trades-wrap").innerHTML = !stockTrades.length
      ? `<div class="empty-state">无该标的成交记录</div>`
      : `<table class="data-table"><thead><tr>
          <th>日期</th><th>时间</th><th>方向</th><th class="num">数量</th>
          <th class="num">价格</th><th class="num">成交额</th><th class="num">费用</th>
        </tr></thead><tbody>${stockTrades.map(t => `<tr>
          <td>${dateLinkHtml(t[0])}</td><td class="num" style="text-align:left;">${escHtml(t[1])}</td>
          <td>${t[3] > 0 ? '<span class="badge badge-buy">买入</span>' : '<span class="badge badge-sell">卖出</span>'}</td>
          <td class="num">${t[4].toLocaleString("zh-CN")}</td><td class="num">${fmtNum(t[5], 3)}</td>
          <td class="num">${fmtNum(t[6], 2)}</td><td class="num">${fmtNum(t[9], 2)}</td>
        </tr>`).join("")}</tbody></table>`;

    document.getElementById("drawer-backdrop").classList.add("open");
    document.getElementById("stock-drawer").classList.add("open");
    document.getElementById("stock-drawer").setAttribute("aria-hidden", "false");
    renderStockDetailChart(code, stockTrades);
  }

  function renderStockDetailChart(code, stockTrades) {
    const el = document.getElementById("chart-stock-detail");
    if (!hasPlotly()) { el.innerHTML = `<div class="empty-state">Plotly 未加载</div>`; return; }
    const c = themeColors();
    const holdDates = [], holdMvs = [];
    for (const d of DATES) {
      const match = POSITIONS[d] ? POSITIONS[d].find(r => r[0] === code) : null;
      if (match) { holdDates.push(d); holdMvs.push(match[4]); }
    }
    const buyPts = stockTrades.filter(t => t[3] > 0), sellPts = stockTrades.filter(t => t[3] < 0);
    const traces = [];
    if (holdDates.length) {
      traces.push({
        x: holdDates, y: holdMvs, type: "scatter", mode: "lines+markers", name: "持仓市值 (元)",
        line: { color: c.accent, width: 1.8 }, marker: { size: 3 }, fill: "tozeroy",
        fillcolor: state.theme === "dark" ? "rgba(96,165,250,0.14)" : "rgba(37,99,235,0.10)",
      });
    }
    if (buyPts.length) traces.push({ x: buyPts.map(t => t[0]), y: buyPts.map(t => t[5]), type: "scatter", mode: "markers", name: "买入价", yaxis: "y2", marker: { symbol: "triangle-up", size: 10, color: c.pos } });
    if (sellPts.length) traces.push({ x: sellPts.map(t => t[0]), y: sellPts.map(t => t[5]), type: "scatter", mode: "markers", name: "卖出价", yaxis: "y2", marker: { symbol: "triangle-down", size: 10, color: c.neg } });
    Plotly.react(el, traces, baseLayout(c, {
      legend: { orientation: "h", x: 0, y: 1.15 },
      xaxis: { gridcolor: c.grid },
      yaxis: { title: { text: "持仓市值 (元)" }, gridcolor: c.grid },
      yaxis2: { title: { text: "成交价" }, overlaying: "y", side: "right", showgrid: false },
      margin: { l: 64, r: 54, t: 26, b: 30 },
    }), { responsive: true, displaylogo: false });
  }

  function closeStockDrawer() {
    state.drawerCode = null;
    document.getElementById("drawer-backdrop").classList.remove("open");
    document.getElementById("stock-drawer").classList.remove("open");
    document.getElementById("stock-drawer").setAttribute("aria-hidden", "true");
  }

  // ===== 8. Events =====
  function setupCalendarEvents() {
    const container = document.getElementById("calendar-container");
    const tip = document.getElementById("cal-tooltip");
    if (!container || !tip) return;
    container.addEventListener("click", ev => {
      const cell = ev.target.closest("[data-cal-date]");
      if (cell) selectDay(cell.dataset.calDate, true);
    });
    container.addEventListener("mousemove", ev => {
      const cell = ev.target.closest("[data-cal-date]");
      if (!cell) { tip.style.display = "none"; return; }
      const ds = cell.dataset.calDate, i = DATE_IDX.get(ds);
      if (i == null) return;
      const tc = (D.buy_count[i] || 0) + (D.sell_count[i] || 0);
      tip.innerHTML = `<div style="font-weight:700;margin-bottom:3px;">${ds}</div>` +
        `<div>当日收益: <b class="${pnlClass(D.daily_returns_pct[i])}">${fmtSignedPct(D.daily_returns_pct[i], 2)}</b></div>` +
        `<div>累计收益: <b class="${pnlClass(D.returns_pct[i])}">${fmtSignedPct(D.returns_pct[i], 2)}</b></div>` +
        `<div>总资产: <b>¥${fmtNum(D.total_value[i], 2)}</b></div>` +
        `<div>仓位: <b>${fmtNum(D.position_ratio[i], 1)}%</b> · 成交 <b>${tc}</b> 笔</div>` +
        `<div style="font-size:11px;color:var(--text-muted);margin-top:3px;">点击跳转至每日复盘</div>`;
      tip.style.display = "block";
      tip.style.left = Math.min(window.innerWidth - 220, ev.clientX + 14) + "px";
      tip.style.top = Math.min(window.innerHeight - 140, ev.clientY + 14) + "px";
    });
    container.addEventListener("mouseleave", () => { tip.style.display = "none"; });
    document.getElementById("cal-show-labels").addEventListener("change", ev => { state.calShowLabels = ev.target.checked; renderDailyCalendar(); });
    document.getElementById("cal-highlight-big").addEventListener("change", ev => { state.calHighlightBig = ev.target.checked; renderDailyCalendar(); });
  }

  function setupEvents() {
    window.matchMedia("(max-width: 719px)").addEventListener("change", () => {
      renderEquityChart(); renderPositionChart(); renderActivityChart();
    });
    document.getElementById("theme-toggle").addEventListener("click", () => {
      state.theme = state.theme === "light" ? "dark" : "light";
      document.documentElement.setAttribute("data-theme", state.theme);
      document.getElementById("theme-toggle").textContent = state.theme === "light" ? "🌙 暗色" : "☀️ 亮色";
      renderDailyCalendar(); renderAllCharts(); renderActiveAttrTab();
      if (state.drawerCode) renderStockDetailChart(state.drawerCode, TRADES_BY_CODE.get(state.drawerCode) || []);
    });

    document.getElementById("equity-mode-group").addEventListener("click", ev => {
      const btn = ev.target.closest("[data-mode]");
      if (!btn) return;
      state.equityMode = btn.dataset.mode;
      document.querySelectorAll("#equity-mode-group .seg-btn").forEach(b => b.classList.toggle("active", b === btn));
      document.getElementById("toggle-log-y").parentElement.style.display = state.equityMode === "value" ? "" : "none";
      renderEquityChart();
    });
    document.getElementById("bg-band-select").addEventListener("change", ev => {
      state.bgBand = ev.target.value;
      renderEquityChart(); renderPositionChart();
    });
    document.getElementById("toggle-log-y").addEventListener("change", ev => { state.logY = ev.target.checked; renderEquityChart(); });
    document.getElementById("toggle-dd-ann").addEventListener("change", ev => { state.showDdAnn = ev.target.checked; renderEquityChart(); });
    document.getElementById("range-presets").addEventListener("click", ev => {
      const btn = ev.target.closest("[data-range]");
      if (btn) applyRangePreset(btn.dataset.range);
    });

    // Top 5 回撤芯片：同步缩放主图 + 预填区间归因 + 加载谷底复盘
    document.getElementById("dd-strip").addEventListener("click", ev => {
      if (ev.target.closest("#reset-zoom-btn")) { applyRangePreset("all"); return; }
      const chip = ev.target.closest("[data-dd-rank]");
      if (!chip) return;
      const dd = (DATA.drawdowns || []).find(item => item.rank === Number(chip.dataset.ddRank));
      if (!dd) return;
      const padStart = Math.max(0, dd.start_idx - 10), padEnd = Math.min(DATES.length - 1, dd.end_idx + 15);
      setCustomRange([DATES[padStart], DATES[padEnd]], dd.rank);
      state.periodStart = dd.start; state.periodEnd = dd.end;
      if (state.attrTab === "period") renderPeriodAttribution();
      selectDay(dd.end, false);
      document.getElementById("sec-curves").scrollIntoView({ behavior: "smooth" });
    });

    document.getElementById("activity-mode-group").addEventListener("click", ev => {
      const btn = ev.target.closest("[data-mode]");
      if (!btn) return;
      state.activityMode = btn.dataset.mode;
      document.querySelectorAll("#activity-mode-group .seg-btn").forEach(b => b.classList.toggle("active", b === btn));
      renderActivityChart();
    });

    // 归因工作台 Tab 与内部控件
    document.getElementById("attr-tabs").addEventListener("click", ev => {
      const btn = ev.target.closest("[data-attr-tab]");
      if (!btn) return;
      state.attrTab = btn.dataset.attrTab;
      renderActiveAttrTab();
    });
    document.getElementById("pnl-metric-group").addEventListener("click", ev => {
      const btn = ev.target.closest("[data-metric]");
      if (!btn) return;
      state.pnlMetric = btn.dataset.metric;
      document.querySelectorAll("#pnl-metric-group .seg-btn").forEach(b => b.classList.toggle("active", b === btn));
      renderPnlChart();
    });
    document.getElementById("pnl-scope-group").addEventListener("click", ev => {
      const btn = ev.target.closest("[data-scope]");
      if (!btn) return;
      state.pnlScope = btn.dataset.scope;
      document.querySelectorAll("#pnl-scope-group .seg-btn").forEach(b => b.classList.toggle("active", b === btn));
      renderPnlChart();
    });
    document.getElementById("period-apply").addEventListener("click", () => {
      state.periodStart = document.getElementById("period-start").value;
      state.periodEnd = document.getElementById("period-end").value;
      renderPeriodAttribution();
    });
    document.getElementById("period-presets").addEventListener("click", ev => {
      const btn = ev.target.closest("[data-p-start]");
      if (!btn) return;
      state.periodStart = btn.dataset.pStart; state.periodEnd = btn.dataset.pEnd;
      renderPeriodAttribution();
    });
    document.getElementById("slip-slider").addEventListener("input", ev => {
      state.slipBps = Number(ev.target.value) || 0;
      renderSlippageAnalysis();
    });
    document.getElementById("slip-presets").addEventListener("click", ev => {
      const btn = ev.target.closest("[data-bps]");
      if (!btn) return;
      state.slipBps = Number(btn.dataset.bps) || 0;
      document.getElementById("slip-slider").value = state.slipBps;
      renderSlippageAnalysis();
    });
    document.getElementById("ind-metric-group").addEventListener("click", ev => {
      const btn = ev.target.closest("[data-ind-m]");
      if (!btn) return;
      state.indMetric = btn.dataset.indM;
      document.querySelectorAll("#ind-metric-group .seg-btn").forEach(b => b.classList.toggle("active", b === btn));
      renderIndustryAndStyleAttribution();
    });
    document.getElementById("style-metric-group").addEventListener("click", ev => {
      const btn = ev.target.closest("[data-st-m]");
      if (!btn) return;
      state.styleMetric = btn.dataset.stM;
      document.querySelectorAll("#style-metric-group .seg-btn").forEach(b => b.classList.toggle("active", b === btn));
      renderIndustryAndStyleAttribution();
    });

    // 每日复盘
    document.getElementById("day-select").addEventListener("change", ev => selectDay(ev.target.value, false));
    document.getElementById("day-prev").addEventListener("click", () => stepDay(-1));
    document.getElementById("day-next").addEventListener("click", () => stepDay(1));
    document.getElementById("day-only-traded").addEventListener("change", ev => {
      state.onlyTradedDays = ev.target.checked; populateDaySelector(); renderDayInspector();
    });
    document.addEventListener("keydown", ev => {
      if (ev.key === "Escape" && state.drawerCode) { closeStockDrawer(); return; }
      const tag = (ev.target && ev.target.tagName) || "";
      if (["INPUT", "TEXTAREA", "SELECT"].includes(tag)) return;
      if (ev.key === "ArrowLeft") stepDay(-1); else if (ev.key === "ArrowRight") stepDay(1);
    });

    // 明细浏览器
    document.getElementById("explorer-tabs").addEventListener("click", ev => {
      const btn = ev.target.closest("[data-tab]");
      if (!btn) return;
      state.explorerTab = btn.dataset.tab; state.expPage = 1; state.expSortCol = null; state.expExtra = "all";
      document.querySelectorAll("#explorer-tabs .tab-btn").forEach(b => b.classList.toggle("active", b === btn));
      renderExplorer();
    });
    let searchTimer = null;
    document.getElementById("exp-search").addEventListener("input", ev => {
      clearTimeout(searchTimer);
      searchTimer = setTimeout(() => { state.expSearch = ev.target.value; state.expPage = 1; renderExplorer(); }, 120);
    });
    document.getElementById("exp-start").addEventListener("change", ev => { state.expStart = ev.target.value; state.expPage = 1; renderExplorer(); });
    document.getElementById("exp-end").addEventListener("change", ev => { state.expEnd = ev.target.value; state.expPage = 1; renderExplorer(); });
    document.getElementById("exp-filter-extra").addEventListener("change", ev => { state.expExtra = ev.target.value; state.expPage = 1; renderExplorer(); });
    document.getElementById("exp-page-size").addEventListener("change", ev => { state.expPageSize = Number(ev.target.value) || 50; state.expPage = 1; renderExplorer(); });
    document.getElementById("exp-reset").addEventListener("click", () => {
      state.expSearch = ""; state.expStart = ""; state.expEnd = ""; state.expExtra = "all"; state.expSortCol = null; state.expPage = 1;
      document.getElementById("exp-search").value = ""; document.getElementById("exp-start").value = ""; document.getElementById("exp-end").value = "";
      renderExplorer();
    });
    document.getElementById("exp-table-wrap").addEventListener("click", ev => {
      const th = ev.target.closest("th[data-sort]");
      if (!th) return;
      const col = th.dataset.sort;
      if (state.expSortCol === col) state.expSortDir = state.expSortDir === "desc" ? "asc" : "desc";
      else { state.expSortCol = col; state.expSortDir = "desc"; }
      renderExplorer();
    });
    document.getElementById("exp-pager").addEventListener("click", ev => {
      const btn = ev.target.closest("[data-page]");
      if (!btn || btn.disabled) return;
      state.expPage = Number(btn.dataset.page); renderExplorer();
    });
    document.getElementById("export-csv-btn").addEventListener("click", exportFilteredCsv);

    // 全局标的与日期跳转
    document.addEventListener("click", ev => {
      const stockEl = ev.target.closest("[data-stock]");
      if (stockEl) { openStockDrawer(stockEl.dataset.stock); return; }
      const dateEl = ev.target.closest("[data-jump-date]");
      if (dateEl) { if (state.drawerCode) closeStockDrawer(); selectDay(dateEl.dataset.jumpDate, true); }
    });
    document.getElementById("drawer-close").addEventListener("click", closeStockDrawer);
    document.getElementById("drawer-backdrop").addEventListener("click", closeStockDrawer);
    document.getElementById("drawer-filter-explorer").addEventListener("click", () => {
      if (!state.drawerCode) return;
      const code = state.drawerCode; closeStockDrawer();
      state.explorerTab = "trades"; state.expSearch = code; state.expPage = 1;
      document.getElementById("exp-search").value = code;
      document.querySelectorAll("#explorer-tabs .tab-btn").forEach(b => b.classList.toggle("active", b.dataset.tab === "trades"));
      renderExplorer();
      document.getElementById("sec-explorer").scrollIntoView({ behavior: "smooth" });
    });

    // 顶部全局标的检索
    const gInput = document.getElementById("global-stock-search");
    const gBox = document.getElementById("global-search-results");
    gInput.addEventListener("input", () => {
      const q = gInput.value.trim().toLowerCase();
      if (!q) { gBox.style.display = "none"; return; }
      const matches = INSTRUMENTS.filter(it =>
        it.code.toLowerCase().includes(q) || (it.name || "").toLowerCase().includes(q) || (it.industry || "").toLowerCase().includes(q)
      ).slice(0, 12);
      gBox.innerHTML = !matches.length
        ? `<div class="quick-search-item" style="color:var(--text-muted);cursor:default;">无匹配标的</div>`
        : matches.map(it => `<div class="quick-search-item" data-pick-stock="${escHtml(it.code)}">
            <div><strong>${escHtml(it.code)}</strong> <span class="sub-name">${escHtml(it.name || "")}</span></div>
            <div class="num ${pnlClass(it.total_pnl)}">${fmtMoney(it.total_pnl)}</div>
          </div>`).join("");
      gBox.style.display = "block";
    });
    gBox.addEventListener("click", ev => {
      const item = ev.target.closest("[data-pick-stock]");
      if (!item) return;
      gBox.style.display = "none"; gInput.value = "";
      openStockDrawer(item.dataset.pickStock);
    });
    document.addEventListener("click", ev => { if (!ev.target.closest(".quick-search-wrap")) gBox.style.display = "none"; });

    const sections = ["sec-overview", "sec-curves", "sec-returns", "sec-attribution", "sec-inspector", "sec-explorer"];
    const navMap = new Map(sections.map(id => [id, document.querySelector(`.nav-link[href="#${id}"]`)]));
    if ("IntersectionObserver" in window) {
      const obs = new IntersectionObserver(entries => {
        for (const entry of entries) {
          if (entry.isIntersecting) navMap.forEach((a, id) => a && a.classList.toggle("active", id === entry.target.id));
        }
      }, { rootMargin: "-20% 0px -70% 0px" });
      sections.forEach(id => { const el = document.getElementById(id); if (el) obs.observe(el); });
    }
  }

  function stepDay(delta) {
    const list = getNavigableDates();
    const nextIdx = list.indexOf(state.selectedDate) + delta;
    if (nextIdx >= 0 && nextIdx < list.length) selectDay(list[nextIdx], false);
  }

  function renderAllCharts() {
    renderWindowPreview();
    renderWindowSummary();
    if (!hasPlotly()) {
      document.getElementById("cdn-warning").style.display = "block";
      return;
    }
    renderEquityChart();
    renderPositionChart();
    renderActivityChart();
    renderAnnualChart();
    renderMonthlyHeatmap();
  }

  renderOverview();
  renderRangePresets();
  setupWindowControls();
  renderPeriodPresets();
  renderDailyCalendar();
  setupCalendarEvents();
  populateDaySelector();
  renderDayQuickJumps();
  renderDayInspector();
  buildExplorerTabs();
  renderExplorer();
  setupEvents();
  renderAllCharts();
  renderActiveAttrTab();
})();
</script>
</body>
</html>
"""


def build_interactive_html_report(
    results: Dict[str, Any],
    metrics: Dict[str, Any],
    benchmark_ctx: Dict[str, Any],
    *,
    output_file: Optional[str] = None,
    results_dir: Optional[str] = None,
    calendar_section_html: str = "",
) -> str:
    """构建完整交互式单文件 HTML 回测报告（含五维深度归因工作台）。"""
    df: pd.DataFrame = results["daily_records"].copy()
    if not isinstance(df.index, pd.DatetimeIndex):
        df.index = pd.to_datetime(df.index)
    df = df.sort_index()

    trades = results.get("trades") or []
    events = results.get("events") or []
    meta = results.get("meta") or {}

    candidate_dirs = [
        results_dir,
        os.path.dirname(os.path.abspath(output_file)) if output_file else None,
    ]
    run_manifest = _load_run_manifest(candidate_dirs)

    raw_title = str(meta.get("strategy_file") or run_manifest.get("strategy") or "策略回测报告")
    display_title = os.path.basename(raw_title) if ("/" in raw_title or "\\" in raw_title) else raw_title
    start_date_str = str(meta.get("start_date") or (df.index.min().strftime("%Y-%m-%d") if len(df) else ""))
    end_date_str = str(meta.get("end_date") or (df.index.max().strftime("%Y-%m-%d") if len(df) else ""))
    date_range = f"{start_date_str} 至 {end_date_str}"
    runtime_seconds = meta.get("runtime_seconds")
    if runtime_seconds is None and isinstance(run_manifest.get("runtime_seconds"), (int, float)):
        runtime_seconds = run_manifest.get("runtime_seconds")
    runtime_text = f"总用时: {runtime_seconds:.2f}s" if isinstance(runtime_seconds, (int, float)) else "总用时: 未记录"
    run_started_at = str(meta.get("run_started_at") or "未记录")
    run_finished_at = str(meta.get("run_finished_at") or "未记录")
    benchmark_code = str(meta.get("benchmark") or "-")

    base_total_value = _safe_float(meta.get("initial_total_value"))
    if not base_total_value or base_total_value <= 0:
        base_total_value = _safe_float(run_manifest.get("cash"))
    if not base_total_value or base_total_value <= 0:
        base_total_value = _safe_float(df["total_value"].iloc[0]) or 1.0
    final_total_value = _safe_float(df["total_value"].iloc[-1]) or base_total_value

    dates = [ts.strftime("%Y-%m-%d") for ts in df.index]
    total_vals = pd.to_numeric(df["total_value"], errors="coerce")
    cash_vals = (
        pd.to_numeric(df["cash"], errors="coerce")
        if "cash" in df.columns
        else pd.Series(0.0, index=df.index)
    )
    pos_vals = (
        pd.to_numeric(df["positions_value"], errors="coerce")
        if "positions_value" in df.columns
        else (total_vals - cash_vals)
    )
    pos_ratio = np.where(total_vals > 0, pos_vals / total_vals * 100.0, 0.0)
    cummax = total_vals.expanding().max()
    drawdown = np.where(cummax > 0, (total_vals - cummax) / cummax * 100.0, 0.0)
    actual_max_dd_pct = float(np.nanmin(drawdown)) if len(drawdown) else 0.0

    if "returns_pct" in df.columns and pd.to_numeric(df["returns_pct"], errors="coerce").notna().any():
        returns_pct = pd.to_numeric(df["returns_pct"], errors="coerce")
    else:
        returns_pct = (total_vals / float(base_total_value) - 1.0) * 100.0

    if "daily_returns" in df.columns:
        daily_ret = pd.to_numeric(df["daily_returns"], errors="coerce")
    else:
        daily_ret = total_vals.pct_change()
    if len(daily_ret) > 0 and pd.isna(daily_ret.iloc[0]) and base_total_value > 0:
        daily_ret = daily_ret.copy()
        daily_ret.iloc[0] = float(total_vals.iloc[0]) / float(base_total_value) - 1.0
    daily_ret_dec = daily_ret.fillna(0.0)
    daily_ret_pct = daily_ret_dec * 100.0

    bench_val_series = benchmark_ctx.get("benchmark_value")
    bench_ret_series = benchmark_ctx.get("benchmark_returns_pct")
    excess_ret_series = benchmark_ctx.get("excess_returns_pct")
    has_benchmark = bench_val_series is not None
    if has_benchmark:
        # Keep the original value until both endpoints have been subtracted.
        bench_vals_list = [_safe_float(v) for v in bench_val_series.tolist()]
        bench_ret_list = [_safe_float(v, 2) for v in bench_ret_series.tolist()] if bench_ret_series is not None else []
        excess_ret_list = [_safe_float(v, 2) for v in excess_ret_series.tolist()] if excess_ret_series is not None else []
        excess_asset_series = total_vals - pd.to_numeric(bench_val_series, errors="coerce")
        excess_asset_list = [_safe_float(v, 2) for v in excess_asset_series.tolist()]
        b_daily_raw = pd.to_numeric(bench_val_series, errors="coerce").pct_change().tolist()
        bench_daily_rets = [_safe_float(x) for x in b_daily_raw]
    else:
        bench_vals_list = []
        bench_ret_list = []
        excess_ret_list = []
        excess_asset_list = []
        bench_daily_rets = [None] * len(dates)

    norm_trades = _normalize_trades(trades)

    positions_by_date: Dict[str, List[List[Any]]] = {}
    daily_holding_count_map: Dict[str, int] = {}
    daily_floating_pnl_map: Dict[str, float] = {}
    codes_seen = {tr["code"] for tr in norm_trades}

    dp_raw = results.get("daily_positions")
    if dp_raw is not None and not getattr(dp_raw, "empty", True):
        dp = dp_raw.copy()
        if "date" in dp.columns:
            dp["date_key"] = pd.to_datetime(dp["date"], errors="coerce").dt.strftime("%Y-%m-%d")
        else:
            dp["date_key"] = ""
        code_col = next((c for c in ("code", "security", "标的") if c in dp.columns), None)
        if code_col:
            for dkey, grp in dp.groupby("date_key", sort=True):
                if not dkey or str(dkey) == "nan":
                    continue
                day_rows: List[List[Any]] = []
                fpnl_sum = 0.0
                for _, row in grp.iterrows():
                    code_str = str(row.get(code_col) or "").strip()
                    if not code_str:
                        continue
                    codes_seen.add(code_str)
                    amt = _safe_int(row.get("amount"))
                    price_v = _safe_float(row.get("price"), 3) or 0.0
                    avg_cost = _safe_float(row.get("avg_cost"), 3)
                    mv = _safe_float(row.get("value"), 2)
                    if mv is None:
                        mv = round(price_v * amt, 2)
                    fpnl = _safe_float(row.get("floating_pnl"), 2)
                    if fpnl is None and avg_cost is not None:
                        fpnl = round((price_v - avg_cost) * amt, 2)
                    fpnl = fpnl or 0.0
                    fpnl_pct = _safe_float(row.get("floating_pnl_pct"), 2)
                    if fpnl_pct is None and avg_cost and avg_cost > 0:
                        fpnl_pct = round((price_v / avg_cost - 1.0) * 100.0, 2)
                    fpnl_sum += fpnl
                    day_rows.append([code_str, amt, avg_cost, price_v, mv, fpnl, fpnl_pct])
                day_rows.sort(key=lambda item: float(item[4] or 0.0), reverse=True)
                positions_by_date[str(dkey)] = day_rows
                daily_holding_count_map[str(dkey)] = len(day_rows)
                daily_floating_pnl_map[str(dkey)] = round(fpnl_sum, 2)

    name_map = _collect_name_map(results, trades, events, candidate_dirs, codes_needed=codes_seen)

    buy_count_map: Dict[str, int] = {}
    sell_count_map: Dict[str, int] = {}
    turnover_map: Dict[str, float] = {}
    fee_map: Dict[str, float] = {}
    total_turnover = 0.0
    total_fees = 0.0
    for tr in norm_trades:
        dk = tr["date"]
        if tr["side"] > 0:
            buy_count_map[dk] = buy_count_map.get(dk, 0) + 1
        else:
            sell_count_map[dk] = sell_count_map.get(dk, 0) + 1
        turnover_map[dk] = turnover_map.get(dk, 0.0) + tr["turnover"]
        fee_map[dk] = fee_map.get(dk, 0.0) + tr["fee"]
        total_turnover += tr["turnover"]
        total_fees += tr["fee"]

    daily_total_map = {d: (_safe_float(v, 2) or 0.0) for d, v in zip(dates, total_vals.tolist())}
    returns_pct_list = [_safe_float(v, 2) for v in returns_pct.tolist()]

    # 五维深度归因计算
    industry_map, attribution_payload = compute_all_attributions(
        dates=dates,
        total_vals=[_safe_float(v, 2) for v in total_vals.tolist()],
        cash_vals=[_safe_float(v, 2) for v in cash_vals.tolist()],
        pos_ratios=[_safe_float(v, 2) or 0.0 for v in pos_ratio.tolist()],
        daily_rets=[float(x) for x in daily_ret_dec.tolist()],
        bench_daily_rets=bench_daily_rets,
        actual_returns_pct=returns_pct_list,
        actual_max_dd_pct=actual_max_dd_pct,
        base_total_value=base_total_value,
        norm_trades=norm_trades,
        events=events,
        positions_by_date=positions_by_date,
        daily_total_map=daily_total_map,
        name_map=name_map,
        codes_seen=codes_seen,
        candidate_dirs=candidate_dirs,
        run_manifest=run_manifest,
    )

    dr_clean = (
        pd.to_numeric(df["daily_returns"], errors="coerce").dropna()
        if "daily_returns" in df.columns
        else total_vals.pct_change().dropna()
    )
    annual_rows: List[Dict[str, Any]] = []
    if not dr_clean.empty:
        ann_series = (dr_clean + 1.0).groupby(dr_clean.index.year).apply(lambda s: s.prod() - 1.0) * 100.0
        bench_ann_map: Dict[int, float] = {}
        if has_benchmark:
            b_ret = pd.to_numeric(bench_val_series, errors="coerce").pct_change().dropna()
            if not b_ret.empty:
                b_ann = (b_ret + 1.0).groupby(b_ret.index.year).apply(lambda s: s.prod() - 1.0) * 100.0
                bench_ann_map = {int(yr): round(float(val), 2) for yr, val in b_ann.items()}
        for yr, val in ann_series.items():
            y_int = int(yr)
            s_val = round(float(val), 2)
            b_val = bench_ann_map.get(y_int)
            annual_rows.append(
                {
                    "year": y_int,
                    "strategy": s_val,
                    "benchmark": b_val,
                    "excess": round(s_val - b_val, 2) if b_val is not None else None,
                }
            )
    else:
        for yr in sorted(set(df.index.year.tolist())):
            annual_rows.append({"year": int(yr), "strategy": 0.0, "benchmark": None, "excess": None})

    monthly_years: List[int] = []
    monthly_matrix: List[List[Optional[float]]] = []
    if not dr_clean.empty:
        mon_series = (
            (dr_clean + 1.0)
            .groupby([dr_clean.index.year, dr_clean.index.month])
            .apply(lambda s: s.prod() - 1.0)
            * 100.0
        )
        heat_df = mon_series.unstack(level=1).reindex(columns=list(range(1, 13)))
        monthly_years = [int(y) for y in heat_df.index.tolist()]
        for y in heat_df.index:
            monthly_matrix.append([_safe_float(heat_df.loc[y, m], 2) for m in range(1, 13)])
    else:
        monthly_years = [int(y) for y in sorted(set(df.index.year.tolist()))]
        monthly_matrix = [[None] * 12 for _ in monthly_years]

    top_drawdowns = _compute_top_drawdowns(dates, total_vals.tolist(), top_n=5)
    instruments = _compute_instrument_attribution(
        norm_trades,
        events,
        positions_by_date,
        daily_total_map,
        name_map,
        industry_map,
    )

    best_day = None
    worst_day = None
    if len(dates) > 0:
        dr_list = [_safe_float(x, 3) or 0.0 for x in daily_ret_pct.tolist()]
        best_i = int(np.argmax(dr_list))
        worst_i = int(np.argmin(dr_list))
        best_day = {"date": dates[best_i], "pct": round(dr_list[best_i], 2)}
        worst_day = {"date": dates[worst_i], "pct": round(dr_list[worst_i], 2)}

    percent_keys = {
        "策略收益", "策略年化收益", "基准收益", "基准年化收益", "累计超额收益",
        "策略波动率", "波动率", "下行波动率", "最大回撤", "日胜率", "交易胜率", "胜率",
    }
    int_keys = {"最大回撤持续天数", "日盈利天数", "日亏损天数", "交易盈利次数", "交易亏损次数", "交易天数", "交易次数"}
    metrics_list: List[Dict[str, Any]] = []
    for key, val in metrics.items():
        if isinstance(val, (np.generic,)):
            val = val.item()
        if isinstance(val, (int, float)) and not math.isfinite(float(val)):
            fmt = "∞" if float(val) > 0 else "-∞"
            raw_val: Any = None
        elif key in percent_keys and isinstance(val, (int, float)):
            fmt = f"{float(val):+.2f}%" if ("收益" in key) else f"{float(val):.2f}%"
            raw_val = round(float(val), 4)
        elif key in int_keys and isinstance(val, (int, float)):
            fmt = f"{int(round(float(val))):,}"
            raw_val = int(round(float(val)))
        elif isinstance(val, float):
            fmt = f"{val:.4f}"
            raw_val = round(val, 4)
        else:
            fmt = str(val)
            raw_val = str(val)
        metrics_list.append({"key": str(key), "value": raw_val, "formatted": fmt})

    compact_trades = [
        [
            tr["date"], tr["time"], tr["code"], tr["side"], tr["amount"],
            tr["price"], tr["turnover"], tr["commission"], tr["tax"], tr["fee"],
        ]
        for tr in norm_trades
    ]

    norm_events: List[Dict[str, Any]] = []
    for ev in events or []:
        if not isinstance(ev, dict):
            continue
        clean_ev: Dict[str, Any] = {}
        for k, v in ev.items():
            if isinstance(v, (np.generic,)):
                v = v.item()
            if isinstance(v, float) and not math.isfinite(v):
                v = None
            elif isinstance(v, (pd.Timestamp, datetime)):
                v = _format_ts(v)
            clean_ev[str(k)] = v
        norm_events.append(clean_ev)

    # 仅保留本次回测涉及标的的行业映射，保持 JSON 紧凑
    compact_industries = {c: industry_map[c] for c in codes_seen if c in industry_map}

    report_payload: Dict[str, Any] = {
        "meta": {
            "title": display_title,
            "full_path": raw_title,
            "start_date": start_date_str,
            "end_date": end_date_str,
            "date_range": date_range,
            "benchmark": benchmark_code,
            "runtime_seconds": _safe_float(runtime_seconds, 2),
            "runtime_text": runtime_text,
            "run_started_at": run_started_at,
            "run_finished_at": run_finished_at,
            "initial_cash": round(base_total_value, 2),
            "final_value": round(final_total_value, 2),
            "trading_days": len(dates),
            "trade_count": len(norm_trades),
            "total_turnover": round(total_turnover, 2),
            "total_fees": round(total_fees, 2),
            "price_basis": run_manifest.get("price_basis"),
            "intraday_source": run_manifest.get("intraday_source"),
            "has_benchmark": has_benchmark,
            "has_positions": bool(positions_by_date),
            "best_day": best_day,
            "worst_day": worst_day,
        },
        "metrics": metrics_list,
        "metrics_map": {m["key"]: m for m in metrics_list},
        "daily": {
            "dates": dates,
            "total_value": [_safe_float(v) for v in total_vals.tolist()],
            "cash": [_safe_float(v, 2) for v in cash_vals.tolist()],
            "positions_value": [_safe_float(v, 2) for v in pos_vals.tolist()],
            "position_ratio": [_safe_float(v, 2) for v in pos_ratio.tolist()],
            "returns_pct": returns_pct_list,
            "daily_returns_pct": [_safe_float(v, 3) for v in daily_ret_pct.tolist()],
            "drawdown_pct": [_safe_float(v, 2) for v in drawdown.tolist()],
            "benchmark_value": bench_vals_list,
            "benchmark_returns_pct": bench_ret_list,
            "excess_returns_pct": excess_ret_list,
            "excess_asset_value": excess_asset_list,
            "holding_count": [daily_holding_count_map.get(d, 0) for d in dates],
            "floating_pnl": [daily_floating_pnl_map.get(d, 0.0) for d in dates],
            "buy_count": [buy_count_map.get(d, 0) for d in dates],
            "sell_count": [sell_count_map.get(d, 0) for d in dates],
            "turnover": [round(turnover_map.get(d, 0.0), 2) for d in dates],
            "fee": [round(fee_map.get(d, 0.0), 2) for d in dates],
        },
        "drawdowns": top_drawdowns,
        "annual": annual_rows,
        "monthly": {
            "years": monthly_years,
            "months": list(range(1, 13)),
            "matrix": monthly_matrix,
        },
        "instruments": instruments,
        "attribution": attribution_payload,
        "positions": positions_by_date,
        "trades": compact_trades,
        "events": norm_events,
        "names": name_map,
        "industries": compact_industries,
    }

    html_doc = _render_report_html(report_payload)
    if output_file:
        with open(output_file, "w", encoding="utf-8") as fp:
            fp.write(html_doc)
    return html_doc


def _render_report_html(report_payload: Dict[str, Any]) -> str:
    """Render an existing report payload without reconstructing trades or metrics."""
    meta = report_payload["meta"]
    chart_schema = {
        "equity_axis_left": {"title": {"text": "资产 / 超额资产 (元)"}},
        "equity_axis_right": {"title": {"text": "回撤 (%)"}},
        "monthly_yaxis": {"autorange": "reversed"},
    }

    extra_badges = []
    if meta.get("price_basis"):
        basis_label = "后复权 (post)" if meta["price_basis"] == "post" else str(meta["price_basis"])
        extra_badges.append(f"<span class='chip chip-info'>口径: {html_lib.escape(basis_label)}</span>")
    if meta.get("intraday_source"):
        extra_badges.append(f"<span class='chip'>盘中: {html_lib.escape(str(meta['intraday_source']))}</span>")

    replacements = {
        "__TITLE__": html_lib.escape(meta["title"]),
        "__FULL_PATH__": html_lib.escape(meta["full_path"]),
        "__DATE_RANGE__": html_lib.escape(meta["date_range"]),
        "__BENCHMARK__": html_lib.escape(meta["benchmark"]),
        "__TRADING_DAYS__": f"{meta['trading_days']:,}",
        "__TRADE_COUNT__": f"{meta['trade_count']:,}",
        "__EXTRA_BADGES__": "".join(extra_badges),
        "__RUN_STARTED__": html_lib.escape(meta["run_started_at"]),
        "__RUN_FINISHED__": html_lib.escape(meta["run_finished_at"]),
        "__RUNTIME_TEXT__": html_lib.escape(meta["runtime_text"]),
        "__METRICS_COUNT__": str(len(report_payload["metrics"])),
        "__PLOTLY_CDN_URL__": PLOTLY_CDN_URL,
        "__PLOTLY_CDN_INTEGRITY__": PLOTLY_CDN_INTEGRITY,
        "__PAYLOAD_JSON__": _safe_json_for_script(report_payload),
        "__SCHEMA_JSON__": _safe_json_for_script(chart_schema),
    }

    html_doc = _HTML_TEMPLATE
    for placeholder, replacement in replacements.items():
        html_doc = html_doc.replace(placeholder, replacement)
    return html_doc
