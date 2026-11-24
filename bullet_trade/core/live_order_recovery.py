"""Match QMT records to saved orders and reconstruct cumulative executions."""
from __future__ import annotations

from datetime import date, datetime

from .live_execution import number
from .models import security_code_aliases


def broker_id(record):
    return str(record.get("order_id") or record.get("entrust_id") or "")


def _record_date(record):
    raw = record.get("raw") if isinstance(record.get("raw"), dict) else {}
    stamp = (raw.get("m_strInsertDate") or raw.get("m_strTradeDate") or record.get("order_date")
             or record.get("trade_date") or record.get("order_time") or record.get("add_time") or record.get("trade_time")
             or record.get("time"))
    if isinstance(stamp, datetime):
        return stamp.date()
    text = str(int(stamp) if isinstance(stamp, float) and stamp.is_integer() else stamp or "").strip()
    try:
        if text.isdigit() and len(text) in (10, 13):
            return datetime.fromtimestamp(int(text[:10])).date()
        digits = text[:10].replace("-", "")
        if len(digits) >= 8 and digits[:8].isdigit():
            return datetime.strptime(digits[:8], "%Y%m%d").date()
    except (ValueError, OSError, OverflowError):
        return None
    return None


def matching_records(saved, records, today):
    """Return matching rows, or None when an undated contract could belong to either day."""
    submitted = date.fromisoformat(saved["created_at"][:10])
    tag = saved.get("remark")
    symbols = security_code_aliases(saved["security"])
    matches = []
    for record in records:
        if not tag and not saved.get("broker_id"):
            # Legacy local intent without a contract or client tag. A record for the
            # same security cannot safely be attributed to another order.
            if not record.get("security") or record["security"] in symbols:
                return None
            continue
        remark = str(record.get("order_remark") or record.get("remark") or "").rsplit("|", 1)[-1]
        same_tag = bool(tag and remark == tag)
        if not same_tag and not (saved.get("broker_id") and broker_id(record) == str(saved["broker_id"])):
            continue
        if record.get("security") and record["security"] not in symbols:
            continue
        if isinstance(record.get("is_buy"), bool) and record["is_buy"] != saved["is_buy"]:
            continue
        day = _record_date(record)
        if day is not None and day != submitted:
            continue
        if tag and remark.startswith("bt:") and not same_tag:
            continue
        if not same_tag and day is None and submitted != today:
            return None
        matches.append(record)
    return matches


def cumulative_trade_fill(trades):
    """Build a cumulative fill from distinct broker trade IDs, including reported fees."""
    executions = {}
    for trade in trades:
        tid = trade.get("trade_id") or trade.get("trade_no") or trade.get("id")
        quantity = number(trade.get("amount", trade.get("volume")))
        price = number(trade.get("price", trade.get("trade_price")))
        if not tid or quantity <= 0 or not quantity.is_integer() or price <= 0:
            raise ValueError("成交明细缺少成交编号、数量或价格")
        execution = (int(quantity), quantity * price, number(trade.get("commission")), number(trade.get("tax")))
        if executions.setdefault(str(tid), execution) != execution:
            raise ValueError("同一成交编号的回报不一致")
    quantity, value, commission, tax = map(sum, zip(*executions.values()))
    return {"filled": quantity, "price": value / quantity, "commission": commission, "tax": tax}


def position_totals(account):
    """Validate the broker snapshot before treating an absent position as zero."""
    if not isinstance(account, dict) or number(account.get("available_cash"), -1) < 0:
        raise ValueError("券商资金快照不完整")
    positions = account.get("positions")
    if not isinstance(positions, list) or (not positions and number(account.get("market_value")) > 0):
        raise ValueError("券商持仓快照不完整")
    amounts = {}
    for position in positions:
        if not isinstance(position, dict):
            raise ValueError("券商持仓行格式无效")
        security = position.get("security")
        amount = number(position.get("amount", position.get("total_amount")), -1)
        if not security or amount < 0 or not float(amount).is_integer():
            raise ValueError("券商持仓缺少证券或有效数量")
        amounts[security] = amounts.get(security, 0) + int(amount)
    return amounts


def has_unresolved_freeze(account, row, today):
    if row["is_buy"]:
        # Yesterday's order cannot account for today's new buy reservations.
        cash_frozen = account.get("locked_cash", account.get("frozen_cash"))
        return row["created_at"][:10] == today.isoformat() and number(cash_frozen) > 0
    symbols = security_code_aliases(row["security"])
    positions = [p for p in account["positions"] if p["security"] in symbols]
    if any(number(p.get("frozen")) > 0 for p in positions):
        return True
    available = sum(number(p.get("closeable_amount", p.get("amount", p.get("total_amount")))) for p in positions)
    held = sum(number(p.get("amount", p.get("total_amount"))) for p in positions)
    return available < min(held, row["amount"] - row["applied_amount"])
