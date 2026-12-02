"""Cash reservations and cumulative fills for physical accounts with virtual portfolios.

This state is saved in the same snapshot as positions/cash. A broker acknowledgement,
an elapsed timeout and a completed fill are deliberately different states.
"""
from __future__ import annotations

import copy
import math
from dataclasses import asdict, dataclass, field, fields
from datetime import date
from typing import Any, Dict, Optional

from .models import SecurityPositionMap


TERMINAL = {"filled", "held", "rejected", "cancelled", "canceled", "partly_canceled", "reconciled"}


def number(value, default=0.0):
    try:
        result = float(value)
        return result if math.isfinite(result) else default
    except (TypeError, ValueError):
        return default


def frozen_cash_amount(account):
    locked = account.get("locked_cash")
    if locked is None:
        locked = account.get("frozen_cash")
    return 0.0 if locked is None else number(locked, None)


def position_totals(account):
    """Validate the broker snapshot before treating an absent position as zero."""
    if not isinstance(account, dict) or number(account.get("available_cash"), -1) < 0:
        raise ValueError("券商资金快照不完整")
    positions = account.get("positions")
    if not isinstance(positions, list) or (not positions and number(account.get("market_value")) > 0):
        raise ValueError("券商持仓快照不完整")
    amounts = SecurityPositionMap()
    for position in positions:
        if not isinstance(position, dict):
            raise ValueError("券商持仓行格式无效")
        security = position.get("security")
        amount = number(position.get("amount", position.get("total_amount")), -1)
        if not security or amount < 0 or not float(amount).is_integer():
            raise ValueError("券商持仓缺少证券或有效数量")
        amounts[security] = amounts.get(security, 0) + int(amount)
    return amounts


@dataclass
class ExecutionLedger:
    orders: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    expected_positions: Dict[str, int] = field(default_factory=SecurityPositionMap)
    cash_pending: bool = False
    last_fill_at: Optional[str] = None
    broker_cash: Optional[float] = None
    observed_broker_cash: Optional[float] = None
    rejection_cash_limit: Optional[float] = None
    block_reason: str = ""
    fee_allowance: float = 0.0
    fee_day: Optional[str] = None
    fee_positions: Dict[str, int] = field(default_factory=SecurityPositionMap)

    def reserve(self, key, plan, created_at, *, cash_price=None):
        if key in self.orders:
            return self.orders[key]
        price = number(cash_price or plan.get("price") or plan["last_price"])
        row = dict(plan)
        row.update(
            local_id=key, broker_id=None, created_at=created_at, status="submitting",
            applied_amount=0, applied_value=0.0, applied_fees=0.0,
            cash_price=price, terminal=False,
        )
        self.orders[key] = row
        return row

    def pending(self, pindex=None):
        return [r for r in self.orders.values() if not r["terminal"]
                and (pindex is None or r["pindex"] == pindex)]

    def reserved_cash(self, pindex=None):
        return sum(self.order_reserve(r) for r in self.pending(pindex))

    @staticmethod
    def order_reserve(row):
        if not row["is_buy"] or row["terminal"]:
            return 0.0
        remaining = max(0, row["amount"] - row["applied_amount"])
        value = remaining * row["cash_price"]
        return value + max(5.0, value * 0.001) if remaining else 0.0

    def pending_value(self, pindex=None):
        return sum(max(0, r["amount"] - r["applied_amount"]) * r["last_price"]
                   for r in self.pending(pindex) if r["is_buy"])

    def update(self, key, snapshot, *, max_delta=None):
        """Return only newly confirmed quantity, notional and fees; never replay a fill."""
        row = self.orders[key]
        raw_status = snapshot.get("status", row["status"])
        status = str(getattr(raw_status, "value", raw_status) or "unknown").lower()
        quantity = None
        for field in ("filled_amount", "filled", "traded_volume", "trade_volume", "filled_volume"):
            if snapshot.get(field) is not None:
                quantity = max(0, int(number(snapshot[field])))
                break
        if quantity is None:
            if status in {"cancelled", "canceled", "partly_canceled"}:
                row["status"] = "settlement_pending"
                return 0, 0.0, 0.0
            quantity = row["amount"] if status in {"filled", "held"} else row["applied_amount"]
        quantity = min(quantity, row["amount"])
        # Out-of-order reports cannot undo a fill or reopen a completed order.
        if quantity < row["applied_amount"] or row["terminal"]:
            return 0, 0.0, 0.0
        delta = quantity - row["applied_amount"]
        if max_delta is not None and delta > max_delta:
            row["status"] = "settlement_pending"
            row["accounting_error"] = "sell_position_mismatch"
            return 0, 0.0, 0.0
        row.pop("accounting_error", None)
        value = row["applied_value"]
        if delta:
            price = next((number(snapshot.get(f)) for f in
                          ("filled_price", "trade_price", "traded_price", "price") if number(snapshot.get(f)) > 0), 0.0)
            if price <= 0:
                row["status"] = "settlement_pending"
                return 0, 0.0, 0.0
            value = quantity * price
            if value <= row["applied_value"]:
                row["status"] = "settlement_pending"
                return 0, 0.0, 0.0
        fees = max(row["applied_fees"], sum(number(snapshot.get(f)) for f in ("commission", "tax")))
        value_delta = value - row["applied_value"]
        fees_delta = fees - row["applied_fees"]
        row.update(status=status, applied_amount=quantity, applied_value=value, applied_fees=fees)
        row["terminal"] = status in TERMINAL
        # A filled status with an incomplete quantity must still be reconciled.
        if status in {"filled", "held"} and quantity < row["amount"]:
            row["terminal"] = False
            row["status"] = "settlement_pending"
        if delta or fees_delta:
            self.cash_pending = True
        return delta, value_delta, fees_delta

    @staticmethod
    def _unreported_fee_limit(value, fees):
        return max(0.0, value * 0.003 + 5.0 - fees) if value > 0 else 0.0

    def _set_fee_day(self, day):
        if self.fee_day != day:
            self.fee_day = day
            self.fee_allowance = 0.0
            self.fee_positions.clear()

    def record_fill_position(self, row, position_amount, value_delta, fees_delta, now):
        security = row["security"]
        self.expected_positions[security] = position_amount
        self.last_fill_at = now.isoformat()
        self._set_fee_day(now.date().isoformat())
        if row["created_at"][:10] == self.fee_day:
            self.fee_positions[security] = position_amount
            value, fees = row["applied_value"], row["applied_fees"]
            old_limit = self._unreported_fee_limit(value - value_delta, fees - fees_delta)
            new_limit = self._unreported_fee_limit(value, fees)
            self.fee_allowance = max(0.0, self.fee_allowance + new_limit - old_limit)

    def check_cash(self, snapshot, virtual_cash, *, trading_day=None):
        """Validate economics, not time since the last fill or number of polls.

        available_cash excludes broker freezes. With no local pending orders, the
        sum of available and frozen cash can be reconciled to the virtual ledger.
        Unexplained changes need a complete, internally consistent account view.
        """
        self._set_fee_day(trading_day or date.today().isoformat())
        cash = number(snapshot.get("available_cash"), None)
        if cash is None or cash < 0:
            self.block_reason = "missing_cash"
            return False
        self.observed_broker_cash = cash
        if self.rejection_cash_limit is not None and cash > self.rejection_cash_limit + 1.0:
            self.block_reason = "broker_cash_rejected"
            return False
        if self.pending():
            self.block_reason = "pending_orders"
            return False
        try:
            quantities = position_totals(snapshot)
        except ValueError:
            self.block_reason = "positions_before_fill" if self.cash_pending else "cash_nav_mismatch"
            return False
        market_value = 0.0
        for pos in snapshot["positions"]:
            value = number(pos.get("market_value", pos.get("value")))
            if value <= 0:
                amount = number(pos.get("amount", pos.get("total_amount")))
                value = amount * number(pos.get("current_price", pos.get("price")))
            market_value += value
        if self.cash_pending and any(quantities.get(s, 0) != q for s, q in self.expected_positions.items()):
            self.block_reason = "positions_before_fill"
            return False
        frozen = frozen_cash_amount(snapshot)
        if frozen is None or frozen < 0:
            self.block_reason = "missing_cash"
            return False
        delta = cash + frozen - virtual_cash
        total = number(snapshot.get("total_value"), None)
        tolerance = max(5.0, abs(total or 0) * 0.0001)
        consistent = total is not None and abs(total - cash - frozen - market_value) <= tolerance
        # The broker can publish gross sale proceeds before charging several orders' fees together.
        fee_debit = (-self.fee_allowance <= delta < 0 and bool(self.fee_positions)
                     and all(quantities.get(s, 0) == q for s, q in self.fee_positions.items()))
        if abs(delta) > 1.0 and not consistent and not fee_debit:
            self.block_reason = "cash_nav_mismatch"
            return False
        self.cash_pending = False
        self.broker_cash = cash
        self.rejection_cash_limit = None
        self.expected_positions.clear()
        self.block_reason = ""
        return True

    def export(self):
        return {"version": 1, **asdict(self)}

    def restore(self, state, *, trading_day=None, virtual_cash=None, positions=None):
        if not state:
            return
        if state.get("version") != 1:
            raise ValueError("Unsupported execution ledger snapshot version")
        for item in fields(self):
            if item.name in state:
                setattr(self, item.name, copy.deepcopy(state[item.name]))
        self.expected_positions = SecurityPositionMap(self.expected_positions)
        self.fee_positions = SecurityPositionMap(self.fee_positions)
        if "fee_day" not in state and trading_day is not None:
            # Old checkpoints cleared the allowance on a gross-cash match. Recover only the
            # already observed shortfall, bounded by this day's confirmed, unreported fees.
            self.fee_day = trading_day
            self.fee_positions.clear()
            limit = 0.0
            for row in self.orders.values():
                if row["created_at"][:10] == trading_day and row["applied_amount"] > 0:
                    limit += self._unreported_fee_limit(row["applied_value"], row["applied_fees"])
                    if positions is not None:
                        self.fee_positions[row["security"]] = positions.get(row["security"], 0)
            same_day = (self.last_fill_at or "")[:10] == trading_day
            allowance = number(state.get("fee_allowance")) if same_day else 0.0
            if (same_day and self.block_reason == "cash_nav_mismatch" and self.cash_pending and not self.pending()
                    and virtual_cash is not None and self.observed_broker_cash is not None):
                shortfall = virtual_cash - self.observed_broker_cash
                if 0 < shortfall <= limit:
                    allowance = max(allowance, shortfall)
            self.fee_allowance = min(limit, allowance)
