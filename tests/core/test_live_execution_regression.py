"""Offline regressions for live order settlement and cash reservations."""
from __future__ import annotations

import asyncio
import copy
import json
from dataclasses import asdict
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from bullet_trade.broker.base import BrokerBase
from bullet_trade.core.globals import reset_globals
from bullet_trade.core.live_engine import LiveEngine, _PendingVirtualOrder, _ResolvedOrder
from bullet_trade.core.live_runtime import (
    init_live_runtime, close_live_runtime, register_portfolio, register_execution_state,
    register_portfolio_price_refresher, save_g,
)
from bullet_trade.core.models import Order, Position, SubPortfolio
from bullet_trade.core.orders import order, clear_order_queue, LimitOrderStyle
from bullet_trade.core.runtime import set_current_engine


class Broker(BrokerBase):
    def __init__(self):
        super().__init__("offline")
        self._connected = True
        self.statuses = {}
        self.submitted = []
        self.snapshot = {}
        self.reject = False

    def connect(self): return True
    def disconnect(self): return True
    def get_account_info(self): return self.snapshot
    def get_positions(self): return self.snapshot.get("positions", [])
    def supports_account_sync(self): return True
    def supports_orders_sync(self): return True
    def sync_account(self): return copy.deepcopy(self.snapshot)
    def sync_orders(self): return self.get_orders()
    def get_orders(self, **kwargs):
        return [dict(s, order_id=k) for k, s in self.statuses.items()]
    async def buy(self, security, amount, price=None, **kwargs):
        self.submitted.append((security, amount, price))
        if self.reject:
            raise RuntimeError("status=rejected [260200][可用资金不足]")
        key = str(len(self.submitted))
        self.statuses[key] = {"security": security, "status": "filling", "filled": 0, "price": 0}
        return key
    async def sell(self, *args, **kwargs): return await self.buy(*args, **kwargs)
    async def get_order_status(self, key): return self.statuses.get(key, {})
    async def cancel_order(self, key): return True


@pytest.fixture
def engine(tmp_path, monkeypatch):
    strategy = tmp_path / "strategy.py"
    strategy.write_text("def initialize(context): pass\n", encoding="utf-8")
    eng = LiveEngine(strategy, broker_factory=Broker, live_config={
        "runtime_dir": str(tmp_path / "runtime"), "g_autosave_enabled": False,
        "account_sync_enabled": False, "order_sync_enabled": False,
        "tick_sync_enabled": False, "risk_check_enabled": False, "broker_heartbeat_interval": 0,
    })
    eng.broker = Broker()
    eng._risk = None
    eng.context.current_dt = datetime(2026, 11, 5, 9, 34)
    eng._portfolio.subportfolios = {
        0: SubPortfolio(available_cash=0),
        1: SubPortfolio(available_cash=100_000, transferable_cash=100_000),
    }
    eng._portfolio.update_value()
    eng.broker.snapshot = {"available_cash": 100_000, "total_value": 100_000, "positions": []}
    init_live_runtime(str(tmp_path / "runtime"))
    register_portfolio(eng._portfolio)
    register_execution_state(eng._execution.export, eng._execution_lock)
    ticks = {s: SimpleNamespace(last_price=10.0, high_limit=11.0, low_limit=9.0, paused=False)
             for s in ("000001.XSHE", "000002.XSHE")}
    monkeypatch.setattr("bullet_trade.core.live_engine.get_current_data", lambda: ticks)
    yield eng
    close_live_runtime(save=False)
    set_current_engine(None)
    clear_order_queue()
    reset_globals()


def make_order(engine, key="order1", security="000001.XSHE", amount=1000, price=10.0, is_buy=True):
    obj = Order(order_id=key, security=security, amount=amount, is_buy=is_buy, pindex=1)
    plan = _ResolvedOrder(security, amount, is_buy, price, price, 1, 0, False)
    engine._execution.reserve(key, asdict(plan), datetime.now().isoformat())
    return obj, plan


def snapshot(engine, cash=None, *, total=None):
    sp = engine._portfolio.subportfolios[1]
    positions = [{"security": s, "amount": p.total_amount, "current_price": p.price,
                  "market_value": p.value, "avg_cost": p.avg_cost}
                 for s, p in sp.positions.items()]
    cash = sp.available_cash if cash is None else cash
    return {"available_cash": cash, "positions": positions,
            "total_value": cash + sum(p["market_value"] for p in positions) if total is None else total}


def test_nov05_old_cash_is_not_a_deposit_after_30_seconds(engine):
    sp = engine._portfolio.subportfolios[1]
    sp.available_cash = 11_434_970.20
    sp.positions["600183.XSHG"] = Position(security="600183.XSHG", total_amount=100,
                                          price=82908.1568, value=8_290_815.68)
    before_nav = sp.available_cash + sp.positions["600183.XSHG"].value
    spends = [2_532_581.6, 2_519_598.5, 2_525_514.0, 2_536_434.88]
    for i, value in enumerate(spends):
        obj, plan = make_order(engine, str(i), "new%d.XSHE" % i, 100, value / 100)
        engine._apply_virtual_order_fill(obj, plan, {"status": "filled", "filled": 100, "price": value / 100})
    assert sp.available_cash == pytest.approx(1_320_841.22)
    old = snapshot(engine, cash=11_434_970.20, total=before_nav)
    for _ in range(4):
        engine._apply_account_snapshot(old)
    assert sp.available_cash == pytest.approx(1_320_841.22)
    assert engine._portfolio.total_value == pytest.approx(before_nav)
    assert engine.get_execution_budget(1)["blocked"]
    assert engine._cap_buy_amount_by_available_cash("000001.XSHE", 10000, 10, 10, 11, False, 1) == 0
    # A consistent cash update (including actual fees) releases the guard.
    engine._apply_account_snapshot(snapshot(engine, cash=sp.available_cash - 2200))
    assert engine.get_execution_budget(1)["cash_ready"]
    assert sp.available_cash == pytest.approx(1_318_641.22)


def test_old_positions_cannot_replace_new_fill_before_cash_catches_up(engine):
    obj, plan = make_order(engine)
    engine._apply_virtual_order_fill(obj, plan, {"status": "filled", "filled": 1000, "price": 10})
    engine._suppress_position_sync_until = datetime.now() - timedelta(minutes=10)
    engine._apply_account_snapshot({"available_cash": 100000, "total_value": 100000, "positions": []})
    assert engine._portfolio.subportfolios[1].positions[obj.security].total_amount == 1000
    assert engine._execution.block_reason == "positions_before_fill"


def test_partial_fill_cancel_and_duplicate_reports_are_incremental(engine):
    obj, plan = make_order(engine)
    first = {"status": "filling", "filled": 300, "price": 10.0}
    assert engine._apply_virtual_order_fill(obj, plan, first)
    assert not engine._apply_virtual_order_fill(obj, plan, first)
    assert engine.get_execution_budget(1)["pending_value"] == 7000
    second = {"status": "partly_canceled", "filled": 500, "price": 10.2, "commission": 5.0}
    assert engine._apply_virtual_order_fill(obj, plan, second)
    assert not engine._apply_virtual_order_fill(obj, plan, second)
    assert not engine._apply_virtual_order_fill(obj, plan, first)
    sp = engine._portfolio.subportfolios[1]
    assert sp.available_cash == pytest.approx(100000 - 5100 - 5)
    assert sp.positions[obj.security].total_amount == 500
    assert engine.get_execution_budget(1)["reserved_cash"] == 0


def test_valid_deposit_withdrawal_and_external_freeze(engine):
    engine._apply_account_snapshot(snapshot(engine, cash=120000))
    assert engine._portfolio.subportfolios[1].available_cash == 120000
    engine._apply_account_snapshot(snapshot(engine, cash=90000))
    assert engine._portfolio.subportfolios[1].available_cash == 90000
    frozen = snapshot(engine, cash=70000, total=90000)
    frozen["frozen_cash"] = 20000
    engine._apply_account_snapshot(frozen)
    assert engine._portfolio.subportfolios[1].available_cash == 90000
    assert engine.get_execution_budget(1)["available_cash"] == 70000
    make_order(engine, amount=6000)
    assert 9900 < engine.get_execution_budget(1)["available_cash"] < 10000


def test_late_fee_debits_use_only_unspent_same_day_allowance(engine):
    obj, plan = make_order(engine)
    engine._apply_virtual_order_fill(obj, plan, {"status": "filling", "filled": 400, "price": 10})
    engine._apply_virtual_order_fill(obj, plan, {"status": "filled", "filled": 1000, "price": 10, "commission": 4})
    sp = engine._portfolio.subportfolios[1]
    engine._apply_account_snapshot(snapshot(engine))
    assert engine.get_execution_budget(1)["cash_ready"]
    assert engine._execution.fee_allowance == pytest.approx(31)  # One order minimum, less the fee already booked.

    debit = snapshot(engine, cash=sp.available_cash - 10, total=105000)
    engine._apply_account_snapshot(debit)
    engine._apply_account_snapshot(debit)
    assert sp.available_cash == pytest.approx(89986)
    assert engine._execution.fee_allowance == pytest.approx(21)
    cents = snapshot(engine, cash=89985.74, total=105000)
    engine._apply_account_snapshot(cents)
    assert sp.available_cash == pytest.approx(89985.74)
    assert engine._execution.fee_allowance == pytest.approx(20.74)
    saved = engine._execution.export()
    engine._restore_execution_state(saved)

    for delta in (-22, 10):
        engine._apply_account_snapshot(snapshot(engine, cash=sp.available_cash + delta, total=105000))
        assert engine.get_execution_budget(1)["blocked"]
        assert sp.available_cash == pytest.approx(89985.74)
    clock = engine._now()
    engine._now = lambda: clock + timedelta(days=1)
    engine._apply_account_snapshot(snapshot(engine, cash=89976, total=105000))
    assert engine.get_execution_budget(1)["blocked"]
    assert sp.available_cash == pytest.approx(89985.74)


@pytest.mark.parametrize("bad_positions", [None, [], [{"security": "000001.XSHE"}]])
def test_fee_sized_debit_requires_broker_fill_quantities(engine, bad_positions):
    obj, plan = make_order(engine)
    engine._apply_virtual_order_fill(obj, plan, {"status": "filled", "filled": 1000, "price": 10})
    engine._apply_account_snapshot({"available_cash": 89980, "total_value": 105000, "positions": bad_positions})
    assert engine.get_execution_budget(1)["block_reason"] == "positions_before_fill"
    assert engine._portfolio.subportfolios[1].available_cash == 90000
    current = snapshot(engine, cash=89980, total=105000)
    current["positions"][0]["security"] = "000001.SZ"
    engine._apply_account_snapshot(current)
    assert engine.get_execution_budget(1)["cash_ready"]
    assert engine._portfolio.subportfolios[1].available_cash == 89980


@pytest.mark.asyncio
async def test_confirmed_order_syncs_cash_at_end_of_submission(engine):
    async def filled(order_id):
        engine.broker.snapshot = {
            "available_cash": 98997, "total_value": 100000,
            "positions": [{"security": "000001.XSHE", "amount": 100, "market_value": 1000}],
        }
        return {"status": "filled", "filled": 100, "price": 10}

    engine.broker.get_order_status = filled
    order("000001.XSHE", 100, LimitOrderStyle(10), pindex=1, wait_timeout=0)
    await engine._process_orders(engine.context.current_dt)
    assert engine._portfolio.subportfolios[1].available_cash == 98997
    assert engine.get_execution_budget(1)["cash_ready"]


@pytest.mark.asyncio
async def test_slow_account_poll_cannot_restore_cash_from_before_a_fill(engine, monkeypatch):
    engine._loop = asyncio.get_running_loop()
    started, release = asyncio.Event(), asyncio.Event()
    before = snapshot(engine)

    async def delayed_read(query):
        started.set()
        await release.wait()
        return before

    monkeypatch.setattr(engine, "_run_blocking", delayed_read)
    poll = asyncio.create_task(engine._account_sync_step())
    await started.wait()
    try:
        obj, plan = make_order(engine)
        engine._apply_virtual_order_fill(obj, plan, {"status": "filled", "filled": 1000, "price": 10})
        engine.broker.snapshot = snapshot(engine, cash=89980)
        engine.refresh_account_snapshot(force=True)
    finally:
        release.set()
        await poll
    sp = engine._portfolio.subportfolios[1]
    assert sp.available_cash == 89980
    assert sp.positions[obj.security].total_amount == 1000
    assert engine.get_execution_budget(1)["cash_ready"]


def test_cancel_without_cumulative_quantity_keeps_reservation(engine):
    obj, plan = make_order(engine)
    engine._apply_virtual_order_fill(obj, plan, {"status": "canceled"})
    assert engine._execution.pending()
    assert engine.get_execution_budget(1)["reserved_cash"] > 10000


def test_incomplete_terminal_snapshot_does_not_report_completion(engine):
    obj, plan = make_order(engine)
    engine._register_order(obj)
    engine._broker_order_index["1"] = obj.order_id
    report = {"order_id": "1", "status": "filled", "filled": 0, "price": 0}
    engine._apply_virtual_order_fill(obj, plan, report)
    engine._apply_order_snapshots([report])
    assert obj.status == "settlement_pending"
    assert engine._execution.pending()


@pytest.mark.asyncio
async def test_lost_ack_is_recovered_by_unique_remark_without_resubmitting(engine):
    obj, plan = make_order(engine)
    engine._execution.orders[obj.order_id]["remark"] = "unique-local-intent"
    engine._pending_virtual_orders["unknown:" + obj.order_id] = _PendingVirtualOrder(obj, plan, datetime.now())
    engine.broker.statuses["42"] = {"status": "filled", "filled": 1000, "price": 10,
                                    "order_remark": "unique-local-intent"}
    engine._loop = asyncio.get_running_loop()
    await engine._order_sync_step()
    assert not engine._pending_virtual_orders
    assert not engine.broker.submitted
    assert engine._portfolio.subportfolios[1].positions[obj.security].total_amount == 1000


def test_counter_cash_limit_is_not_overwritten_by_old_account_query(engine):
    engine._record_buy_cash_rejection("[260200][可用资金不足][v_enable_balance_t=88834.89]")
    engine.context.current_dt += timedelta(minutes=1)
    engine._apply_account_snapshot(snapshot(engine))
    assert engine.get_execution_budget(1)["blocked"]
    engine._apply_account_snapshot(snapshot(engine, cash=88834.89))
    assert not engine.get_execution_budget(1)["blocked"]


def test_partial_sell_credits_only_executed_amount(engine):
    sp = engine._portfolio.subportfolios[1]
    sp.positions["000001.XSHE"] = Position(security="000001.XSHE", total_amount=1000,
                                          closeable_amount=1000, price=10, value=10000)
    obj, plan = make_order(engine, is_buy=False)
    engine._apply_virtual_order_fill(obj, plan, {"status": "filling", "filled": 300, "price": 10})
    assert sp.positions[obj.security].total_amount == 700
    assert sp.available_cash == 103000
    assert engine.get_execution_budget(1)["pending_sells"] == [obj.security]
    engine._apply_virtual_order_fill(obj, plan, {"status": "partly_canceled", "filled": 300, "price": 10})
    assert sp.available_cash == 103000
    assert not engine._execution.pending()


@pytest.mark.parametrize("position_amount", [0, 100])
def test_sell_position_mismatch_does_not_advance_fill_watermark(engine, position_amount):
    sp = engine._portfolio.subportfolios[1]
    security = "000001.XSHE"
    if position_amount:
        sp.positions[security] = Position(security=security, total_amount=position_amount,
                                          closeable_amount=position_amount, price=10)
    obj, plan = make_order(engine, is_buy=False)
    report = {"status": "filled", "filled": 1000, "price": 10}
    assert not engine._apply_virtual_order_fill(obj, plan, report)
    assert sp.available_cash == 100000
    assert engine._execution.orders[obj.order_id]["applied_amount"] == 0
    assert engine._execution.pending()
    assert engine.get_execution_budget(1)["blocked"]
    # Once ownership is corrected, replaying the same report applies it exactly once.
    sp.positions[security] = Position(security=security, total_amount=1000,
                                      closeable_amount=1000, price=10)
    assert engine._apply_virtual_order_fill(obj, plan, report)
    assert not engine._apply_virtual_order_fill(obj, plan, report)
    assert sp.available_cash == 110000
    assert security not in sp.positions
    assert not engine.get_execution_budget(1)["blocked"]


@pytest.mark.asyncio
@pytest.mark.parametrize("submit_seconds,fill_at,expected_filled", [(0, 12, True), (18, 25, False)])
async def test_configured_wait_budget_includes_submission_time(engine, monkeypatch, submit_seconds, fill_at, expected_filled):
    clock = [0.0]
    real_sleep = asyncio.sleep
    async def sleep(seconds):
        clock[0] += seconds
        await real_sleep(0)
    original_buy = engine.broker.buy
    async def buy(*args, **kwargs):
        clock[0] += submit_seconds
        return await original_buy(*args, **kwargs)
    async def status(key):
        if clock[0] >= fill_at:
            engine.broker.statuses[key].update(status="filled", filled=1000, price=10.0)
        return engine.broker.statuses[key]
    monkeypatch.setattr("bullet_trade.core.live_engine._monotonic", lambda: clock[0])
    monkeypatch.setattr("bullet_trade.core.live_engine.asyncio.sleep", sleep)
    monkeypatch.setattr(engine.broker, "buy", buy)
    monkeypatch.setattr(engine.broker, "get_order_status", status)
    obj = order("000001.XSHE", 1000, pindex=1, wait_timeout=20, style=LimitOrderStyle(10))
    await engine._process_orders(engine.context.current_dt)
    assert engine._execution.orders[obj.order_id]["terminal"] is expected_filled
    assert clock[0] == (12 if expected_filled else 20)


@pytest.mark.asyncio
@pytest.mark.parametrize("missing_ack", [False, True])
async def test_pending_reserves_cash_and_blocks_duplicate_security(engine, monkeypatch, missing_ack):
    original_buy = engine.broker.buy
    async def buy(*args, **kwargs):
        key = await original_buy(*args, **kwargs)
        engine.broker.statuses[key]["order_remark"] = kwargs["remark"]
        return None if missing_ack else key
    monkeypatch.setattr(engine.broker, "buy", buy)
    obj = order("000001.XSHE", 6000, pindex=1, wait_timeout=0, style=LimitOrderStyle(10))
    await engine._process_orders(engine.context.current_dt)
    state = engine.get_execution_budget(1)
    assert 39000 < state["available_cash"] < 40000
    assert state["pending_buys"] == ["000001.XSHE"]
    assert ("unknown:" + obj.order_id if missing_ack else "1") in engine._pending_virtual_orders
    order("000001.XSHE", 6000, pindex=1, wait_timeout=0, style=LimitOrderStyle(10))
    await engine._process_orders(engine.context.current_dt)
    assert len(engine.broker.submitted) == 1
    # Later terminal report is applied once by the background sync.
    engine._loop = asyncio.get_running_loop()
    engine.broker.statuses["1"].update(status="filled", filled=6000, price=10.0)
    await engine._order_sync_step()
    await engine._order_sync_step()
    assert engine._portfolio.subportfolios[1].positions["000001.XSHE"].total_amount == 6000
    assert engine._portfolio.subportfolios[1].available_cash == 40000


@pytest.mark.asyncio
async def test_rejection_stops_remaining_buy_batch(engine):
    engine.broker.reject = True
    for code in ("000001.XSHE", "000002.XSHE"):
        order(code, 1000, pindex=1, wait_timeout=0, style=LimitOrderStyle(10))
    await engine._process_orders(engine.context.current_dt)
    assert len(engine.broker.submitted) == 1
    assert engine.get_execution_budget(1)["blocked"]
    assert engine.get_execution_budget(1)["reserved_cash"] == 0


@pytest.mark.asyncio
async def test_cancel_acknowledgement_and_missing_order_do_not_release_reservation(engine):
    obj, plan = make_order(engine)
    pending = _PendingVirtualOrder(obj, plan, datetime.now() - timedelta(minutes=5))
    engine._pending_virtual_orders["missing"] = pending
    removed = await engine._expire_pending_virtual_order(
        "missing", pending, broker_visible=False, has_status_snapshot=False, status_text="unknown", elapsed_s=300)
    assert not removed
    assert "missing" in engine._pending_virtual_orders
    assert engine.get_execution_budget(1)["reserved_cash"] > 10000


@pytest.fixture
def overdue_order(engine):
    obj, plan = make_order(engine)
    created_at = datetime.now() - timedelta(minutes=5)
    engine._execution.orders[obj.order_id].update(broker_id="1631", created_at=created_at.isoformat())
    engine._pending_virtual_orders["1631"] = _PendingVirtualOrder(obj, plan, created_at)
    engine.broker.statuses["1631"] = {"security": obj.security, "status": "open", "filled": 0}
    return obj


@pytest.mark.asyncio
@pytest.mark.parametrize("lost_ack", [False, True], ids=["accepted", "lost_ack"])
async def test_timeout_cancel_waits_for_settlement_across_restart(engine, overdue_order, tmp_path, lost_ack):
    engine._loop = asyncio.get_running_loop()
    cancel = AsyncMock(return_value=True, side_effect=TimeoutError("no reply") if lost_ack else None)
    engine.broker.cancel_order = cancel
    if lost_ack:
        # An unavailable account snapshot also makes the usual autosave skip its refresh.
        register_portfolio_price_refresher(lambda force_log=False: "skip_save")
    await engine._order_sync_step()
    pending = engine._pending_virtual_orders["1631"]
    pending.last_cancel_at = datetime.now() - timedelta(minutes=1)
    await engine._order_sync_step()
    cancel.assert_awaited_once_with("1631")
    assert engine.get_execution_budget(1)["reserved_cash"] > 10000

    restored = LiveEngine(engine.strategy_path, live_config={"runtime_dir": str(tmp_path / "runtime")})
    restored.broker = engine.broker
    restored._loop = asyncio.get_running_loop()
    restored._restore_subportfolios()
    register_portfolio(restored._portfolio)
    register_execution_state(restored._execution.export, restored._execution_lock)
    report = restored.broker.statuses["1631"]
    for status in ("open", "canceling", "open"):
        report.update(status=status, filled=200, price=10)
        await restored._order_sync_step()
        assert restored.get_execution_budget(1)["pending_value"] == 8000
    report.update(status="partly_canceled")
    await restored._order_sync_step()
    await restored._order_sync_step()
    cancel.assert_awaited_once_with("1631")
    assert "1631" not in restored._pending_virtual_orders
    assert restored.get_execution_budget(1)["reserved_cash"] == 0
    assert restored._portfolio.subportfolios[1].positions[overdue_order.security].total_amount == 200


@pytest.mark.asyncio
@pytest.mark.parametrize("legacy_snapshot", [False, True], ids=["broker_canceling", "saved_canceling"])
async def test_canceling_order_survives_stale_open_report(engine, overdue_order, legacy_snapshot):
    engine._loop = asyncio.get_running_loop()
    cancel = AsyncMock(return_value=True)
    engine.broker.cancel_order = cancel
    if legacy_snapshot:
        state = engine._execution.export()
        state["orders"][overdue_order.order_id]["status"] = "canceling"
        engine._restore_execution_state(state)
    else:
        engine.broker.statuses["1631"]["status"] = "canceling"
        await engine._order_sync_step()
    engine.broker.statuses["1631"]["status"] = "open"
    await engine._order_sync_step()
    cancel.assert_not_awaited()
    assert "1631" in engine._pending_virtual_orders


@pytest.mark.asyncio
async def test_explicit_cancel_refusal_can_retry_after_cooldown(engine, overdue_order):
    engine._loop = asyncio.get_running_loop()
    cancel = AsyncMock(side_effect=[False, True])
    engine.broker.cancel_order = cancel
    await engine._order_sync_step()
    await engine._order_sync_step()
    cancel.assert_awaited_once_with("1631")
    pending = engine._pending_virtual_orders["1631"]
    pending.last_cancel_at = datetime.now() - timedelta(minutes=1)
    await engine._order_sync_step()
    assert cancel.await_count == 2
    pending.last_cancel_at = datetime.now() - timedelta(minutes=1)
    await engine._order_sync_step()
    assert cancel.await_count == 2


@pytest.mark.asyncio
async def test_broker_canceling_during_inflight_request_survives_late_refusal(engine, overdue_order):
    engine._loop = asyncio.get_running_loop()
    started, finish = asyncio.Event(), asyncio.Event()

    async def late_refusal(order_id):
        started.set()
        await finish.wait()
        return False

    cancel = AsyncMock(side_effect=late_refusal)
    engine.broker.cancel_order = cancel
    first_sync = asyncio.create_task(engine._order_sync_step())
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        engine.broker.statuses["1631"]["status"] = "canceling"
        await engine._order_sync_step()
        engine.broker.statuses["1631"]["status"] = "open"
    finally:
        finish.set()
        await first_sync
    engine._pending_virtual_orders["1631"].last_cancel_at = datetime.now() - timedelta(minutes=1)
    await engine._order_sync_step()
    cancel.assert_awaited_once_with("1631")


@pytest.mark.asyncio
async def test_single_account_timeout_cancel_tracks_order_until_terminal(engine, overdue_order):
    engine._loop = asyncio.get_running_loop()
    engine._portfolio.subportfolios.pop(0)
    engine._execution.orders.pop(overdue_order.order_id)
    cancel = AsyncMock(return_value=True)
    engine.broker.cancel_order = cancel
    await engine._order_sync_step()
    pending = engine._pending_virtual_orders["1631"]
    pending.last_cancel_at = datetime.now() - timedelta(minutes=1)
    await engine._order_sync_step()
    assert "1631" in engine._pending_virtual_orders
    engine.broker.statuses["1631"]["status"] = "held"
    await engine._order_sync_step()
    cancel.assert_awaited_once_with("1631")
    assert "1631" not in engine._pending_virtual_orders


def test_restart_keeps_fill_watermark_and_reservation_in_same_snapshot(engine, tmp_path):
    obj, plan = make_order(engine)
    engine._execution.orders[obj.order_id]["broker_id"] = "1"
    engine._apply_virtual_order_fill(obj, plan, {"status": "filling", "filled": 300, "price": 10})
    save_g()
    saved = json.loads((tmp_path / "runtime" / "subportfolios.json").read_text(encoding="utf-8"))
    assert saved["execution_state"]["orders"][obj.order_id]["applied_amount"] == 300
    restored = LiveEngine(engine.strategy_path, live_config={"runtime_dir": str(tmp_path / "runtime")})
    restored.broker = Broker()
    restored.broker.snapshot = snapshot(engine)
    restored._restore_subportfolios()
    assert restored.get_execution_budget(1)["reserved_cash"] > 7000
    pending = restored._pending_virtual_orders["1"]
    restored._apply_virtual_order_fill(pending.order, pending.plan, {"status": "filled", "filled": 1000, "price": 10})
    sp = restored._portfolio.subportfolios[1]
    assert sp.positions[obj.security].total_amount == 1000
    assert sp.available_cash == 90000


@pytest.fixture
def restored_sell(engine):
    security = "000988.XSHE"
    engine._portfolio.subportfolios[1].positions[security] = Position(
        security=security, total_amount=38100, closeable_amount=38100, price=57.52)
    obj, _ = make_order(engine, security=security, amount=38100, price=57.52, is_buy=False)
    row = engine._execution.orders[obj.order_id]
    row.update(broker_id="1631", status="canceling", remark="bt:strategy:original",
               created_at=(datetime.now() - timedelta(days=1)).isoformat())
    engine._restore_execution_state(engine._execution.export())
    engine.broker.snapshot = snapshot(engine)
    engine.broker.get_trades = lambda: []
    engine.broker.cancel_order = AsyncMock(side_effect=AssertionError("unexpected live cancellation"))
    return engine._execution.orders[obj.order_id]


@pytest.mark.asyncio
async def test_restart_archives_missing_sell_and_persists_cash_reconciliation(engine, restored_sell, tmp_path):
    engine._loop = asyncio.get_running_loop()
    engine.broker.get_order_status = AsyncMock(side_effect=RuntimeError("order not found: 1631"))
    await engine._order_sync_step()
    await engine._order_sync_step()
    assert not engine._pending_virtual_orders
    assert restored_sell["status"] == "reconciled" and restored_sell["terminal"]
    assert restored_sell["applied_amount"] == 0
    assert engine._portfolio.subportfolios[1].positions["000988.XSHE"].total_amount == 38100
    assert engine.get_execution_budget(1)["cash_ready"]
    engine.broker.get_order_status.assert_awaited_once_with("1631")
    engine.broker.cancel_order.assert_not_awaited()
    persisted = json.loads((tmp_path / "runtime" / "subportfolios.json").read_text(encoding="utf-8"))
    engine._restore_execution_state(persisted["execution_state"])
    assert not engine._pending_virtual_orders


@pytest.mark.asyncio
async def test_restart_prioritizes_broker_order_and_applies_partial_terminal_once(engine, restored_sell):
    engine._loop = asyncio.get_running_loop()
    engine.broker.statuses["1631"] = {
        "security": "000988.SZ", "order_remark": restored_sell["remark"],
        "status": "partly_canceled", "filled": 1000, "price": 60}
    engine.broker.get_order_status = AsyncMock(side_effect=RuntimeError("order not found: 1631"))
    await engine._order_sync_step()
    await engine._order_sync_step()
    assert restored_sell["terminal"] and restored_sell["applied_amount"] == 1000
    assert not engine._pending_virtual_orders
    engine.broker.cancel_order.assert_not_awaited()


@pytest.mark.asyncio
async def test_restart_recovers_missing_order_fills_by_trade_id(engine, restored_sell):
    engine._loop = asyncio.get_running_loop()
    engine.broker.get_order_status = AsyncMock(side_effect=RuntimeError("order not found: 1631"))
    trade = {"order_id": "1631", "trade_id": "deal1", "security": "000988.XSHE",
             "order_remark": restored_sell["remark"], "amount": 1000, "price": 60}
    engine.broker.get_trades = lambda: [trade, trade]
    engine.broker.snapshot["positions"][0].update(amount=37100, market_value=37100 * 57.52)
    engine.broker.snapshot["available_cash"] += 60000
    engine.broker.snapshot["total_value"] = 160000 + 37100 * 57.52
    await engine._order_sync_step()
    await engine._order_sync_step()
    assert restored_sell["terminal"] and restored_sell["applied_amount"] == 1000
    assert engine._portfolio.subportfolios[1].positions["000988.XSHE"].total_amount == 37100
    assert engine._portfolio.subportfolios[1].available_cash == pytest.approx(160000)


@pytest.mark.asyncio
async def test_restart_does_not_attach_a_reused_contract_number(engine, restored_sell):
    engine._loop = asyncio.get_running_loop()
    engine.broker.statuses["1631"] = {
        "security": "000988.XSHE", "raw": {"m_strInsertDate": datetime.now().strftime("%Y%m%d")},
        "order_remark": restored_sell["remark"], "status": "filled", "filled": 38100, "price": 60}
    await engine._order_sync_step()
    assert restored_sell["status"] == "reconciled" and restored_sell["applied_amount"] == 0
    assert engine._portfolio.subportfolios[1].positions["000988.XSHE"].total_amount == 38100
    engine.broker.cancel_order.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("problem", ["orders", "status", "trades", "positions", "quantity", "frozen"])
async def test_restart_keeps_order_when_evidence_is_incomplete(engine, restored_sell, problem):
    engine._loop = asyncio.get_running_loop()
    engine.broker.get_order_status = AsyncMock(side_effect=RuntimeError("order not found: 1631"))
    def unavailable(*args, **kwargs):
        raise TimeoutError("QMT unavailable")
    if problem == "orders":
        engine.broker.get_orders = unavailable
    elif problem == "status":
        engine.broker.get_order_status = AsyncMock(side_effect=TimeoutError("QMT unavailable"))
    elif problem == "trades":
        engine.broker.get_trades = unavailable
    elif problem == "positions":
        engine.broker.snapshot.pop("positions")
    elif problem == "frozen":
        engine.broker.snapshot["positions"][0]["closeable_amount"] = 0
    else:
        engine.broker.snapshot["positions"][0]["amount"] -= 100
    await engine._order_sync_step()
    assert not restored_sell["terminal"] and "1631" in engine._pending_virtual_orders
    assert engine.get_execution_budget(1)["pending_sells"] == ["000988.XSHE"]
    engine.broker.cancel_order.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("broker_visible", [True, False], ids=["keep_working", "clear_missing"])
async def test_bootstrap_reconciles_before_strategy_loop(engine, restored_sell, tmp_path, monkeypatch, broker_visible):
    save_g()
    broker = engine.broker
    if broker_visible:
        broker.statuses["1631"] = {"security": "000988.XSHE", "order_remark": restored_sell["remark"],
                                   "status": "canceling", "filled": 0}
    else:
        broker.get_order_status = AsyncMock(side_effect=RuntimeError("order not found: 1631"))
    restarted = LiveEngine(engine.strategy_path, broker_factory=lambda: broker, live_config={
        "runtime_dir": str(tmp_path / "runtime"), "order_sync_enabled": False, "g_autosave_enabled": False,
    })

    async def check_before_first_minute():
        assert ("1631" in restarted._pending_virtual_orders) == broker_visible
        saved = json.loads((tmp_path / "runtime" / "subportfolios.json").read_text(encoding="utf-8"))
        assert saved["execution_state"]["orders"][restored_sell["local_id"]]["terminal"] != broker_visible
        broker.cancel_order.assert_not_awaited()

    monkeypatch.setattr(restarted, "_start_background_jobs", lambda: None)
    monkeypatch.setattr(restarted, "_run_loop", check_before_first_minute)
    await restarted.start()


@pytest.mark.asyncio
async def test_restore_with_two_days_sharing_a_contract_keeps_both_orders(engine, restored_sell):
    engine._loop = asyncio.get_running_loop()
    state = engine._execution.export()
    new = dict(restored_sell, local_id="today", remark="bt:strategy:today",
               created_at=datetime.now().isoformat(), status="open", amount=1000)
    state["orders"]["today"] = new
    engine._pending_virtual_orders.clear()
    engine._restore_execution_state(state)
    today_report = {"security": "000988.XSHE", "order_remark": new["remark"], "status": "canceled",
                    "filled": 0, "raw": {"m_strInsertDate": datetime.now().strftime("%Y%m%d")}}
    engine.broker.statuses["1631"] = today_report
    await engine._order_sync_step(on_startup=True)
    assert not engine._execution.pending()
    assert engine._execution.orders["today"]["status"] == "canceled"
    assert engine._execution.orders[restored_sell["local_id"]]["status"] == "reconciled"


@pytest.mark.asyncio
async def test_restart_binds_an_unacknowledged_submission_by_client_remark(engine, restored_sell):
    engine._loop = asyncio.get_running_loop()
    state = engine._execution.export()
    state["orders"][restored_sell["local_id"]]["broker_id"] = None
    engine._pending_virtual_orders.clear()
    engine._restore_execution_state(state)
    engine.broker.statuses["new-id"] = {"security": "000988.XSHE", "status": "open",
                                        "order_remark": restored_sell["remark"], "filled": 0}
    await engine._order_sync_step(on_startup=True)
    assert set(engine._pending_virtual_orders) == {"new-id"}
    assert engine._execution.orders[restored_sell["local_id"]]["broker_id"] == "new-id"
    engine.broker.cancel_order.assert_not_awaited()


@pytest.mark.asyncio
async def test_canceling_order_re_cancels_after_sustained_open_reversion_and_caps_retries(engine, overdue_order, tmp_path):
    engine._loop = asyncio.get_running_loop()
    engine.config.cancel_revert_retry_seconds = 120
    engine.config.cancel_revert_max_retries = 2
    cancel = AsyncMock(return_value=True)
    engine.broker.cancel_order = cancel

    # Broker confirms canceling first.
    engine.broker.statuses["1631"]["status"] = "canceling"
    await engine._order_sync_step()
    cancel.assert_not_awaited()

    # Transient open report starts the observation clock without immediate cancel.
    engine.broker.statuses["1631"]["status"] = "open"
    await engine._order_sync_step()
    pending = engine._pending_virtual_orders["1631"]
    assert pending.reverted_open_since is not None
    cancel.assert_not_awaited()

    # Returning to canceling resets the observation timer.
    pending.reverted_open_since = datetime.now() - timedelta(seconds=100)
    engine.broker.statuses["1631"]["status"] = "canceling"
    await engine._order_sync_step()
    assert pending.reverted_open_since is None
    cancel.assert_not_awaited()

    # Sustained open reversion past 120s triggers retry #1.
    engine.broker.statuses["1631"]["status"] = "open"
    await engine._order_sync_step()
    pending.reverted_open_since = datetime.now() - timedelta(seconds=125)
    await engine._order_sync_step()
    assert cancel.await_count == 1
    assert engine._execution.orders[overdue_order.order_id]["cancel_revert_retry_count"] == 1

    # Staying open while cancel_request_state is "requested" does not spam cancel.
    pending.last_cancel_at = datetime.now() - timedelta(minutes=5)
    await engine._order_sync_step()
    assert cancel.await_count == 1

    # Broker confirms canceling again, then reverts to open past 120s -> retry #2 (hits cap).
    engine.broker.statuses["1631"]["status"] = "canceling"
    await engine._order_sync_step()
    engine.broker.statuses["1631"]["status"] = "open"
    await engine._order_sync_step()
    pending.last_cancel_at = datetime.now() - timedelta(minutes=5)
    pending.reverted_open_since = datetime.now() - timedelta(seconds=125)
    await engine._order_sync_step()
    assert cancel.await_count == 2
    assert engine._execution.orders[overdue_order.order_id]["cancel_revert_retry_count"] == 2

    # Even after another canceling -> open cycle and process restart, max_retries cap is preserved.
    engine.broker.statuses["1631"]["status"] = "canceling"
    await engine._order_sync_step()
    restored = LiveEngine(engine.strategy_path, live_config={
        "runtime_dir": str(tmp_path / "runtime"),
        "cancel_revert_retry_seconds": 120,
        "cancel_revert_max_retries": 2,
    })
    restored.broker = engine.broker
    restored._loop = asyncio.get_running_loop()
    restored._restore_subportfolios()
    register_portfolio(restored._portfolio)
    register_execution_state(restored._execution.export, restored._execution_lock)
    restored.broker.statuses["1631"]["status"] = "open"
    await restored._order_sync_step()
    restored._pending_virtual_orders["1631"].reverted_open_since = datetime.now() - timedelta(seconds=125)
    await restored._order_sync_step()
    assert cancel.await_count == 2


@pytest.mark.asyncio
async def test_canceling_revert_refusal_respects_retry_cap_and_cooldown(engine, overdue_order):
    engine._loop = asyncio.get_running_loop()
    engine.config.cancel_revert_retry_seconds = 120
    engine.config.cancel_revert_max_retries = 1
    cancel = AsyncMock(return_value=False)
    engine.broker.cancel_order = cancel

    engine.broker.statuses["1631"]["status"] = "canceling"
    await engine._order_sync_step()
    engine.broker.statuses["1631"]["status"] = "open"
    await engine._order_sync_step()
    pending = engine._pending_virtual_orders["1631"]
    pending.reverted_open_since = datetime.now() - timedelta(seconds=125)
    await engine._order_sync_step()
    assert cancel.await_count == 1
    assert engine._execution.orders[overdue_order.order_id]["cancel_request_state"] == "canceling"

    # Explicit refusal during reversion retry must not clear state to None and bypass max_retries.
    pending.last_cancel_at = datetime.now() - timedelta(minutes=5)
    await engine._order_sync_step()
    pending.reverted_open_since = datetime.now() - timedelta(seconds=125)
    await engine._order_sync_step()
    assert cancel.await_count == 1


@pytest.mark.asyncio
async def test_canceling_revert_never_recancels_previous_day_restored_order(engine, restored_sell):
    engine._loop = asyncio.get_running_loop()
    engine.config.cancel_revert_retry_seconds = 1
    engine.config.cancel_revert_max_retries = 3
    engine.broker.statuses["1631"] = {
        "security": "000988.XSHE",
        "order_remark": restored_sell["remark"],
        "status": "open",
        "filled": 0,
    }
    pending = engine._pending_virtual_orders["1631"]
    pending.reverted_open_since = datetime.now() - timedelta(minutes=10)
    await engine._order_sync_step()
    engine.broker.cancel_order.assert_not_awaited()


@pytest.mark.asyncio
async def test_fresh_missing_submission_is_not_released_at_restart(engine, restored_sell):
    engine._loop = asyncio.get_running_loop()
    engine._pending_virtual_orders["1631"].created_at = datetime.now()
    restored_sell["created_at"] = datetime.now().isoformat()
    engine.broker.get_order_status = AsyncMock(side_effect=RuntimeError("order not found: 1631"))
    await engine._order_sync_step(on_startup=True)
    assert not restored_sell["terminal"]
    assert "1631" in engine._pending_virtual_orders
