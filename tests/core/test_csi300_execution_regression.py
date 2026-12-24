"""Exercise actual strategy methods without importing its live data/alert setup."""
from __future__ import annotations

import ast
import json
import os
import pickle
import sys
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Optional
from unittest.mock import Mock

import pandas as pd
import pytest

from bullet_trade.core import scheduler, settings
from bullet_trade.core.models import Order, OrderStatus, Position, SubPortfolio


@pytest.fixture
def strategy(monkeypatch):
    source = Path(__file__).resolve().parents[4] / "joinquant_strategies/small_cap_enhanced_strategy/yanbin/combined_small_cap_csi300_strategy.py"
    if not source.exists():
        pytest.skip("Combined CSI300 strategy belongs to the parent application")
    tree = ast.parse(source.read_text(encoding="utf-8"))
    methods = {"_order_result", "_order_target_value", "_fill_shortfall", "phase_sell", "_init_positions",
               "_remaining_buy_budget_under_portion", "rebalance_existing_positions", "phase_buy",
               "_cash_capped_buy_target_value", "_select_buy_candidates", "_execution_wait_reason", "_today_sell_plan",
               "_portion_capped_buy_target_value", "_buy_delta_value", "_execution_budget",
               "_match_special_code", "_is_black_listed", "_is_white_listed",
               "_sync_snapshot_excluded_positions_option", "_active_positions",
               "_position_market_value", "_managed_portfolio_total_value", "_target_managed_portfolio_total_value",
               "_can_buy_one_lot"}
    functions = {"normalize_special_list_path", "load_special_lists_from_file",
                 "load_snapshot_excluded_positions", "csi300_phase_buy", "csi300_retry_phase_buy",
                 "_run_csi300_buy_attempt", "_csi300_quote_ready", "set_schedule", "csi300_daily_before_market",
                 "csi300_phase_sell", "csi300_rebalance_existing_positions", "combined_daily_after_market"}
    definitions = []
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id in {"CSI300_BUY_RETRY_INTERVAL", "CSI300_BUY_RETRY_COUNT"}
            for target in node.targets
        ):
            definitions.append(node)
        if isinstance(node, ast.FunctionDef) and node.name in functions:
            definitions.append(node)
        if isinstance(node, ast.ClassDef) and node.name in ("CSI300Strategy", "TradeModule"):
            selected = methods if node.name == "CSI300Strategy" else {"_is_order_fully_filled"}
            node.body = [m for m in node.body if isinstance(m, ast.FunctionDef) and m.name in selected]
            definitions.append(node)
    logs = []
    log = SimpleNamespace(**{level: lambda *args, **kwargs: logs.append(args)
                             for level in ("info", "warn", "warning", "error")})
    ns = {"Optional": Optional, "Order": Order, "OrderStatus": OrderStatus, "log": log,
          "LIVE_MODE": True, "ONLINE_ENV": False, "LIVE_DEBUG": False,
          "get_data_provider": lambda: SimpleNamespace(name="offline"),
          "LIVE_DEBUG_ACTUALLY_TRADE": False, "CSI300_BUY_CASH_BUFFER": .995,
          "g": SimpleNamespace(), "os": os, "json": json, "timedelta": timedelta,
          "SYNC_ORDER_WAIT_TIMEOUT": 20, "LOAD_SPECIAL_LIST_FROM_FILE": True,
          "TimeExpression": scheduler.TimeExpression, "get_market_periods": scheduler.get_market_periods,
          "get_time_aliases": scheduler.get_time_aliases, "save_g": lambda: None,
          "set_option": settings.set_option, "BLACKLIST_STOCKS": [], "WHITE_LIST_STOCKS": []}
    # Production imports through the parent repository; use the same settings in these tests.
    monkeypatch.setitem(sys.modules, "third_party.bullet_trade.bullet_trade.core.settings", settings)
    exec(compile(ast.Module(body=definitions, type_ignores=[]), str(source), "exec"), ns)
    instance = ns["CSI300Strategy"]()
    ns["g"].csi300_strategy = instance
    instance.pindex = 1
    instance.top_init = 7
    instance.pending_buy_codes = []
    instance.sell_success_count = 0
    state = {"available_cash": None, "pending_value": 0, "pending_buys": [],
             "pending_sells": [], "blocked": False, "cash_ready": True}
    instance._execution_budget = lambda context=None: state
    instance.black_list = []
    instance.white_list = []
    instance._is_kechuang = lambda stock: False
    instance._active_positions = lambda portfolio: portfolio.positions
    instance._active_positions_market_value = lambda portfolio, cd=None: sum(p.value for p in portfolio.positions.values())
    instance._csi300_total_value_portion = lambda: .9
    return instance, ns, state, logs


@pytest.mark.parametrize("status,filled,expected", [
    ("filling", 0, "pending"), ("open", 0, "pending"), ("unknown", 0, "pending"),
    ("filled", 100, "filled"), ("rejected", 0, "failed"),
    ("partly_canceled", 40, "partial"), ("canceled", 0, "failed"),
])
def test_submission_result_distinguishes_pending_and_completion(strategy, status, filled, expected):
    instance, ns, state, logs = strategy
    obj = Order("test", "002916.XSHE", 100, filled=filled, status=status)
    ns["order_target_value"] = lambda *args, **kwargs: obj
    result = instance._order_target_value(None, obj.security, 10000)
    assert result == expected
    if expected == "pending":
        assert not any("下单失败" in str(args) for args in logs)


def test_late_deep_south_fill_still_consumes_shortfall_budget(strategy):
    instance, ns, state, logs = strategy
    portfolio = SimpleNamespace(positions={c: SimpleNamespace(value=15) for c in ("old1", "old2", "old3")})
    context = SimpleNamespace(subportfolios={1: portfolio})
    targets = ["688082.XSHG", "002916.XSHE", "688521.XSHG", "300394.XSHE"]
    instance._target_managed_portfolio_total_value = lambda *args, **kwargs: (90, 100, .9)
    instance._select_buy_candidates = lambda *args, **kwargs: targets
    instance._can_buy_one_lot = lambda *args, **kwargs: True
    instance._portion_capped_buy_target_value = lambda context, code, target, budget, **kwargs: min(target, budget)
    instance._cash_capped_buy_target_value = lambda context, code, target, **kwargs: target
    instance._buy_delta_value = lambda context, code, target, **kwargs: target
    submitted = []
    def submit(context, code, value):
        submitted.append((code, value))
        if code == "002916.XSHE":
            state["pending_buys"].append(code)
            state["pending_value"] += value
            return "pending"
        portfolio.positions[code] = SimpleNamespace(value=value)
        return "filled"
    instance._order_target_value = submit
    instance._fill_shortfall(context, [], set(portfolio.positions), {})
    assert len(submitted) == 4
    assert sum(value for _, value in submitted) == pytest.approx(45)
    assert submitted[-1][1] == pytest.approx(45 - 3 * (90 / 7))
    assert 45 + sum(value for _, value in submitted) <= 90.000001


def test_pending_exposure_counts_towards_portion_limit(strategy):
    instance, ns, state, logs = strategy
    state["pending_value"] = 2000
    portfolio = SimpleNamespace(positions={"one": SimpleNamespace(value=8000)})
    budget, _ = instance._remaining_buy_budget_under_portion(portfolio, 9000)
    assert budget == 0


def test_candidates_exclude_pending_buys_and_sells(strategy):
    instance, ns, state, logs = strategy
    state["pending_buys"] = ["buying"]
    state["pending_sells"] = ["selling"]
    for method in ("_is_black_listed", "_is_paused", "_is_limit_up"):
        setattr(instance, method, lambda *args: False)
    instance._can_buy_one_lot = lambda *args, **kwargs: True
    ranking = [(code, 1) for code in ("held", "buying", "selling", "new")]
    assert instance._select_buy_candidates(None, ranking, 4, 10000, held_codes={"held"}) == ["new"]


def test_buy_phase_counts_pending_names_towards_seven_slots(strategy):
    instance, ns, state, logs = strategy
    state["pending_buys"] = ["new1", "new2", "new3", "new4"]
    context = SimpleNamespace(subportfolios={1: SimpleNamespace(positions={c: object() for c in ("a", "b", "c")})})
    # Returning before ranking lookup proves that pending slots prevent new buys.
    instance.phase_buy(context)
    assert any("跳过买入" in str(args) for args in logs)


def test_topup_waits_for_previous_cash_settlement(strategy):
    instance, ns, state, logs = strategy
    state["cash_ready"] = False
    context = SimpleNamespace(subportfolios={1: SimpleNamespace(positions={"a": object()})})
    instance.rebalance_existing_positions(context)
    assert any("前阶段订单/资金尚未核对完成" in str(args) for args in logs)


def test_each_order_rechecks_portion_and_physical_cash(strategy):
    instance, ns, state, logs = strategy
    portfolio = SimpleNamespace(available_cash=20000, positions={"old": SimpleNamespace(value=8000)})
    context = SimpleNamespace(subportfolios={1: portfolio})
    state["available_cash"] = 5000
    state["pending_value"] = 500
    instance._target_managed_portfolio_total_value = lambda *args, **kwargs: (10000, 11111, .9)
    instance._get_buy_check_price = lambda *args: 10
    instance._get_buy_cash_lock_price = lambda *args, **kwargs: 10
    instance._min_buy_amount = lambda code: 100
    target = instance._cash_capped_buy_target_value(context, "new", 10000)
    assert target == 1500  # 10000 - 8000 actual - 500 pending
    state["pending_value"] = 2000
    assert instance._cash_capped_buy_target_value(context, "new", 10000) is None


@pytest.mark.parametrize("registration", ["initialize", "refresh"])
@pytest.mark.parametrize("legacy_snapshot", [False, True])
def test_blacklisted_holdings_survive_save_restore_and_broker_sync(
    strategy, tmp_path, monkeypatch, registration, legacy_snapshot
):
    from bullet_trade.core import live_runtime
    from bullet_trade.core.live_engine import LiveEngine

    instance, ns, _, _ = strategy
    black_codes = {"002938.XSHE", "002916.XSHE"}
    other_codes = {"300394.XSHE", "600183.XSHG", "688072.XSHG", "688082.XSHG", "688521.XSHG"}
    held_codes = black_codes | other_codes
    white_code = "920180.XBSE"
    special_path = tmp_path / "special_list.json"
    special_path.write_text(json.dumps({"black_list": sorted(black_codes), "white_list": [white_code]}))
    ns["SPECIAL_LIST_PATH"] = str(special_path)
    ns["BLACKLIST_STOCKS"] = ["002916"]  # Prefix entries also must not remove real holdings.
    if registration == "initialize":
        settings.set_option("subportfolio_snapshot_excluded_positions", {
            0: ns["load_snapshot_excluded_positions"](),
            1: ns["load_snapshot_excluded_positions"](),
        })
    else:
        settings.set_option("subportfolio_snapshot_excluded_positions", {1: sorted(black_codes)})
        instance.black_list = sorted(black_codes) + ns["BLACKLIST_STOCKS"]
        instance.white_list = [white_code]
        instance._sync_snapshot_excluded_positions_option()
    settings.set_option("subportfolio_external_cash_sync_ratios", {0: 0.0, 1: 1.0})

    for name in ("_runtime_dir", "_portfolio_ref", "_portfolio_price_refresher",
                 "_execution_state_exporter", "_execution_state_lock"):
        monkeypatch.setattr(live_runtime, name, None)
    live_runtime.init_live_runtime(str(tmp_path))
    engine = LiveEngine(strategy_file=tmp_path / "unused_strategy.py", live_config={
        "runtime_dir": str(tmp_path), "g_autosave_enabled": False,
        "account_sync_enabled": False, "order_sync_enabled": False,
        "tick_sync_enabled": False, "risk_check_enabled": False, "broker_heartbeat_interval": 0,
    })
    positions = {code: Position(security=code, total_amount=100, closeable_amount=100,
                               avg_cost=9, price=10, value=1000)
                 for code in held_codes | {white_code}}
    engine._portfolio.subportfolios = {
        0: SubPortfolio(type="stock", available_cash=0, total_value=0),
        1: SubPortfolio(type="stock", available_cash=100, transferable_cash=100,
                        total_value=8100, positions=positions),
    }
    live_runtime.register_portfolio(engine._portfolio)
    live_runtime.save_subportfolios()
    snapshot_path = tmp_path / "subportfolios.json"
    saved = json.loads(snapshot_path.read_text(encoding="utf-8"))
    assert set(saved["subportfolios"]["1"]["positions"]) == held_codes
    assert saved["subportfolios"]["1"]["total_value"] == pytest.approx(7100)

    if legacy_snapshot:
        sub = saved["subportfolios"]["1"]
        for code in black_codes:
            sub["positions"].pop(code)
        sub["total_value"] = 5100
        snapshot_path.write_text(json.dumps(saved), encoding="utf-8")

    broker_snapshot = {"available_cash": 100, "total_value": 8100, "positions": [
        {"security": code, "amount": 100, "closeable_amount": 100,
         "avg_cost": 9, "current_price": 10, "market_value": 1000}
        for code in held_codes | {white_code}
    ]}
    engine.broker = SimpleNamespace(supports_account_sync=lambda: True,
                                   sync_account=lambda: broker_snapshot, is_connected=lambda: True)
    engine._restore_subportfolios()
    live_runtime.register_portfolio_price_refresher(
        lambda force_log=False: engine._refresh_subportfolio_snapshot_for_save(force_log=force_log)
    )
    live_runtime.save_subportfolios()
    restored = engine._portfolio.subportfolios[1]
    assert set(restored.positions) == held_codes
    assert restored.total_value == pytest.approx(7100)
    saved = json.loads(snapshot_path.read_text(encoding="utf-8"))
    assert set(saved["subportfolios"]["1"]["positions"]) == held_codes
    assert saved["subportfolios"]["1"]["total_value"] == pytest.approx(7100)
    for code in black_codes:
        assert saved["subportfolios"]["1"]["positions"][code]["total_amount"] == 100


def test_blacklist_counts_holdings_and_value_but_blocks_new_buys(strategy, monkeypatch):
    instance, _, _, _ = strategy
    instance.black_list = ["002916"]
    monkeypatch.delattr(instance, "_active_positions")
    portfolio = SubPortfolio(type="stock", available_cash=500, total_value=1500, positions={
        "002916.XSHE": Position(security="002916.XSHE", total_amount=100, price=10, value=1000),
    })
    assert set(instance._active_positions(portfolio)) == {"002916.XSHE"}
    assert instance._managed_portfolio_total_value(portfolio) == 1500
    instance._is_paused = instance._is_limit_up = lambda *args: False
    instance._can_buy_one_lot = lambda *args, **kwargs: True
    assert instance._select_buy_candidates(
        None, [("002916.XSHE", 1), ("300394.XSHE", .5)], 2, 10000
    ) == ["300394.XSHE"]
    assert instance._cash_capped_buy_target_value(None, "002916.XSHE", 10000) is None


@pytest.mark.parametrize("target_value", [0, 500])
def test_blacklist_allows_existing_position_sale(strategy, target_value):
    instance, ns, _, _ = strategy
    instance.black_list = ["002916.XSHE"]
    submitted = []
    def submit(stock, value, **kwargs):
        submitted.append((stock, value))
        return Order("sell", stock, -100, filled=100, status="filled")
    ns["order_target_value"] = submit
    assert instance._order_target_value(None, "002916.XSHE", target_value) == "filled"
    assert submitted == [("002916.XSHE", target_value)]


def test_topup_skips_blacklisted_holding_without_dropping_it(strategy):
    instance, ns, _, _ = strategy
    black_code, normal_code = "002916.XSHE", "300394.XSHE"
    instance.black_list = [black_code]
    instance.top_init = 2
    portfolio = SubPortfolio(type="stock", available_cash=8000, total_value=10000, positions={
        code: Position(security=code, total_amount=100, price=10, value=1000)
        for code in (black_code, normal_code)
    })
    context = SimpleNamespace(subportfolios={1: portfolio})
    ns["get_current_data"] = lambda: {}
    instance._target_managed_portfolio_total_value = lambda *args, **kwargs: (9000, 10000, .9)
    instance._is_paused = instance._is_limit_up = lambda *args: False
    instance._get_buy_check_price = lambda *args: 10
    instance._get_buy_cash_lock_price = lambda *args, **kwargs: 10
    instance._min_buy_amount = lambda code: 100
    instance._format_code_list = lambda codes: str(codes)
    instance._base_alert_lines = lambda context: []
    instance._send_feishu_alert = lambda *args, **kwargs: None
    submitted = []
    def submit(context, stock, value):
        submitted.append((stock, value))
        return "filled"
    instance._order_target_value = submit
    instance.rebalance_existing_positions(context)
    assert submitted == [(normal_code, 4500)]
    assert portfolio.positions[black_code].total_amount == 100
    assert len(portfolio.positions) == 2


@pytest.fixture
def rotation(strategy):
    instance, ns, _, _ = strategy
    held = ["000657.XSHE", "000988.XSHE", "002916.XSHE", "002938.XSHE", "603986.XSHG", "688521.XSHG"]
    positions = {code: Position(security=code, total_amount=100, value=2_000_000) for code in held}
    positions[held[-1]].value = 3_900_544.92
    portfolio = SubPortfolio(available_cash=4_129_797.47, positions=positions)
    portfolio.update_value()
    context = SimpleNamespace(current_dt=datetime(2026, 11, 18, 9, 36), subportfolios={0: SubPortfolio(), 1: portfolio})
    ns["get_current_data"] = lambda: {}
    instance._get_today_ranking = lambda ctx: [("601111.XSHG", 1), ("300394.XSHE", .9)]
    instance._is_paused = instance._is_limit_up = instance._is_limit_down = lambda *args: False
    instance._get_buy_check_price = lambda *args: 100
    instance._get_buy_cash_lock_price = lambda *args, **kwargs: 110
    instance._min_buy_amount = lambda code: 100
    instance._base_alert_lines = lambda ctx: []
    instance._format_code_list = str
    instance._send_feishu_alert = lambda *args, **kwargs: None
    orders = []

    def fill(ctx, code, target):
        orders.append((code, target))
        amount = int(target / 10_000) * 100
        portfolio.positions[code] = Position(security=code, total_amount=amount, price=100, value=amount * 100)
        portfolio.available_cash -= amount * 100
        portfolio.update_value()
        return "filled"

    instance._order_target_value = fill
    return context, portfolio, orders


@pytest.mark.parametrize("milliseconds", [False, True])
def test_delayed_qmt_quotes_block_orders_until_fresh_buy_retry(strategy, rotation, milliseconds):
    instance, ns, _, _ = strategy
    context, _, orders = rotation
    context.current_dt = datetime(2026, 12, 24, 9, 34)
    clock = Mock(wraps=datetime)
    clock.now.side_effect = lambda: context.current_dt
    fresh = datetime(2026, 12, 24, 9, 37, 57)
    tick = Mock(side_effect=[
        {"dt": "20261223 15:00:00", "last_price": 4000},
        RuntimeError("offline"),
        {"dt": "20261224 09:33:00", "last_price": 4000},
        {"dt": int(fresh.timestamp() * 1000) if milliseconds else "20261224 09:37:57", "last_price": 4000},
    ])
    ns.update(dt=SimpleNamespace(datetime=clock), pd=pd, CSI300_MA_INDEX="000300.XSHG",
              get_data_provider=lambda: SimpleNamespace(name="qmt-remote", get_current_tick=tick),
              on_live_warning=Mock())
    instance.phase_sell = Mock()
    instance.rebalance_existing_positions = Mock()
    ns["csi300_phase_sell"](context)
    context.current_dt += timedelta(minutes=1)
    ns["csi300_rebalance_existing_positions"](context)
    context.current_dt += timedelta(minutes=1)
    ns["csi300_phase_buy"](context)
    instance.phase_sell.assert_not_called()
    instance.rebalance_existing_positions.assert_not_called()
    assert not orders
    context.current_dt += timedelta(minutes=2)
    ns["csi300_retry_phase_buy"](context)
    assert len(orders) == 1
    assert ns["g"].csi300_buy_retry is None


def test_nov18_reconciliation_releases_exactly_one_replacement_buy(strategy, rotation, tmp_path):
    from bullet_trade.core.live_engine import LiveEngine

    instance, ns, _, logs = strategy
    context, portfolio, orders = rotation
    engine = LiveEngine(strategy_file=tmp_path / "unused.py", live_config={"runtime_dir": str(tmp_path)})
    engine._portfolio.subportfolios = context.subportfolios
    context.portfolio = SimpleNamespace(_engine=engine)
    del instance._execution_budget  # Exercise the production read-only strategy/engine interface.
    cash = 4_127_655.70
    snapshot = {"available_cash": cash, "total_value": 18_055_485.38, "positions": [
        {"security": s, "amount": p.total_amount, "market_value": p.value} for s, p in portfolio.positions.items()
    ]}
    ns["g"].csi300_sell_plan = {"date": context.current_dt.date(), "pairs": {"688082.XSHG": "300394.XSHE"}}
    assert not engine._reconcile_subportfolio_cash(engine._portfolio, cash, snapshot)
    assert engine.get_execution_budget(1)["block_reason"] == "cash_nav_mismatch"
    ns["csi300_phase_buy"](context)
    ns["csi300_retry_phase_buy"](context)  # Same minute as the original daily task.
    assert not orders
    messages = [args[0] % args[1:] for args in logs]
    assert any("cash_nav_mismatch" in m and "2326763.23" in m for m in messages)
    assert not any("持仓已达到" in m for m in messages)

    snapshot["total_value"] = cash + portfolio.positions_value
    engine.broker = SimpleNamespace(
        supports_account_sync=lambda: True, is_connected=True, sync_account=lambda: snapshot,
    )
    engine.refresh_account_snapshot(force=True, reconcile_cash=False)
    assert engine.get_execution_budget(1)["block_reason"] == "cash_nav_mismatch"
    assert engine.context.portfolio.available_cash == pytest.approx(cash)
    assert engine.get_execution_budget(1)["cash_ready"]
    assert portfolio.available_cash == pytest.approx(cash)
    context.current_dt += timedelta(minutes=1)
    ns["csi300_retry_phase_buy"](context)
    assert not orders
    context.current_dt += timedelta(minutes=1)
    ns["csi300_retry_phase_buy"](context)
    ns["csi300_retry_phase_buy"](context)
    context.current_dt += timedelta(minutes=2)
    ns["csi300_retry_phase_buy"](context)
    assert orders == [("300394.XSHE", pytest.approx(snapshot["total_value"] * .9 / 7))]
    assert len(portfolio.positions) == 7
    assert portfolio.positions_value <= portfolio.total_value * .9
    assert ns["g"].csi300_buy_retry is None


@pytest.mark.parametrize("legacy_restart", [False, True], ids=["live", "v1-checkpoint"])
def test_nov30_late_cash_debit_reconciles_and_releases_both_buys(strategy, rotation, tmp_path, legacy_restart):
    from bullet_trade.core.live_engine import LiveEngine, _ResolvedOrder

    instance, ns, _, _ = strategy
    context, portfolio, buys = rotation
    context.current_dt = datetime(2026, 11, 30, 9, 34)
    portfolio.available_cash = 1_806_075.43
    opening = {"002938.XSHE": 75800, "600362.XSHG": 73700, "600183.XSHG": 34900,
               "688521.XSHG": 24388, "000977.XSHE": 54000, "002837.XSHE": 70000, "000988.XSHE": 38100}
    portfolio.positions.clear()
    for code, qty in opening.items():
        portfolio.positions[code] = Position(security=code, total_amount=qty, closeable_amount=qty)
    portfolio.update_value()
    engine = LiveEngine(tmp_path / "offline.py", now_provider=lambda: context.current_dt,
                        live_config={"runtime_dir": str(tmp_path)})
    engine._portfolio.subportfolios = context.subportfolios
    context.portfolio = engine.portfolio_proxy
    del instance._execution_budget
    targets = ["300408.XSHE", "301308.XSHE"]
    ns["g"].csi300_sell_plan = {"date": context.current_dt.date(),
                                "pairs": dict(zip(["002938.XSHE", "600362.XSHG"], targets))}
    instance._get_today_ranking = lambda ctx: [(targets[0], 1), (targets[1], .9)]

    def report(code, qty, amount, buy):
        price = amount / qty
        order = Order(order_id=code, security=code, amount=qty, is_buy=buy, pindex=1)
        plan = _ResolvedOrder(code, qty, buy, price, price, 1, 0, False)
        engine._apply_virtual_order_fill(order, plan, {"status": "filled", "filled": qty, "price": price})

    def position_rows():
        return [{"security": code, "amount": pos.total_amount, "market_value": pos.value}
                for code, pos in portfolio.positions.items()]

    report("002938.XSHE", 75800, 3_841_798.00, False)
    report("600362.XSHG", 73700, 2_180_781.00, False)
    assert portfolio.available_cash == pytest.approx(7_828_654.43)
    engine._apply_account_snapshot({"available_cash": portfolio.available_cash, "positions": position_rows()})
    assert engine.get_execution_budget(1)["cash_ready"]

    context.current_dt = context.current_dt.replace(minute=35)
    report("600183.XSHG", 2200, 156_618.00, True)
    report("688521.XSHG", 2988, 285_503.40, True)
    report("000977.XSHE", 900, 43_362.00, True)
    report("002837.XSHE", 1700, 61_965.00, True)
    assert portfolio.available_cash == pytest.approx(7_281_206.03)
    cash = 7_276_618.90
    rows = position_rows()
    # Only the aggregate intraday valuation is evidenced in the incident log.
    for row in rows:
        row["market_value"] = 13_095_078.88 / len(rows)
    current = {"available_cash": cash, "total_value": 19_941_837.42, "positions": rows}
    if legacy_restart:
        state = engine._execution.export()
        state.pop("fee_day")
        state.pop("fee_positions")
        state.update(block_reason="cash_nav_mismatch", fee_allowance=1662.3452, observed_broker_cash=cash)
        engine._restore_execution_state(state)

    engine._apply_account_snapshot(current)
    assert portfolio.available_cash == pytest.approx(cash)
    assert engine.get_execution_budget(1)["available_cash"] == pytest.approx(cash)
    assert engine.get_execution_budget(1)["cash_ready"]
    engine._apply_account_snapshot(current)
    assert portfolio.available_cash == pytest.approx(cash)
    context.current_dt = context.current_dt.replace(minute=36)
    ns["csi300_phase_buy"](context)
    for _ in range(5):
        context.current_dt += timedelta(minutes=2)
        ns["csi300_retry_phase_buy"](context)
    assert [code for code, _ in buys] == targets
    assert len(portfolio.positions) == 7


@pytest.mark.parametrize("elapsed", [timedelta(minutes=10), timedelta(days=1)])
def test_persistent_block_expires_without_extending_window(strategy, rotation, elapsed):
    _, ns, state, _ = strategy
    context, _, orders = rotation
    state.update(blocked=True, cash_ready=False, block_reason="positions_before_fill")
    ns["csi300_phase_buy"](context)
    initial = context.current_dt
    context.current_dt += timedelta(minutes=2)
    ns["csi300_phase_buy"](context)  # A repeated primary callback cannot extend the deadline.
    ns["csi300_retry_phase_buy"](context)
    context.current_dt = initial + elapsed
    ns["csi300_retry_phase_buy"](context)
    assert ns["g"].csi300_buy_retry is None
    state.update(blocked=False, cash_ready=True, block_reason="")
    context.current_dt += timedelta(minutes=1)
    ns["csi300_retry_phase_buy"](context)
    assert not orders


def test_fifth_retry_can_buy_after_four_blocked_retries(strategy, rotation):
    instance, ns, state, _ = strategy
    context, _, orders = rotation
    start = context.current_dt
    attempts = []
    phase_buy = instance.phase_buy

    def record_attempt(ctx):
        attempts.append(ctx.current_dt)
        return phase_buy(ctx)

    instance.phase_buy = record_attempt
    state.update(blocked=True, cash_ready=False, block_reason="cash_nav_mismatch")
    ns["csi300_phase_buy"](context)
    for minutes in range(1, 13):
        context.current_dt = start + timedelta(minutes=minutes)
        if minutes == 10:
            assert not orders
            state.update(blocked=False, cash_ready=True, block_reason="")
        ns["csi300_retry_phase_buy"](context)

    assert attempts == [start + timedelta(minutes=m) for m in (0, 2, 4, 6, 8, 10)]
    assert len(orders) == 1
    assert ns["g"].csi300_buy_retry is None


def test_retry_slots_during_market_break_expire_without_submitting(strategy, rotation):
    _, ns, state, _ = strategy
    context, _, orders = rotation
    start = context.current_dt.replace(hour=11, minute=28)
    context.current_dt = start
    state.update(blocked=True, cash_ready=False, block_reason="cash_nav_mismatch")
    ns["csi300_phase_buy"](context)
    state.update(blocked=False, cash_ready=True, block_reason="")
    for minutes in (2, 4, 6, 8, 10):
        context.current_dt = start + timedelta(minutes=minutes)
        ns["csi300_retry_phase_buy"](context)
    assert not orders
    assert ns["g"].csi300_buy_retry is None


def test_true_portion_limit_and_pending_exposure_have_distinct_outcomes(strategy, rotation):
    _, ns, state, logs = strategy
    context, portfolio, orders = rotation
    state.update(pending_buys=["000657.XSHE"], pending_value=2_400_000, cash_ready=False)
    ns["csi300_phase_buy"](context)
    assert ns["g"].csi300_buy_retry and not orders
    assert any("在途买单已占用" in (args[0] % args[1:]) for args in logs)
    # By the next poll the actual holdings alone have reached the cap.
    state.update(pending_buys=[], pending_value=0, cash_ready=True)
    portfolio.available_cash = 0
    portfolio.update_value()
    context.current_dt += timedelta(minutes=2)
    ns["csi300_retry_phase_buy"](context)
    assert not orders
    assert ns["g"].csi300_buy_retry is None
    assert any("持仓已达到资金比例目标" in (args[0] % args[1:]) for args in logs)


@pytest.mark.parametrize("late_sale_completes", [True, False])
def test_only_fully_exited_sales_release_their_paired_buy(strategy, rotation, late_sale_completes):
    instance, ns, state, _ = strategy
    context, portfolio, buys = rotation
    instance.initialized = True
    instance.portfolio_value_open_date = context.current_dt.date()
    instance.K, instance.top_init, instance.exit_threshold = 2, 6, 6
    instance.use_replace_score_edge = False
    first_buy, second_buy = "601111.XSHG", "300394.XSHE"
    ranking = [first_buy, second_buy, *portfolio.positions]
    first_sell, second_sell = ranking[-1], ranking[-2]
    instance._get_today_ranking = lambda ctx: [(s, 1.0) for s in ranking]
    fill_buy = instance._order_target_value
    sells = []

    def sell_or_buy(ctx, code, target):
        if target:
            return fill_buy(ctx, code, target)
        sells.append(code)
        if code == first_sell:
            state.update(pending_sells=[code], cash_ready=False)
            return "pending"
        portfolio.available_cash += portfolio.positions.pop(code).value
        portfolio.update_value()
        return "filled"

    instance._order_target_value = sell_or_buy
    context.current_dt -= timedelta(minutes=2)
    instance.phase_sell(context)
    instance.phase_sell(context)
    assert sells == [first_sell, second_sell]
    assert instance.pending_buy_codes == [second_buy]
    context.current_dt += timedelta(minutes=2)
    ns["csi300_phase_buy"](context)
    assert [code for code, _ in buys] == [second_buy]
    assert ns["g"].csi300_buy_retry
    state.update(pending_sells=[], cash_ready=True)
    if late_sale_completes:
        portfolio.available_cash += portfolio.positions.pop(first_sell).value
        portfolio.update_value()
    context.current_dt += timedelta(minutes=2)
    ns["csi300_retry_phase_buy"](context)
    assert [code for code, _ in buys] == ([second_buy, first_buy] if late_sale_completes else [second_buy])
    assert len(portfolio.positions) == instance.top_init
    assert ns["g"].csi300_buy_retry is None


@pytest.mark.parametrize("order_fills", [True, False])
def test_retry_waits_for_buy_terminal_status_before_replacing_unfilled_order(strategy, rotation, order_fills):
    instance, ns, state, _ = strategy
    context, portfolio, fills = rotation
    fill = instance._order_target_value
    submissions = []

    def submit(ctx, code, target):
        submissions.append((code, target))
        if len(submissions) == 1:
            state.update(pending_buys=[code], pending_value=target, cash_ready=False)
            return "pending"
        return fill(ctx, code, target)

    instance._order_target_value = submit
    ns["csi300_phase_buy"](context)
    context.current_dt += timedelta(minutes=2)
    ns["csi300_retry_phase_buy"](context)
    assert len(submissions) == 1 and not fills
    state.update(pending_buys=[], pending_value=0, cash_ready=True)
    if order_fills:
        fill(context, *submissions[0])
    context.current_dt += timedelta(minutes=2)
    ns["csi300_retry_phase_buy"](context)
    assert len(submissions) == (1 if order_fills else 2)
    assert len(fills) == 1 and len(portfolio.positions) == 7
    assert ns["g"].csi300_buy_retry is None


def test_guard_mid_batch_resumes_only_unfilled_slot(strategy, rotation):
    instance, ns, state, _ = strategy
    context, portfolio, orders = rotation
    portfolio.available_cash += portfolio.positions.pop("603986.XSHG").value
    portfolio.update_value()
    fill = instance._order_target_value

    def fill_then_block(ctx, code, target):
        result = fill(ctx, code, target)
        if len(orders) == 1:
            state.update(blocked=True, cash_ready=False, block_reason="cash_nav_mismatch")
        return result

    instance._order_target_value = fill_then_block
    ns["csi300_phase_buy"](context)
    assert [s for s, _ in orders] == ["601111.XSHG"]
    context.current_dt += timedelta(minutes=2)
    state.update(blocked=False, cash_ready=True, block_reason="")
    ns["csi300_retry_phase_buy"](context)
    assert [s for s, _ in orders] == ["601111.XSHG", "300394.XSHE"]
    assert ns["g"].csi300_buy_retry is None


def test_restart_after_submission_uses_original_window_and_pending_order(strategy, rotation):
    instance, ns, state, _ = strategy
    context, _, fills = rotation
    plan = {"date": context.current_dt.date(), "pairs": {"688082.XSHG": "300394.XSHE"}}
    ns["g"].csi300_sell_plan = plan
    checkpoint = []
    fill = instance._order_target_value

    def interrupt_after_submit(ctx, code, target):
        # The live engine checkpoints g alongside its order reservation before broker I/O.
        checkpoint.append(pickle.dumps((ns["g"].csi300_buy_retry, ns["g"].csi300_sell_plan)))
        state.update(pending_buys=[code], pending_value=target, cash_ready=False)
        raise RuntimeError("interrupted")

    instance._order_target_value = interrupt_after_submit
    with pytest.raises(RuntimeError, match="interrupted"):
        ns["csi300_phase_buy"](context)
    retry, plan = pickle.loads(checkpoint[0])
    ns["g"] = SimpleNamespace(csi300_strategy=instance, csi300_buy_retry=retry, csi300_sell_plan=plan)
    instance.pending_buy_codes = []
    instance._order_target_value = fill
    context.current_dt += timedelta(minutes=2)
    ns["csi300_retry_phase_buy"](context)
    assert not fills
    assert ns["g"].csi300_buy_retry["deadline"] == datetime(2026, 11, 18, 9, 46)
    state.update(pending_buys=[], pending_value=0, cash_ready=True)  # Broker confirms cancellation without a fill.
    context.current_dt += timedelta(minutes=2)
    ns["csi300_retry_phase_buy"](context)
    assert [code for code, _ in fills] == ["300394.XSHE"]


@pytest.mark.parametrize(("minutes_after_buy", "expected_orders"), [(2, 1), (6, 0)])
def test_restored_five_minute_window_keeps_its_saved_deadline(strategy, rotation, minutes_after_buy, expected_orders):
    _, ns, _, _ = strategy
    context, _, orders = rotation
    start = context.current_dt
    ns["g"].csi300_buy_retry = {
        "last_attempt": start, "deadline": start + timedelta(minutes=5), "reason": "cash_nav_mismatch",
    }
    context.current_dt = start + timedelta(minutes=minutes_after_buy)
    ns["csi300_retry_phase_buy"](context)
    assert len(orders) == expected_orders
    assert ns["g"].csi300_buy_retry is None


def test_initial_allocation_reserves_slot_and_weight_for_pending_buy(strategy, rotation):
    instance, _, state, _ = strategy
    context, portfolio, orders = rotation
    instance.top_init = 2
    portfolio.positions.clear()
    portfolio.available_cash = 1_000_000
    portfolio.update_value()
    state.update(pending_buys=["601111.XSHG"], pending_value=200_000, cash_ready=False)
    assert instance._init_positions(context)
    assert orders == [("300394.XSHE", pytest.approx(450_000))]


@pytest.mark.parametrize(("live", "debug", "buy_time", "expected_buy_time"), [
    (True, False, "09:36", "09:36"),
    (True, False, "14:22", "14:22"),
    (True, False, "14:22:30", "14:22:30"),
    (True, False, "open+6m", "09:36"),
    (True, True, "14:22", "09:56"),
    (False, False, "14:22", "14:22"),
])
def test_retry_schedule_follows_the_primary_buy(strategy, monkeypatch, live, debug, buy_time, expected_buy_time):
    _, ns, _, _ = strategy
    monkeypatch.setattr(scheduler, "_tasks", [])
    ns.update(
        LIVE_MODE=live, LIVE_DEBUG=debug, times=["09:54", "09:55", "09:56", "09:57"],
        CSI300_SELL_TIME="09:34", CSI300_EXISTING_REBALANCE_TIME="09:35",
        CSI300_BUY_TIME=buy_time, run_daily=scheduler.run_daily,
    )
    day = datetime(2026, 11, 18)
    ns["set_schedule"](SimpleNamespace(current_dt=day))
    schedule = scheduler.generate_daily_schedule(day)

    def trigger_times(callback):
        return [when for when, tasks in schedule.items() for task in tasks if task.func is callback]

    buy_at = datetime.fromisoformat(f"{day.date()}T{expected_buy_time}")
    assert trigger_times(ns["csi300_phase_buy"]) == [buy_at]
    expected = [buy_at + timedelta(minutes=m) for m in (2, 4, 6, 8, 10)] if live else []
    assert trigger_times(ns["csi300_retry_phase_buy"]) == expected
