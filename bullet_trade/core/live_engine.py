"""
LiveEngine

异步实盘引擎：
- 结合 AsyncScheduler + EventBus 驱动策略 run_daily/handle_data 钩子
- 感知交易时段并记录延迟，自动跳过午休和收盘后
- 统一券商生命周期、后台任务、tick 订阅和运行态持久化
"""

from __future__ import annotations

import asyncio
import os
import re
import sys
import time
import threading
from dataclasses import asdict, dataclass
from functools import wraps
from itertools import count
from datetime import datetime, timedelta, time as Time, date
import importlib
import hashlib
import inspect
import unicodedata
from pathlib import Path
from time import monotonic as _monotonic
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Set, Tuple
import pandas as pd

from .async_scheduler import AsyncScheduler, OverlapStrategy
from .event_bus import EventBus
from .events import (
    AfterTradingEndEvent,
    BeforeTradingStartEvent,
    EveryMinuteEvent,
    MarketCloseEvent,
    MarketOpenEvent,
    SystemStartEvent,
    SystemStopEvent,
    TradingDayEndEvent,
    TradingDayStartEvent,
)
from .globals import g, log
from .models import (
    Context, Portfolio, Position, Order, Trade, OrderStyle, OrderStatus, SecurityPositionMap, security_code_aliases,
)
from .live_execution import ExecutionLedger, TERMINAL, frozen_cash_amount, number
from .live_order_recovery import (
    broker_id, cumulative_trade_fill, has_unresolved_freeze, matching_records, position_totals,
)
from .runtime import set_current_engine
from .scheduler import (
    get_market_periods,
    parse_market_periods_string,
    get_tasks,
    get_trade_calendar,
    run_daily,
    run_weekly,
    run_monthly,
    set_trade_calendar,
    unschedule_all,
)
from . import scheduler as sync_scheduler
from .settings import (
    get_settings,
    set_option,
    reset_settings,
    set_benchmark,
    set_order_cost,
    set_slippage,
    OrderCost,
    FixedSlippage,
    PriceRelatedSlippage,
    StepRelatedSlippage,
)
from ..data.api import get_current_data, set_current_context, get_security_info, get_data_provider
from ..utils.env_loader import (
    get_broker_config,
    get_live_trade_config,
    parse_bool,
)
from ..broker import BrokerBase, QmtBroker, RemoteQmtBroker
from ..broker.simulator import SimulatorBroker
from .live_runtime import (
    init_live_runtime,
    start_g_autosave,
    close_live_runtime,
    save_g,
    save_subportfolios,
    register_portfolio,
    register_portfolio_price_refresher,
    register_execution_state,
    load_subportfolios,
    load_scheduler_cursor,
    persist_scheduler_cursor,
    load_subscription_state,
    persist_subscription_state,
    runtime_restored,
    load_strategy_metadata,
    persist_strategy_metadata,
)
from .orders import get_order_queue, clear_order_queue, MarketOrderStyle, LimitOrderStyle
from .live_lock import (
    ManagedLiveLock,
    build_lock_metadata,
    get_live_lock_dir,
)
from .risk_control import get_global_risk_controller
from .engine import PRE_MARKET_OFFSET, BacktestEngine
from . import pricing

POST_MARKET_OFFSET = timedelta(minutes=31)
_MINUTE_WAIT_LOG_INTERVAL_SECONDS = 60 * 60


@dataclass
class LiveConfig:
    order_max_volume: int
    trade_max_wait_time: int
    event_time_out: int
    strategy_name: Optional[str]
    scheduler_market_periods: Optional[str]
    account_sync_interval: int
    account_sync_enabled: bool
    order_sync_interval: int
    order_sync_enabled: bool
    g_autosave_interval: int
    g_autosave_enabled: bool
    tick_subscription_limit: int
    tick_sync_interval: int
    tick_sync_enabled: bool
    risk_check_interval: int
    risk_check_enabled: bool
    broker_heartbeat_interval: int
    runtime_dir: str
    buy_price_percent: float
    sell_price_percent: float
    calendar_skip_weekend: bool = True
    calendar_retry_minutes: int = 1
    portfolio_refresh_throttle_ms: int = 200
    pending_order_timeout: int = 60
    cancel_revert_retry_seconds: int = 120
    cancel_revert_max_retries: int = 3

    @classmethod
    def load(cls, overrides: Optional[Dict[str, Any]] = None) -> "LiveConfig":
        raw = get_live_trade_config()
        if overrides:
            raw.update(overrides)
        trade_max_wait_time = int(raw.get('trade_max_wait_time', 16))
        default_pending_order_timeout = max(60, trade_max_wait_time * 3)
        return cls(
            order_max_volume=int(raw.get('order_max_volume', 1_000_000)),
            trade_max_wait_time=trade_max_wait_time,
            event_time_out=int(raw.get('event_time_out', 60)),
            strategy_name=raw.get('strategy_name'),
            scheduler_market_periods=raw.get('scheduler_market_periods'),
            account_sync_interval=int(raw.get('account_sync_interval', 60)),
            account_sync_enabled=parse_bool(raw.get('account_sync_enabled'), default=True),
            order_sync_interval=int(raw.get('order_sync_interval', 10)),
            order_sync_enabled=parse_bool(raw.get('order_sync_enabled'), default=True),
            g_autosave_interval=int(raw.get('g_autosave_interval', 60)),
            g_autosave_enabled=parse_bool(raw.get('g_autosave_enabled'), default=True),
            tick_subscription_limit=int(raw.get('tick_subscription_limit', 100)),
            tick_sync_interval=int(raw.get('tick_sync_interval', 2)),
            tick_sync_enabled=parse_bool(raw.get('tick_sync_enabled'), default=True),
            risk_check_interval=int(raw.get('risk_check_interval', 300)),
            risk_check_enabled=parse_bool(raw.get('risk_check_enabled'), default=False),
            broker_heartbeat_interval=int(raw.get('broker_heartbeat_interval', 30)),
            runtime_dir=str(raw.get('runtime_dir', './runtime')),
            buy_price_percent=float(raw.get('market_buy_price_percent', 0.015)),
            sell_price_percent=float(raw.get('market_sell_price_percent', -0.015)),
            calendar_skip_weekend=parse_bool(raw.get('calendar_skip_weekend'), default=True),
            calendar_retry_minutes=int(raw.get('calendar_retry_minutes', 1)),
            portfolio_refresh_throttle_ms=int(raw.get('portfolio_refresh_throttle_ms', 200)),
            pending_order_timeout=int(
                raw.get(
                    'pending_order_timeout',
                    raw.get('pending_order_open_timeout', default_pending_order_timeout),
                )
            ),
            cancel_revert_retry_seconds=int(raw.get('cancel_revert_retry_seconds', 120)),
            cancel_revert_max_retries=int(raw.get('cancel_revert_max_retries', 3)),
        )


@dataclass
class _ResolvedOrder:
    security: str
    amount: int
    is_buy: bool
    price: Optional[float]
    last_price: float
    pindex: int
    wait_timeout: Optional[float]
    is_market: bool


@dataclass
class _PendingVirtualOrder:
    order: Order
    plan: _ResolvedOrder
    created_at: datetime
    last_status: str = ""
    last_status_at: Optional[datetime] = None
    last_seen_in_broker_orders: Optional[datetime] = None
    last_open_log_at: Optional[datetime] = None
    last_cancel_at: Optional[datetime] = None
    restored: bool = False
    reverted_open_since: Optional[datetime] = None
    cancel_revert_exhausted_logged: bool = False


def _execution_locked(method):
    """Serialize portfolio mutations with snapshot serialization and fill application."""
    @wraps(method)
    def locked(self, *args, **kwargs):
        with self._execution_lock:
            return method(self, *args, **kwargs)
    return locked


class LiveEngine:
    """
    实盘事件引擎。

    - run(): 同步入口，封装 asyncio 事件循环
    - start(): 异步入口，便于测试
    """

    is_live: bool = True

    def __init__(
        self,
        strategy_file: Path | str,
        *,
        broker_name: Optional[str] = None,
        live_config: Optional[Dict[str, Any]] = None,
        broker_factory: Optional[Callable[[], BrokerBase]] = None,
        now_provider: Optional[Callable[[], datetime]] = None,
        sleep_provider: Optional[Callable[[float], Awaitable[None]]] = None,
    ):
        self.strategy_path = Path(strategy_file).resolve()
        self.broker_name = broker_name
        self.config = LiveConfig.load(live_config)
        self._broker_factory = broker_factory
        self._now = now_provider or datetime.now
        self._sleep = sleep_provider

        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._stop_event: Optional[asyncio.Event] = None
        self._background_tasks: List[asyncio.Task] = []

        self.event_bus: Optional[EventBus] = None
        self.async_scheduler: Optional[AsyncScheduler] = None
        self.broker: Optional[BrokerBase] = None

        self._portfolio = Portfolio()
        self.portfolio_proxy = LivePortfolioProxy(self, self._portfolio)
        self.context = Context(portfolio=self.portfolio_proxy, current_dt=self._now())

        self._strategy_loader: Optional[BacktestEngine] = None
        self.initialize_func: Optional[Callable] = None
        self.before_trading_start_func: Optional[Callable] = None
        self.handle_data_func: Optional[Callable] = None
        self.after_trading_end_func: Optional[Callable] = None
        self.process_initialize_func: Optional[Callable] = None
        self.after_code_changed_func: Optional[Callable] = None
        self.handle_tick_func: Optional[Callable] = None

        self._current_day: Optional[date] = None
        self._previous_trade_day: Optional[date] = None
        self._market_periods: List[Tuple[Time, Time]] = []
        self._open_dt: Optional[datetime] = None
        self._close_dt: Optional[datetime] = None
        self._pre_open_dt: Optional[datetime] = None
        self._post_close_dt: Optional[datetime] = None
        self._markers_fired: Set[str] = set()
        self._last_schedule_dt: Optional[datetime] = None
        self._last_minute_wait_log_at: Optional[float] = None
        self._trade_calendar: Dict[date, Dict[str, Any]] = {}
        self._strategy_start_date: Optional[date] = None

        self._tick_symbols: Set[str] = set()
        self._tick_markets: Set[str] = set()
        self._latest_ticks: Dict[str, Dict[str, Any]] = {}
        self._security_name_cache: Dict[str, str] = {}

        self._risk = get_global_risk_controller() if self.config.risk_check_enabled else None
        self._order_lock: Optional[asyncio.Lock] = None
        self._broker_reconnect_lock: Optional[asyncio.Lock] = None
        self._last_broker_reconnect_at: Optional[datetime] = None
        self._last_account_refresh: Optional[datetime] = None
        self._account_query_ids = count(1)
        self._last_applied_account_query = 0
        self._orders: Dict[str, Order] = {}
        self._trades: Dict[str, Trade] = {}
        self._broker_order_index: Dict[str, str] = {}
        self._order_snapshot_debug_signatures: Dict[str, Tuple[Any, ...]] = {}
        self._calendar_guard = TradingCalendarGuard(self.config)
        self._initial_nav_synced: bool = False
        self._provider_tick_callback_bound: bool = False
        self._tick_subscription_updated: bool = False
        self._runtime_lock: Optional[ManagedLiveLock] = None
        self._instance_lock: Optional[ManagedLiveLock] = None
        self._subportfolios_restored: bool = False
        self._runtime_initialized: bool = False
        self._initializing: bool = False
        self._shutdown_started: bool = False
        self._pending_virtual_orders: Dict[str, _PendingVirtualOrder] = {}
        self._active_order_submissions: int = 0
        self._suppress_position_sync_until: Optional[datetime] = None
        self._execution = ExecutionLedger()
        self._execution_lock = threading.RLock()
        self._last_cash_guard_log = None
        self._buy_blocked_at: Optional[datetime] = None

    @staticmethod
    def _amount_from_value(value: float, price: float) -> int:
        """把市值按价格换算为股数，并修正浮点数贴近整数时的截断误差。

        Args:
            value: 需要换算的市值，非正数按 0 股处理。
            price: 换算价格，非正数按 0 股处理。

        Returns:
            int: 不超过目标市值的股数；若浮点计算结果极接近整数，则返回该整数。
        """

        if value <= 0 or price <= 0:
            return 0
        raw_amount = float(value) / float(price)
        nearest_amount = round(raw_amount)
        tolerance = max(1e-9, abs(raw_amount) * 1e-12)
        if abs(raw_amount - nearest_amount) <= tolerance:
            return int(nearest_amount)
        return int(raw_amount)

    # ------------------------------------------------------------------
    # 公共入口
    # ------------------------------------------------------------------

    def run(self) -> int:
        """
        启动 LiveEngine（同步封装）。
        """
        if not self.strategy_path.exists():
            print(f"✗ 策略文件不存在: {self.strategy_path}")
            return 1

        try:
            asyncio.run(self.start())
            return 0
        except KeyboardInterrupt:
            log.info("⚠️  用户终止实盘运行")
            return 0
        except Exception as exc:
            log.error(f"实盘引擎异常退出: {exc}", exc_info=True)
            return 2

    async def start(self) -> None:
        """
        异步入口，便于测试复用。
        """
        self._loop = asyncio.get_running_loop()
        self._stop_event = asyncio.Event()
        self._order_lock = asyncio.Lock()
        self._broker_reconnect_lock = asyncio.Lock()
        self.event_bus = EventBus(self._loop)
        self.async_scheduler = AsyncScheduler()

        bootstrapped = False
        try:
            await self._bootstrap()
            bootstrapped = True
            await self.event_bus.emit(SystemStartEvent())
            await self._run_loop()
        finally:
            try:
                if bootstrapped:
                    await self.event_bus.emit(SystemStopEvent())
            finally:
                await self._shutdown()

    # ------------------------------------------------------------------
    # 初始化 & 清理
    # ------------------------------------------------------------------

    async def _bootstrap(self) -> None:
        log.info("🧠 初始化 Live 引擎")
        self._initializing = True
        self._shutdown_started = False
        self._subportfolios_restored = False
        if not self.strategy_path.exists():
            raise FileNotFoundError(f"策略文件不存在: {self.strategy_path}")

        self._strategy_loader = BacktestEngine(strategy_file=str(self.strategy_path))
        self._strategy_loader.load_strategy()
        self.initialize_func = self._strategy_loader.initialize_func
        self.handle_data_func = self._strategy_loader.handle_data_func
        self.before_trading_start_func = self._strategy_loader.before_trading_start_func
        self.after_trading_end_func = self._strategy_loader.after_trading_end_func
        module = sys.modules.get("strategy")
        self._calendar_guard.on_warning = getattr(module, "on_live_warning", None)
        if module:
            self.handle_tick_func = getattr(module, 'handle_tick', None)
            if self.process_initialize_func is None:
                self.process_initialize_func = getattr(module, 'process_initialize', None)
            self.after_code_changed_func = getattr(module, 'after_code_changed', None)
        else:
            self.handle_tick_func = None
            self.after_code_changed_func = None

        self._ensure_broker_created()
        self._acquire_live_locks()

        init_live_runtime(self.config.runtime_dir)
        self._runtime_initialized = True
        g.live_trade = True

        reset_settings()
        set_current_engine(self)
        set_current_context(self.context)
        self.context.run_params['run_type'] = 'LIVE'
        self.context.run_params['is_live'] = True

        current_hash = self._compute_strategy_hash()
        restored_runtime = runtime_restored()
        metadata = load_strategy_metadata()
        metadata_applied = False
        if restored_runtime and metadata:
            metadata_applied = self._restore_strategy_metadata(metadata)
            if not metadata_applied:
                log.warning("检测到历史 g 状态但缺少策略元数据，将重新执行 initialize()")

        log.debug(
            "LiveEngine restore status: restored_runtime=%s, metadata_applied=%s",
            restored_runtime,
            metadata_applied,
        )

        # 策略初始化读取 starting_cash 时，必须已取得券商真实资产。
        # 子账户恢复完成前，portfolio 的属性读取只使用这一份初始快照。
        self._init_broker()

        if not restored_runtime or not metadata_applied:
            await self._call_hook(self.initialize_func)

        self._apply_market_period_override()

        hash_changed = bool(metadata) and metadata.get('strategy_hash') and metadata.get('strategy_hash') != current_hash
        if metadata:
            log.debug(
                "LiveEngine: metadata_hash=%s, current_hash=%s, restored=%s",
                metadata.get('strategy_hash'),
                current_hash,
                hash_changed,
            )
        if hash_changed and self.after_code_changed_func:
            await self._call_hook(self.after_code_changed_func)  # NOTE

        await self._call_hook(self.process_initialize_func)

        # 必须在 process_initialize 之后恢复子账户状态，因为
        # process_initialize → initialize() → set_subportfolios 会重建子账户结构。
        # 恢复逻辑：优先从 JSON 快照精确还原，回退按比例分配券商真实资金。
        self._restore_subportfolios()
        register_portfolio(self._portfolio)
        register_execution_state(self._execution.export, self._execution_lock)
        register_portfolio_price_refresher(
            lambda force_log=False: self._refresh_subportfolio_snapshot_for_save(force_log=force_log)
        )
        if self._pending_virtual_orders:
            await self._order_sync_step(on_startup=True)
        self._dedupe_scheduler_tasks()

        # 若策略已通过 run_daily/run_weekly 注册了相同函数，则避免 LiveEngine 再直接调用，防止重复触发
        try:
            tasks = get_tasks()
            if self.before_trading_start_func and any(t.func is self.before_trading_start_func for t in tasks):
                log.debug("LiveEngine: before_market_open 已通过调度注册，跳过直接调用钩子")
                self.before_trading_start_func = None
            if self.handle_data_func and any(t.func is self.handle_data_func for t in tasks):
                log.debug("LiveEngine: market_open/handle_data 已通过调度注册，跳过直接调用钩子")
                self.handle_data_func = None
        except Exception as exc:
            log.warning(f"LiveEngine 调度重复检查失败: {exc}")

        self._migrate_scheduler_tasks()
        self._snapshot_strategy_metadata(current_hash)

        symbols, markets = load_subscription_state()
        self._tick_symbols = set(symbols)
        self._tick_markets = set(markets)
        should_sync_initial = (
            not self._tick_subscription_updated and (self._tick_symbols or self._tick_markets)
        )
        if should_sync_initial:
            self._sync_provider_subscription(initial=True)

        self._last_schedule_dt = load_scheduler_cursor()
        if self._last_schedule_dt:
            current_minute = self._now().replace(second=0, microsecond=0)
            if self._last_schedule_dt > current_minute:
                log.warning(
                    "检测到历史调度游标晚于当前系统时间，已忽略此前的游标值。"
                )
                self._last_schedule_dt = None

        try:
            save_g()
        except Exception as exc:
            log.debug(f"子账户恢复完成后保存运行态失败: {exc}")
        self._initializing = False
        self.portfolio_proxy._last_refresh = datetime.min
        if self.config.g_autosave_enabled:
            start_g_autosave(self.config.g_autosave_interval)
        self._start_background_jobs()

    async def _shutdown(self) -> None:
        if self._shutdown_started:
            return
        self._shutdown_started = True
        log.info("🛑 正在关闭 Live 引擎")
        if self._stop_event:
            self._stop_event.set()
        try:
            for task in self._background_tasks:
                task.cancel()
            for task in self._background_tasks:
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                except Exception as exc:
                    log.warning(f"后台任务退出异常: {exc}")
            self._background_tasks = []

            if self._runtime_initialized:
                # 停止自动保存、完成最后一次同步保存，再断开 broker、释放锁。
                # 初始化失败时不把尚未恢复完成的状态覆盖到上次运行快照。
                close_live_runtime(save=not self._initializing)
        finally:
            self._runtime_initialized = False
            try:
                if self.broker:
                    self.broker.cleanup()
            except Exception as exc:
                log.warning(f"券商清理失败: {exc}")
            finally:
                self._release_live_locks()

    # ------------------------------------------------------------------
    # 主循环
    # ------------------------------------------------------------------

    async def _run_loop(self) -> None:
        assert self._loop is not None
        while not self._stop_event.is_set():
            now = self._now()
            if not await self._calendar_guard.ensure_trade_day(now):
                await self._sleep_until_calendar_retry(now)
                continue
            await self._ensure_trading_day(now)
            await self._handle_minute_tick(now)
            await self._sleep_until_next_minute(now)

    async def _sleep_until_calendar_retry(self, now: datetime) -> None:
        delay = self._calendar_guard.seconds_until_next_check(now)
        sleeper = self._sleep or asyncio.sleep
        try:
            await sleeper(delay)
        except asyncio.CancelledError:
            raise

    async def _sleep_until_next_minute(self, now: datetime) -> None:
        target = (now + timedelta(minutes=1)).replace(second=0, microsecond=0)
        delay = max(0.0, (target - self._now()).total_seconds())
        sleeper = self._sleep or asyncio.sleep
        try:
            await sleeper(delay)
        except asyncio.CancelledError:
            raise

    async def _ensure_trading_day(self, now: datetime) -> None:
        current_date = now.date()
        if self._current_day == current_date:
            return

        self._previous_trade_day = self._current_day
        self._current_day = current_date
        self._markers_fired.clear()

        self._market_periods = get_market_periods()
        if not self._market_periods:
            raise RuntimeError("未配置交易时段，无法运行实盘")
        if self.async_scheduler:
            self.async_scheduler.set_market_periods_resolver(lambda _ref=None: self._market_periods)
        if self._strategy_start_date is None:
            close_time = self._market_periods[-1][1]
            if now.time() > close_time:
                try:
                    provider = get_data_provider("jqdata")
                    trade_days = provider.get_trade_days(start_date=current_date, count=2)
                    trade_dates = [pd.to_datetime(d).date() for d in trade_days]
                    future_dates = [day for day in trade_dates if day > current_date]
                    self._strategy_start_date = future_dates[0] if future_dates else current_date
                    log.info(f"📅 收盘后启动，start_date 设为下一个交易日 {self._strategy_start_date}")
                except Exception as exc:
                    log.error(f"📅 收盘后启动，start_date 设为下一个交易日失败: {exc}")
                    self._strategy_start_date = current_date
            else:
                self._strategy_start_date = current_date
            self._persist_strategy_start_date()
            log.info(f"📅 策略开始交易日设为 {self._strategy_start_date}")

        calendar_dates: List[date] = []
        try:
            provider = get_data_provider("jqdata")
            calendar_days = provider.get_trade_days(end_date=current_date + timedelta(days=1), count=180)
            calendar_days = calendar_days if len(calendar_days) > 0 else []
            calendar_dates = [pd.to_datetime(d).date() for d in calendar_days]
            if len(calendar_dates) > 0:
                set_trade_calendar(calendar_dates, self._strategy_start_date)
                self._trade_calendar = get_trade_calendar()
                if self.async_scheduler:
                    self.async_scheduler.set_trade_calendar(self._trade_calendar)
        except Exception as exc:
            log.error(f"刷新交易日序号日历失败: {exc}")

        open_dt = datetime.combine(current_date, self._market_periods[0][0])
        close_dt = datetime.combine(current_date, self._market_periods[-1][1])
        self._open_dt = open_dt
        self._close_dt = close_dt
        self._pre_open_dt = open_dt - PRE_MARKET_OFFSET
        self._post_close_dt = close_dt + POST_MARKET_OFFSET
        previous_trade_day = self._previous_trade_day
        if calendar_dates:
            candidates = [day for day in calendar_dates if day < current_date]
            if candidates:
                previous_trade_day = candidates[-1]
        if previous_trade_day is None:
            previous_trade_day = current_date - timedelta(days=1)
        self.context.previous_date = previous_trade_day
        log.info(f"📅 设置前一个交易日为 {self.context.previous_date}")

        await self.event_bus.emit(TradingDayStartEvent(date=current_date))
        log.info(f"📅 新交易日：{current_date}")

        if self._last_schedule_dt and self._last_schedule_dt.date() != current_date:
            self._last_schedule_dt = None

    async def _handle_minute_tick(self, wall_clock: datetime) -> None:
        current_minute = wall_clock.replace(second=0, microsecond=0)
        if self._last_schedule_dt and self._last_schedule_dt > current_minute:
            log.warning(
                "检测到历史调度游标超前当前时间，将重置为当前分钟之前。"
            )
            self._last_schedule_dt = current_minute - timedelta(minutes=1)
        scheduled = current_minute
        if self._last_schedule_dt and scheduled <= self._last_schedule_dt:
            scheduled = self._last_schedule_dt + timedelta(minutes=1)
        if scheduled > current_minute:
            now = _monotonic()
            last_log_at = self._last_minute_wait_log_at
            if (
                last_log_at is None
                or now - last_log_at >= _MINUTE_WAIT_LOG_INTERVAL_SECONDS
            ):
                self._last_minute_wait_log_at = now
                log.debug(
                    "LiveEngine: 已执行至 %s，等待下一触发分钟 %s",
                    self._last_schedule_dt,
                    scheduled,
                )
            return

        delay = (wall_clock - scheduled).total_seconds()
        timeout = max(0, self.config.event_time_out)

        self.context.previous_dt = self.context.current_dt
        self.context.current_dt = scheduled
        log.set_strategy_time(scheduled)

        if delay > timeout:
            log.warning(
                f"⏱️ 事件超时丢弃: scheduled={scheduled}, delay={delay:.1f}s (> {timeout}s)"
            )
            self._last_schedule_dt = scheduled
            persist_scheduler_cursor(scheduled)
            return

        try:
            if self.async_scheduler:
                await self.async_scheduler.trigger(
                    scheduled,
                    self.context,
                    is_bar=self._is_bar_time(scheduled),
                )
        except Exception as exc:
            log.error(f"异步调度执行失败: {exc}", exc_info=True)

        await self._maybe_emit_market_events(scheduled)
        await self._maybe_handle_data(scheduled)
        await self._process_orders(scheduled)

        self._last_schedule_dt = scheduled
        persist_scheduler_cursor(scheduled)

    def _is_bar_time(self, dt: datetime) -> bool:
        """
        `every_bar` 语义：交易时段内的每一个分钟 bar。
        这里直接复用 `_is_trading_minute`，避免只在开盘分钟触发。
        """
        return self._is_trading_minute(dt)

    def _is_trading_minute(self, dt: datetime) -> bool:
        if dt.second != 0:
            return False
        current = dt.time()
        for start, end in self._market_periods:
            if start <= current < end:
                return True
        return False

    async def _maybe_emit_market_events(self, dt: datetime) -> None:
        assert self.event_bus is not None
        if self._pre_open_dt and 'pre_open' not in self._markers_fired and dt >= self._pre_open_dt:
            self._markers_fired.add('pre_open')
            await self.event_bus.emit(BeforeTradingStartEvent(date=dt.date()))
            await self._call_hook(self.before_trading_start_func)
            if not self._open_dt or dt < self._open_dt:
                await self._call_broker_lifecycle_hook("before_open")
            else:
                log.info("跳过 broker.before_open：当前时间已过开盘时间 %s", self._open_dt.strftime("%H:%M:%S"))

        if self._open_dt and 'open' not in self._markers_fired and dt >= self._open_dt:
            self._markers_fired.add('open')
            await self.event_bus.emit(MarketOpenEvent(time=dt.strftime("%H:%M:%S")))

        if self._is_trading_minute(dt):
            await self.event_bus.emit(EveryMinuteEvent(time=dt.strftime("%H:%M:%S")))

        if self._close_dt and 'close' not in self._markers_fired and dt >= self._close_dt:
            self._markers_fired.add('close')
            await self.event_bus.emit(MarketCloseEvent(time=dt.strftime("%H:%M:%S")))
            await self._call_hook(self.after_trading_end_func)
            await self.event_bus.emit(AfterTradingEndEvent(date=dt.date()))
            await self.event_bus.emit(TradingDayEndEvent(
                date=dt.date(),
                portfolio_value=self.context.portfolio.total_value,
            ))

        if self._post_close_dt and 'post_close' not in self._markers_fired and dt >= self._post_close_dt:
            self._markers_fired.add('post_close')
            await self._call_broker_lifecycle_hook("after_close")

    async def _maybe_handle_data(self, dt: datetime) -> None:
        if not self.handle_data_func:
            return
        if not self._is_trading_minute(dt):
            return
        try:
            data = get_current_data()
        except Exception as exc:
            log.warning(f"获取当前数据失败: {exc}")
            data = None
        await self._call_hook(self.handle_data_func, data)

    # ------------------------------------------------------------------
    # 订单处理
    # ------------------------------------------------------------------

    async def _process_orders(self, current_dt: datetime) -> None:
        lock = self._order_lock or asyncio.Lock()
        if self._order_lock is None:
            self._order_lock = lock
        async with lock:
            orders = list(get_order_queue())
            if not orders:
                return
            # 先清空已取出的队列，避免后续处理时误清除新加入的订单
            clear_order_queue()
            if not self.broker:
                log.error("暂无券商实例，无法执行订单")
                return
            try:
                current_data = get_current_data()
            except Exception as exc:
                log.warning(f"获取 current_data 失败，订单无法执行: {exc}")
                return
            open_position_symbols = self._get_open_position_symbols()
            pending_new_positions: Set[str] = set()
            submitted_buys: Dict[str, Dict[str, Any]] = {}
            broker_positions_for_order_sync = await self._load_broker_positions_for_order_sync(orders)
            subportfolio_dirty = False
            for order in orders:
                self._register_order(order)
                if any(r["security"] == order.security and r["pindex"] == self._get_order_pindex(order)
                       for r in self._execution.pending()):
                    order.status = OrderStatus.canceled
                    order.extra["error"] = "已有待确认委托，跳过重复下单"
                    log.warning("%s", order.extra["error"] + ": " + order.security)
                    continue
                if broker_positions_for_order_sync is not None:
                    subportfolio_dirty = (
                        self._sync_order_position_from_broker(order, broker_positions_for_order_sync)
                        or subportfolio_dirty
                    )
                plan = self._build_order_plan(order, current_data)
                if not plan:
                    try:
                        order.status = OrderStatus.canceled
                    except Exception:
                        pass
                    continue
                order_submission_active = False
                try:
                    price_basis = plan.price if plan.price and plan.price > 0 else plan.last_price
                    order_value = float(plan.amount * max(price_basis, 0.0))
                    if order_value <= 0:
                        log.warning(f"订单 {plan.security} 价值异常，忽略执行")
                        try:
                            order.status = OrderStatus.rejected
                        except Exception:
                            pass
                        continue
                    action = 'buy' if plan.is_buy else 'sell'
                    risk = self._risk
                    if risk:
                        positions_count = len(open_position_symbols | pending_new_positions)
                        total_value = float(getattr(self.context.portfolio, "total_value", 0.0) or 0.0)
                        try:
                            risk.check_order(
                                order_value=order_value,
                                current_positions_count=positions_count,
                                security=plan.security,
                                total_value=total_value,
                                action=action,
                            )
                        except ValueError as risk_exc:
                            log.error(f"风控拒绝委托[{action}] {plan.security}: {risk_exc}")
                            try:
                                order.status = OrderStatus.rejected
                            except Exception:
                                pass
                            continue
                    price_arg = plan.price if plan.price and plan.price > 0 else None
                    market_flag = bool(plan.is_market)
                    style_obj = getattr(order, "style", None)
                    style_name = style_obj.__class__.__name__ if style_obj else "MarketOrderStyle"
                    price_value = plan.price if plan.price is not None else price_arg
                    price_repr = f"{price_value:.4f}" if price_value else "未指定"
                    price_mode = "市价" if market_flag else "限价"
                    action_label = "买入" if plan.is_buy else "卖出"
                    try:
                        extra = getattr(order, "extra", None)
                        if extra is None:
                            order.extra = {}
                            extra = order.extra
                        if price_arg is not None:
                            extra.setdefault("order_price", price_arg)
                            extra.setdefault("requested_order_price", price_arg)
                    except Exception:
                        pass
                    log.info(
                        f"执行委托[{action_label}] {plan.security}: 行情价={plan.last_price:.4f}, "
                        f"委托价={price_repr}（{price_mode}），风格={style_name}, 数量={plan.amount}"
                    )
                    remark = self._prepare_order_metadata(order)
                    order_id: Optional[str] = None
                    order.amount = plan.amount
                    order.action = 'open' if plan.is_buy else 'close'
                    order.value = order_value
                    order.price = price_value
                    self._active_order_submissions += 1
                    order_submission_active = True
                    wait_budget = max(0.0, float(plan.wait_timeout if plan.wait_timeout is not None else 5.0))
                    status_deadline = _monotonic() + wait_budget
                    if len(self._portfolio_backing().subportfolios) > 1:
                        with self._execution_lock:
                            row = self._execution.reserve(str(order.order_id), asdict(plan),
                                                          self._now().isoformat(), cash_price=price_arg)
                            row["remark"] = remark
                        save_g()
                    if plan.is_buy:
                        pre_amount, pre_avg_cost = self._current_position_state(plan.security)
                        order_id = await self.broker.buy(
                            plan.security,
                            plan.amount,
                            price_arg,
                            wait_timeout=plan.wait_timeout,
                            remark=remark,
                            market=market_flag,
                        )
                    else:
                        order_id = await self.broker.sell(
                            plan.security,
                            plan.amount,
                            price_arg,
                            wait_timeout=plan.wait_timeout,
                            remark=remark,
                            market=market_flag,
                        )
                    try:
                        setattr(order, "_broker_order_id", order_id)
                        if order_id:
                            self._broker_order_index[str(order_id)] = order.order_id
                    except Exception:
                        pass
                    if str(order.order_id) in self._execution.orders:
                        with self._execution_lock:
                            self._execution.orders[str(order.order_id)]["broker_id"] = str(order_id) if order_id else None
                        save_g()
                    try:
                        order.status = OrderStatus.open
                    except Exception:
                        pass
                    log.info(
                        f"委托[{action_label}] {plan.security} 已提交，订单ID={order_id or '未知'}，"
                        f"数量={plan.amount}"
                    )
                    self._order_debug(
                        "submit",
                        security=plan.security,
                        action=action,
                        broker_order_id=order_id,
                        amount=plan.amount,
                        last_price=plan.last_price,
                        order_price=price_arg,
                        is_market=market_flag,
                        wait_timeout=plan.wait_timeout,
                        style=style_name,
                        order_remark=remark,
                    )
                    status_dict = None
                    if order_id:
                        log.info('[LiveEngine] 等待获取订单状态...')
                        try:
                            interval = 0.5  # seconds
                            terminal_statuses = {"filled", "cancelled", "canceled", "rejected", "partly_canceled"}
                            while True:
                                try:
                                    status_dict = await self.broker.get_order_status(order_id)
                                    status_dict = status_dict or {}
                                    st = status_dict.get('status', 'open')
                                    if st:
                                        order.status = st
                                        log.info(f"[LiveEngine] 订单状态: {order.status}")
                                        if str(st).lower() in terminal_statuses:
                                            break
                                except Exception as e:
                                    log.debug(f"[LiveEngine] 获取订单状态失败 in-while-loop: {e}")
                                remaining_wait = status_deadline - _monotonic()
                                if remaining_wait <= 0:
                                    break
                                await asyncio.sleep(min(interval, remaining_wait))
                        except Exception as e:
                            log.debug(f"[LiveEngine] 获取订单状态失败: {e}")

                    applied_virtual_fill = self._apply_virtual_order_fill(order, plan, status_dict)
                    if applied_virtual_fill:
                        subportfolio_dirty = True
                        self._suppress_position_sync_until = datetime.now() + timedelta(seconds=30)
                    status_text = self._status_to_text(
                        (status_dict or {}).get("status", getattr(order, "status", ""))
                    )
                    ledger_row = self._execution.orders.get(str(order.order_id))
                    needs_tracking = (not ledger_row["terminal"] if ledger_row is not None
                                      else order_id and status_text not in TERMINAL)
                    if needs_tracking:
                        pending_id = str(order_id or "unknown:" + str(order.order_id))
                        self._pending_virtual_orders[pending_id] = _PendingVirtualOrder(
                            order=order, plan=plan, created_at=datetime.now(),
                            last_status=status_text if order_id else "unknown",
                            last_status_at=datetime.now() if order_id and status_text else None,
                        )
                    if risk and status_text not in {"rejected", "canceled", "cancelled"}:
                        try:
                            risk.record_trade(order_value, action=action)
                        except Exception as record_exc:
                            log.debug(f"记录风控交易失败: {record_exc}")
                        if plan.is_buy and plan.security not in open_position_symbols:
                            pending_new_positions.add(plan.security)
                    if plan.is_buy and order_id:
                        meta = submitted_buys.setdefault(
                            plan.security,
                            {
                                "pre_amount": pre_amount,
                                "pre_avg_cost": pre_avg_cost,
                                "broker_order_ids": [],
                            },
                        )
                        meta["broker_order_ids"].append(str(order_id))
                except Exception as exc:
                    log.error(f"委托失败 {order.security}: {exc}")
                    order.extra["error"] = str(exc)
                    definite_reject = "status=rejected" in str(exc) or "可用资金不足" in str(exc)
                    if "可用资金不足" in str(exc):
                        self._record_buy_cash_rejection(str(exc))
                    ledger_row = self._execution.orders.get(str(order.order_id))
                    try:
                        order.status = OrderStatus.rejected if ledger_row is None or definite_reject else "unknown"
                        if ledger_row is not None:
                            with self._execution_lock:
                                ledger_row["status"] = self._status_to_text(order.status)
                                ledger_row["terminal"] = definite_reject
                            if not definite_reject:
                                pending_id = str(ledger_row.get("broker_id") or "unknown:" + str(order.order_id))
                                self._pending_virtual_orders[pending_id] = _PendingVirtualOrder(
                                    order=order, plan=plan, created_at=datetime.now(), last_status="unknown")
                    except Exception:
                        pass
                finally:
                    if order_submission_active:
                        self._active_order_submissions = max(0, self._active_order_submissions - 1)
                    if str(order.order_id) in self._execution.orders:
                        save_g()
            order_snapshots: List[Dict[str, Any]] = []
            trade_snapshots: List[Dict[str, Any]] = []
            try:
                order_snapshots = self._sync_orders_from_broker()
                if order_snapshots:
                    self._apply_order_snapshots(order_snapshots)
            except Exception as exc:
                log.debug(f"订单执行后同步订单快照失败: {exc}")
            try:
                trade_snapshots = self._sync_trades_from_broker()
                if trade_snapshots:
                    self._apply_trade_snapshots(trade_snapshots)
            except Exception as exc:
                log.debug(f"订单执行后同步成交快照失败: {exc}")
            self._trace_submitted_buys("post_broker_sync", submitted_buys, order_snapshots, trade_snapshots)
            try:
                self.refresh_account_snapshot(force=True)
            except Exception as exc:
                log.debug(f"订单执行后刷新账户快照失败: {exc}")
            self._trace_submitted_buys("post_account_refresh", submitted_buys, order_snapshots, trade_snapshots)
            try:
                self._reconcile_submitted_buy_costs(submitted_buys, order_snapshots, trade_snapshots)
            except Exception as exc:
                log.debug(f"订单执行后修正持仓成本失败: {exc}")
            self._trace_submitted_buys("post_cost_reconcile", submitted_buys, order_snapshots, trade_snapshots)
            if subportfolio_dirty:
                try:
                    save_g()
                except Exception as exc:
                    log.debug(f"订单执行后保存运行态失败: {exc}")

    def _register_order(self, order: Order) -> None:
        if not order:
            return
        oid = str(getattr(order, "order_id", "") or "")
        if not oid:
            return
        if oid not in self._orders:
            self._orders[oid] = order
        broker_id = getattr(order, "_broker_order_id", None)
        if broker_id:
            self._broker_order_index[str(broker_id)] = oid
        # 实盘下单先置为 new，提交后再转 open
        if getattr(order, "_broker_order_id", None) is None:
            try:
                if isinstance(order.status, OrderStatus) and order.status == OrderStatus.open:
                    order.status = OrderStatus.new
                elif str(order.status) == OrderStatus.open.value:
                    order.status = OrderStatus.new
            except Exception:
                pass

    def _sanitize_strategy_label(self, raw: Optional[str]) -> str:
        if not raw:
            return ""
        try:
            normalized = unicodedata.normalize("NFKD", str(raw))
        except Exception:
            normalized = str(raw)
        ascii_label = normalized.encode("ascii", "ignore").decode("ascii")
        if not ascii_label:
            return ""
        safe = re.sub(r"[^A-Za-z0-9_-]+", "_", ascii_label).strip("_")
        return safe.lower()

    def _resolve_strategy_label(self) -> str:
        label = self._sanitize_strategy_label(self.config.strategy_name)
        if not label:
            label = self._sanitize_strategy_label(self.strategy_path.stem)
        return label or "strategy"

    def _build_order_remark(self, order: Order) -> str:
        short_id = hashlib.md5(str(order.order_id).encode("utf-8")).hexdigest()[:8]
        label = self._resolve_strategy_label()
        max_len = 24 - len("bt") - len(short_id) - 2
        if max_len < 1:
            label = "s"
        else:
            label = label[:max_len]
        return f"bt:{label}:{short_id}"

    def _prepare_order_metadata(self, order: Order) -> Optional[str]:
        if not order:
            return None
        try:
            extra = getattr(order, "extra", None)
            if extra is None:
                order.extra = {}
                extra = order.extra
            remark = extra.get("order_remark") or getattr(order, "_order_remark", None)
            if not remark:
                remark = self._build_order_remark(order)
                extra["order_remark"] = remark
            if "strategy_name" not in extra:
                raw_name = self.config.strategy_name or self.strategy_path.stem
                extra["strategy_name"] = raw_name
            return remark
        except Exception:
            return None

    def _normalize_status(self, status: Optional[object]) -> Optional[str]:
        if status is None:
            return None
        if isinstance(status, OrderStatus):
            return status.value
        try:
            return OrderStatus(str(status)).value
        except Exception:
            return None

    def _status_value(self, status: object) -> str:
        if isinstance(status, OrderStatus):
            return status.value
        return str(status)

    def _coerce_status(self, status: object) -> object:
        if isinstance(status, OrderStatus):
            return status
        try:
            return OrderStatus(str(status))
        except Exception:
            return str(status)

    def _order_debug_enabled(self) -> bool:
        return parse_bool(os.getenv("BT_LIVE_ORDER_DEBUG", ""), default=False)

    def _format_order_debug_value(self, value: Any, *, max_length: int = 640) -> str:
        if isinstance(value, float):
            return f"{value:.6f}"
        text = repr(value)
        if len(text) > max_length:
            return text[: max_length - 3] + "..."
        return text

    def _order_debug(self, stage: str, **fields: Any) -> None:
        if not self._order_debug_enabled():
            return
        parts = [
            f"{key}={self._format_order_debug_value(value)}"
            for key, value in fields.items()
            if value is not None
        ]
        suffix = " ".join(parts)
        message = f"[ORDER_DEBUG] live.{stage}"
        if suffix:
            message = f"{message} {suffix}"
        log.info(message)

    def _order_debug_signature_value(self, value: Any) -> Any:
        if value is None:
            return None
        try:
            if isinstance(value, (int, bool)):
                return value
            return round(float(value), 8)
        except Exception:
            return str(value)

    def _remember_order_snapshot_debug_signature(
        self,
        local_order_id: str,
        *,
        status: Any,
        filled: Any,
        price: Any,
        order_price: Any,
    ) -> bool:
        signature = (
            self._order_debug_signature_value(status),
            self._order_debug_signature_value(filled),
            self._order_debug_signature_value(price),
            self._order_debug_signature_value(order_price),
        )
        previous = self._order_snapshot_debug_signatures.get(local_order_id)
        if previous == signature:
            return False
        self._order_snapshot_debug_signatures[local_order_id] = signature
        return True

    def _compact_order_snapshot(self, snapshot: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        if not isinstance(snapshot, dict):
            return {}
        return {
            "order_id": snapshot.get("order_id") or snapshot.get("entrust_id"),
            "security": snapshot.get("security"),
            "status": snapshot.get("status") or snapshot.get("state"),
            "raw_status": snapshot.get("raw_status"),
            "amount": snapshot.get("amount") or snapshot.get("order_volume"),
            "filled": snapshot.get("filled") or snapshot.get("traded_volume") or snapshot.get("filled_amount"),
            "price": snapshot.get("price"),
            "order_price": snapshot.get("order_price"),
            "traded_price": snapshot.get("traded_price"),
            "avg_price": snapshot.get("avg_price"),
            "avg_cost": snapshot.get("avg_cost"),
        }

    def _compact_trade_snapshot(self, snapshot: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        if not isinstance(snapshot, dict):
            return {}
        return {
            "trade_id": snapshot.get("trade_id"),
            "order_id": snapshot.get("order_id") or snapshot.get("entrust_id"),
            "security": snapshot.get("security"),
            "amount": snapshot.get("amount") or snapshot.get("volume") or snapshot.get("trade_volume"),
            "price": snapshot.get("price") or snapshot.get("trade_price") or snapshot.get("traded_price"),
            "time": snapshot.get("time") or snapshot.get("trade_time"),
        }

    def _trace_submitted_buys(
        self,
        stage: str,
        submitted_buys: Dict[str, Dict[str, Any]],
        order_snapshots: List[Dict[str, Any]],
        trade_snapshots: List[Dict[str, Any]],
    ) -> None:
        if not submitted_buys or not self._order_debug_enabled():
            return

        order_by_id: Dict[str, Dict[str, Any]] = {}
        for snap in order_snapshots:
            broker_order_id = snap.get("order_id") or snap.get("entrust_id")
            if broker_order_id is None:
                continue
            order_by_id[str(broker_order_id)] = self._compact_order_snapshot(snap)

        trades_by_order_id: Dict[str, List[Dict[str, Any]]] = {}
        for snap in trade_snapshots:
            broker_order_id = snap.get("order_id") or snap.get("entrust_id")
            if broker_order_id is None:
                continue
            trades_by_order_id.setdefault(str(broker_order_id), []).append(self._compact_trade_snapshot(snap))

        target = self._portfolio_target()
        for security, meta in submitted_buys.items():
            broker_order_ids = [str(item) for item in meta.get("broker_order_ids") or [] if item]
            position = target.positions.get(security)
            order_rows = [order_by_id.get(order_id) for order_id in broker_order_ids if order_id in order_by_id]
            trade_rows = [
                row
                for order_id in broker_order_ids
                for row in trades_by_order_id.get(order_id, [])
            ]
            self._order_debug(
                stage,
                security=security,
                broker_order_ids=broker_order_ids,
                pre_amount=int(meta.get("pre_amount") or 0),
                pre_avg_cost=float(meta.get("pre_avg_cost") or 0.0),
                position_amount=int(position.total_amount or 0) if position else 0,
                position_avg_cost=float(position.avg_cost or 0.0) if position else 0.0,
                position_price=float(position.price or 0.0) if position else 0.0,
                position_value=float(position.value or 0.0) if position else 0.0,
                order_rows=order_rows,
                trade_rows=trade_rows,
            )

    def _sync_orders_from_broker(self, *, from_broker: bool = False) -> List[Dict[str, Any]]:
        broker = self.broker
        if not broker:
            return []
        getter = getattr(broker, "get_orders", None)
        if callable(getter):
            try:
                return getter(from_broker=from_broker) or []
            except TypeError:
                try:
                    return getter() or []
                except Exception:
                    return []
            except Exception:
                return []
        if broker.supports_orders_sync():
            try:
                return broker.sync_orders() or []
            except Exception:
                return []
        return []

    def _snapshot_filled_amount(self, snapshot: Dict[str, Any]) -> int:
        filled = snapshot.get("filled")
        if filled is None:
            filled = snapshot.get("traded_volume") or snapshot.get("filled_amount")
        try:
            return int(filled or 0)
        except Exception:
            return 0

    def _resolve_snapshot_fill_price(self, snapshot: Dict[str, Any]) -> Optional[float]:
        filled = self._snapshot_filled_amount(snapshot)
        candidates: List[Any] = [
            snapshot.get("traded_price"),
            snapshot.get("avg_price"),
            snapshot.get("avg_cost"),
        ]
        if filled > 0:
            candidates.append(snapshot.get("price"))
        for candidate in candidates:
            price = self._maybe_float(candidate)
            if price is not None and price > 0:
                return price
        return None

    def _portfolio_target(self) -> Portfolio:
        if isinstance(self.context.portfolio, LivePortfolioProxy):
            return self.portfolio_proxy.backing
        return self.context.portfolio

    def _current_position_state(self, security: str) -> Tuple[int, float]:
        position = self._portfolio_target().positions.get(security)
        if position is None:
            return 0, 0.0
        return int(position.total_amount or 0), float(position.avg_cost or 0.0)

    def _reconcile_submitted_buy_costs(
        self,
        submitted_buys: Dict[str, Dict[str, Any]],
        order_snapshots: List[Dict[str, Any]],
        trade_snapshots: List[Dict[str, Any]],
    ) -> None:
        if not submitted_buys:
            return

        order_by_id: Dict[str, Dict[str, Any]] = {}
        for snap in order_snapshots:
            if not isinstance(snap, dict):
                continue
            broker_order_id = snap.get("order_id") or snap.get("entrust_id")
            if broker_order_id is None:
                continue
            order_by_id[str(broker_order_id)] = snap

        trade_fill_by_id: Dict[str, Tuple[int, float]] = {}
        for snap in trade_snapshots:
            if not isinstance(snap, dict):
                continue
            broker_order_id = snap.get("order_id") or snap.get("entrust_id")
            if broker_order_id is None:
                continue
            amount = snap.get("amount") or snap.get("volume") or snap.get("trade_volume") or 0
            price = self._maybe_float(snap.get("price") or snap.get("trade_price"))
            try:
                qty = int(amount or 0)
            except Exception:
                qty = 0
            if qty <= 0 or price is None or price <= 0:
                continue
            key = str(broker_order_id)
            prev_qty, prev_avg = trade_fill_by_id.get(key, (0, 0.0))
            total_qty = prev_qty + qty
            total_value = prev_avg * prev_qty + price * qty
            trade_fill_by_id[key] = (total_qty, total_value / total_qty)

        target = self._portfolio_target()
        for security, meta in submitted_buys.items():
            broker_order_ids = [str(item) for item in meta.get("broker_order_ids") or [] if item]
            if not broker_order_ids:
                continue

            filled_qty = 0
            filled_value = 0.0
            for broker_order_id in broker_order_ids:
                trade_fill = trade_fill_by_id.get(broker_order_id)
                if trade_fill is not None:
                    qty, avg_price = trade_fill
                else:
                    order_snapshot = order_by_id.get(broker_order_id)
                    qty = self._snapshot_filled_amount(order_snapshot or {})
                    avg_price = self._resolve_snapshot_fill_price(order_snapshot or {}) or 0.0
                if qty <= 0 or avg_price <= 0:
                    continue
                filled_qty += qty
                filled_value += avg_price * qty

            if filled_qty <= 0 or filled_value <= 0:
                continue

            position = target.positions.get(security)
            if position is None or int(position.total_amount or 0) <= 0:
                continue

            pre_amount = int(meta.get("pre_amount") or 0)
            pre_avg_cost = float(meta.get("pre_avg_cost") or 0.0)
            expected_amount = pre_amount + filled_qty
            if int(position.total_amount or 0) != expected_amount:
                continue

            fill_avg_cost = filled_value / filled_qty
            if pre_amount > 0 and pre_avg_cost > 0:
                resolved_cost = ((pre_avg_cost * pre_amount) + filled_value) / expected_amount
            else:
                resolved_cost = fill_avg_cost

            previous_cost = float(position.avg_cost or 0.0)
            if abs(previous_cost - resolved_cost) <= 1e-9:
                continue
            position.avg_cost = resolved_cost
            position.acc_avg_cost = resolved_cost
            log.debug(f"成交均价修正持仓成本: {security} avg_cost {previous_cost:.4f} -> {resolved_cost:.4f}")
            self._order_debug(
                "reconcile_buy_cost",
                security=security,
                pre_amount=pre_amount,
                pre_avg_cost=pre_avg_cost,
                filled_qty=filled_qty,
                filled_value=filled_value,
                previous_cost=previous_cost,
                resolved_cost=resolved_cost,
            )

    def _mapped_local_order_id(self, record: Dict[str, Any]) -> Optional[str]:
        key = self._broker_order_index.get(broker_id(record))
        row = self._execution.orders.get(key)
        if row is not None and not matching_records(row, [record], datetime.now().date()):
            return None
        return key

    def _apply_order_snapshots(self, snapshots: List[Dict[str, Any]]) -> None:
        if not snapshots:
            return
        for snap in snapshots:
            if not isinstance(snap, dict):
                continue
            broker_oid = snap.get("order_id") or snap.get("entrust_id")
            if not broker_oid:
                continue
            mapped_oid = self._mapped_local_order_id(snap)
            if not mapped_oid:
                continue
            order = self._orders.get(mapped_oid)
            if not order:
                continue
            status = snap.get("status") or snap.get("state")
            if status is not None:
                if self._status_to_text(status) == OrderStatus.canceling.value:
                    self._set_cancel_request_state(order, OrderStatus.canceling.value)
                try:
                    order.status = self._coerce_status(status)
                except Exception:
                    pass
            price = self._resolve_snapshot_fill_price(snap)
            if price is None:
                price = self._maybe_float(snap.get("price"))
            if price is not None:
                try:
                    order.price = float(price or 0)
                except Exception:
                    pass
            amount = snap.get("amount")
            if amount is None:
                amount = snap.get("order_volume") or snap.get("volume")
            if amount is not None:
                try:
                    order.amount = int(amount or 0)
                except Exception:
                    pass
            filled = self._snapshot_filled_amount(snap)
            if filled is not None:
                try:
                    order.filled = int(filled or 0)
                except Exception:
                    pass
            is_buy = snap.get("is_buy")
            if is_buy is None:
                is_buy = snap.get("isBuy")
            if is_buy is not None:
                try:
                    order.is_buy = bool(is_buy)
                except Exception:
                    pass
            order_remark = snap.get("order_remark") or snap.get("remark")
            strategy_name = snap.get("strategy_name")
            order_price = snap.get("order_price")
            style_type = str(snap.get("style_type") or snap.get("style") or "").strip().lower()
            settlement_state = snap.get("settlement_state")
            settlement_pending_reason = snap.get("settlement_pending_reason")
            if (
                order_remark
                or strategy_name
                or order_price is not None
                or settlement_state not in (None, "")
                or settlement_pending_reason not in (None, "")
            ):
                try:
                    extra = getattr(order, "extra", None)
                    if extra is None:
                        order.extra = {}
                        extra = order.extra
                    if order_remark:
                        extra["order_remark"] = order_remark
                    if strategy_name:
                        extra["strategy_name"] = strategy_name
                    if order_price is not None:
                        existing_order_price = extra.get("order_price")
                        if (
                            style_type == "market"
                            and existing_order_price is not None
                            and existing_order_price != order_price
                        ):
                            extra.setdefault("requested_order_price", existing_order_price)
                            extra["broker_order_price"] = order_price
                        else:
                            extra["order_price"] = order_price
                    if settlement_state not in (None, ""):
                        extra["settlement_state"] = settlement_state
                    if settlement_pending_reason not in (None, ""):
                        extra["settlement_pending_reason"] = settlement_pending_reason
                except Exception:
                    pass
            ledger_row = self._execution.orders.get(str(order.order_id))
            if ledger_row is not None:
                order.amount = ledger_row["amount"]
                order.filled = max(order.filled, ledger_row["applied_amount"])
                if ledger_row["terminal"]:
                    order.status = ledger_row["status"]
                elif self._status_to_text(order.status) in TERMINAL:
                    order.status = "settlement_pending"
            normalized_status = self._normalize_status(getattr(order, "status", None))
            resolved_price = getattr(order, "price", None)
            resolved_filled = getattr(order, "filled", None)
            if self._remember_order_snapshot_debug_signature(
                mapped_oid,
                status=normalized_status,
                filled=resolved_filled,
                price=resolved_price,
                order_price=order_price,
            ):
                self._order_debug(
                    "apply_order_snapshot",
                    local_order_id=mapped_oid,
                    broker_order_id=broker_oid,
                    status=normalized_status,
                    resolved_price=resolved_price,
                    requested_order_price=getattr(order, "extra", {}).get("requested_order_price")
                    or getattr(order, "extra", {}).get("order_price"),
                    broker_order_price=getattr(order, "extra", {}).get("broker_order_price"),
                    amount=getattr(order, "amount", None),
                    filled=resolved_filled,
                    snapshot=self._compact_order_snapshot(snap),
                )

    def _snapshot_is_buy(self, snapshot: Dict[str, Any]) -> Optional[bool]:
        raw = snapshot.get("is_buy")
        if raw is None:
            raw = snapshot.get("isBuy")
        if isinstance(raw, str):
            value = raw.strip().lower()
            if value in {"buy", "b", "true", "1", "yes", "y"}:
                return True
            if value in {"sell", "s", "false", "0", "no", "n"}:
                return False
        if raw is not None:
            try:
                return bool(raw)
            except Exception:
                return None
        side = str(snapshot.get("order_type") or snapshot.get("side") or "").strip().lower()
        if "buy" in side:
            return True
        if "sell" in side:
            return False
        return None

    def _snapshot_order_time(self, snapshot: Dict[str, Any]) -> Optional[datetime]:
        raw_time = snapshot.get("order_time") or snapshot.get("add_time") or snapshot.get("time")
        if isinstance(raw_time, datetime):
            return raw_time
        if raw_time:
            try:
                return pd.to_datetime(raw_time).to_pydatetime()
            except Exception:
                return None
        return None

    def _build_broker_order_view(
        self,
        snapshot: Dict[str, Any],
        broker_order_id: str,
        mapped_order_id: Optional[str],
    ) -> Optional[Order]:
        mapped = self._orders.get(mapped_order_id) if mapped_order_id else None
        order_remark = snapshot.get("order_remark") or snapshot.get("remark")
        strategy_name = snapshot.get("strategy_name")
        order_price = snapshot.get("order_price")
        order_sysid = snapshot.get("order_sysid")
        raw_status = snapshot.get("raw_status")
        settlement_state = snapshot.get("settlement_state")
        settlement_pending_reason = snapshot.get("settlement_pending_reason")

        if mapped is not None:
            extra = dict(getattr(mapped, "extra", {}) or {})
            extra["source"] = "broker"
            extra["is_external"] = False
            extra["engine_order_id"] = mapped_order_id
            style_type = str(snapshot.get("style_type") or snapshot.get("style") or "").strip().lower()
            if order_remark is not None:
                extra["order_remark"] = order_remark
            if strategy_name is not None:
                extra["strategy_name"] = strategy_name
            if order_price is not None:
                existing_order_price = extra.get("order_price")
                if (
                    style_type == "market"
                    and existing_order_price is not None
                    and existing_order_price != order_price
                ):
                    extra.setdefault("requested_order_price", existing_order_price)
                    extra["broker_order_price"] = order_price
                else:
                    extra["order_price"] = order_price
            if order_sysid is not None:
                extra["order_sysid"] = order_sysid
            if raw_status is not None:
                extra["raw_status"] = raw_status
            if settlement_state not in (None, ""):
                extra["settlement_state"] = settlement_state
            if settlement_pending_reason not in (None, ""):
                extra["settlement_pending_reason"] = settlement_pending_reason
            return Order(
                order_id=broker_order_id,
                security=mapped.security,
                amount=int(mapped.amount or 0),
                filled=int(mapped.filled or 0),
                price=float(mapped.price or 0.0),
                status=self._coerce_status(mapped.status),
                add_time=mapped.add_time,
                is_buy=bool(mapped.is_buy),
                action=mapped.action,
                style=mapped.style,
                wait_timeout=mapped.wait_timeout,
                extra=extra,
            )

        security = snapshot.get("security") or snapshot.get("stock_code") or snapshot.get("code")
        if not security:
            return None
        amount = snapshot.get("amount")
        if amount is None:
            amount = snapshot.get("order_volume") or snapshot.get("volume")
        filled = self._snapshot_filled_amount(snapshot)
        price = self._resolve_snapshot_fill_price(snapshot)
        if price is None:
            price = self._maybe_float(snapshot.get("price"))
        status = snapshot.get("status") or snapshot.get("state") or OrderStatus.open.value
        is_buy = self._snapshot_is_buy(snapshot)

        extra: Dict[str, Any] = {
            "source": "broker",
            "is_external": True,
        }
        if order_remark is not None:
            extra["order_remark"] = order_remark
        if strategy_name is not None:
            extra["strategy_name"] = strategy_name
        if order_price is not None:
            extra["order_price"] = order_price
        if order_sysid is not None:
            extra["order_sysid"] = order_sysid
        if raw_status is not None:
            extra["raw_status"] = raw_status
        if settlement_state not in (None, ""):
            extra["settlement_state"] = settlement_state
        if settlement_pending_reason not in (None, ""):
            extra["settlement_pending_reason"] = settlement_pending_reason

        return Order(
            order_id=broker_order_id,
            security=str(security),
            amount=int(amount or 0),
            filled=int(filled or 0),
            price=float(price or 0.0),
            status=self._coerce_status(status),
            add_time=self._snapshot_order_time(snapshot),
            is_buy=bool(is_buy) if is_buy is not None else True,
            action="open" if (is_buy is None or is_buy) else "close",
            style=OrderStyle.limit,
            extra=extra,
        )

    def _collect_broker_orders(
        self,
        snapshots: List[Dict[str, Any]],
        *,
        order_id: Optional[str],
        security: Optional[str],
        status_val: Optional[str],
    ) -> Dict[str, Order]:
        if not snapshots:
            return {}
        target_id = str(order_id) if order_id is not None else None
        result: Dict[str, Order] = {}
        for snap in snapshots:
            if not isinstance(snap, dict):
                continue
            broker_oid = snap.get("order_id") or snap.get("entrust_id")
            if not broker_oid:
                continue
            broker_oid_str = str(broker_oid)
            if target_id and broker_oid_str != target_id:
                continue
            mapped_oid = self._mapped_local_order_id(snap)
            order = self._build_broker_order_view(snap, broker_oid_str, mapped_oid)
            if not order:
                continue
            if security and order.security != security:
                continue
            if status_val is not None and self._status_value(order.status) != status_val:
                continue
            result[broker_oid_str] = order
        return result

    def _build_trade_from_snapshot(self, snapshot: Dict[str, Any]) -> Optional[Trade]:
        if not snapshot:
            return None
        trade_id = snapshot.get("trade_id") or snapshot.get("id") or snapshot.get("trade_no")
        order_id = snapshot.get("order_id") or snapshot.get("entrust_id")
        security = snapshot.get("security")
        if not security:
            security = snapshot.get("stock_code") or snapshot.get("code")
        if not trade_id and not order_id:
            return None
        mapped_order_id = str(order_id) if order_id is not None else ""
        if order_id is not None:
            mapped_order_id = self._mapped_local_order_id(snapshot) or str(order_id)
        amount = snapshot.get("amount") or snapshot.get("volume") or snapshot.get("trade_volume") or 0
        price = snapshot.get("price") or snapshot.get("trade_price") or 0.0
        raw_time = snapshot.get("time") or snapshot.get("trade_time")
        trade_time = None
        if isinstance(raw_time, datetime):
            trade_time = raw_time
        elif raw_time:
            try:
                trade_time = pd.to_datetime(raw_time).to_pydatetime()
            except Exception:
                trade_time = None
        trade = Trade(
            order_id=mapped_order_id,
            security=str(security) if security else "",
            amount=int(amount or 0),
            price=float(price or 0.0),
            time=trade_time or self.context.current_dt,
            commission=float(snapshot.get("commission") or 0.0),
            tax=float(snapshot.get("tax") or 0.0),
            trade_id=str(trade_id) if trade_id else "",
        )
        if not trade.trade_id:
            trade.trade_id = f"T{hashlib.md5(f'{trade.order_id}-{trade.time}-{trade.amount}-{trade.price}'.encode('utf-8')).hexdigest()[:12]}"
        return trade

    def _sync_trades_from_broker(self) -> List[Dict[str, Any]]:
        broker = self.broker
        if not broker:
            return []
        getter = getattr(broker, "get_trades", None)
        if callable(getter):
            try:
                return getter() or []
            except Exception:
                return []
        return []

    def _apply_trade_snapshots(self, snapshots: List[Dict[str, Any]]) -> None:
        if not snapshots:
            return
        for snap in snapshots:
            if not isinstance(snap, dict):
                continue
            trade = self._build_trade_from_snapshot(snap)
            if not trade or not trade.trade_id:
                continue
            self._trades[trade.trade_id] = trade

    def get_orders(
        self,
        order_id: Optional[str] = None,
        security: Optional[str] = None,
        status: Optional[object] = None,
        from_broker: bool = False,
    ) -> Dict[str, Order]:
        for queued in list(get_order_queue() or []):
            self._register_order(queued)
        snapshots = self._sync_orders_from_broker(from_broker=from_broker)
        self._apply_order_snapshots(snapshots)

        status_val = self._normalize_status(status)
        if status is not None and status_val is None:
            return {}
        if from_broker:
            return self._collect_broker_orders(
                snapshots,
                order_id=order_id,
                security=security,
                status_val=status_val,
            )
        if not self._orders:
            return {}
        target_id = str(order_id) if order_id is not None else None
        result: Dict[str, Order] = {}
        for oid, order in self._orders.items():
            if target_id and oid != target_id:
                continue
            if security and order.security != security:
                continue
            if status_val is not None and self._status_value(order.status) != status_val:
                continue
            result[oid] = order
        return result

    def get_open_orders(self) -> Dict[str, Order]:
        open_states = {
            OrderStatus.new.value,
            "submitted",
            OrderStatus.open.value,
            OrderStatus.filling.value,
            OrderStatus.canceling.value,
        }
        orders = self.get_orders()
        if not orders:
            return {}
        return {oid: order for oid, order in orders.items() if self._status_value(order.status) in open_states}

    def get_trades(
        self,
        order_id: Optional[str] = None,
        security: Optional[str] = None,
    ) -> Dict[str, Trade]:
        snapshots = self._sync_trades_from_broker()
        self._apply_trade_snapshots(snapshots)
        if not self._trades:
            return {}
        target_id = str(order_id) if order_id is not None else None
        result: Dict[str, Trade] = {}
        for tid, trade in self._trades.items():
            if target_id and trade.order_id != target_id:
                continue
            if security and trade.security != security:
                continue
            result[tid] = trade
        return result

    def _build_order_plan(self, order: Order, current_data) -> Optional[_ResolvedOrder]:
        try:
            snapshot = current_data[order.security]
        except Exception:
            log.warning(f"无法获取 {order.security} 的实时行情，忽略订单")
            return None
        if snapshot.paused:
            log.warning(f"{order.security} 停牌，取消订单")
            return None
        last_price = float(snapshot.last_price or 0.0)
        if last_price <= 0:
            fallback = snapshot.high_limit or snapshot.low_limit
            if not fallback or fallback <= 0:
                log.warning(f"{order.security} 缺少可用价格，忽略订单")
                return None
            last_price = float(fallback)

        amount, is_buy = self._resolve_order_amount(order, last_price)
        if amount <= 0:
            log.debug(f"{order.security} 无需交易或数量不足，跳过")
            return None

        pindex = self._get_order_pindex(order)
        closeable = None
        if not is_buy:
            closeable = self._get_closeable_amount(order.security, pindex=pindex)
            if closeable <= 0:
                log.warning(f"{order.security} 当前无可卖数量，忽略订单")
                return None
        amount = pricing.adjust_order_amount(order.security, amount, is_buy, closeable=closeable)
        if amount <= 0:
            msg = "扣除手数后无可交易数量" if is_buy else "可卖数量不足或不足最小手数"
            log.debug(f"{order.security} {msg}")
            return None

        exec_price: Optional[float] = None
        style_obj = getattr(order, "style", None)
        if isinstance(style_obj, LimitOrderStyle):
            is_market = False
        elif isinstance(style_obj, MarketOrderStyle):
            is_market = True
        else:
            is_market = True
        if isinstance(style_obj, LimitOrderStyle):
            exec_price = float(style_obj.price)
        elif isinstance(style_obj, MarketOrderStyle) and style_obj.limit_price is not None:
            exec_price = pricing.clamp_price_to_trade_bounds(
                order.security,
                float(style_obj.limit_price),
                last_price,
                getattr(snapshot, "high_limit", None),
                getattr(snapshot, "low_limit", None),
                is_buy,
            )
        else:
            percent = self._resolve_price_percent(style_obj, is_buy)
            try:
                exec_price = pricing.compute_market_protect_price(
                    order.security,
                    snapshot.last_price,
                    getattr(snapshot, "high_limit", None),
                    getattr(snapshot, "low_limit", None),
                    percent,
                    is_buy,
                )
            except Exception as exc:
                log.error(f"{order.security} 无法计算保护价: {exc}")
                return None

        if is_buy:
            amount = self._cap_buy_amount_by_available_cash(
                order.security,
                amount,
                exec_price,
                last_price,
                getattr(snapshot, "high_limit", None),
                is_market,
                pindex,
            )
            if amount <= 0:
                log.warning(f"{order.security} 可用资金不足以买入最小单位，忽略订单")
                return None

        return _ResolvedOrder(
            order.security,
            amount,
            is_buy,
            exec_price,
            last_price,
            pindex,
            getattr(order, "wait_timeout", None),
            is_market,
        )

    def _cap_buy_amount_by_available_cash(
        self,
        security: str,
        amount: int,
        exec_price: Optional[float],
        last_price: float,
        high_limit: Optional[float],
        is_market: bool,
        pindex: int,
    ) -> int:
        """Shrink buy size so broker-side cash lock cannot exceed subportfolio cash."""
        sp = self._get_subportfolio(pindex)
        if sp is None:
            cash = float(getattr(self._portfolio_backing(), "available_cash", 0.0) or 0.0)
        else:
            cash = float(getattr(sp, "available_cash", 0.0) or 0.0)
        # available_cash already excludes broker freezes. Local reservations are
        # separate and are not also written into SubPortfolio.locked_cash.
        available_cash = max(0.0, cash)
        if len(self._portfolio_backing().subportfolios) > 1:
            budget = self.get_execution_budget(pindex)
            available_cash = 0.0 if budget["blocked"] else budget["available_cash"]
        if available_cash <= 0:
            return 0

        cash_price = float(exec_price or last_price or 0.0)
        if is_market:
            try:
                high = float(high_limit or 0.0)
            except Exception:
                high = 0.0
            if high > 0:
                cash_price = max(cash_price, high)
        if cash_price <= 0:
            return amount

        cash_budget = max(0.0, available_cash - max(5.0, available_cash * 0.001))
        max_amount = int(cash_budget / cash_price)
        capped = pricing.adjust_order_amount(security, min(int(amount or 0), max_amount), True)
        if capped < amount:
            log.warning(
                "%s 买入数量按可用资金收缩: %d -> %d, cash=%.2f, cash_price=%.4f, estimated_lock=%.2f",
                security,
                amount,
                capped,
                available_cash,
                cash_price,
                capped * cash_price,
            )
        return capped

    def get_execution_budget(self, pindex: int) -> Dict[str, Any]:
        """Read-only strategy view; never refresh a broker from inside ledger reads."""
        with self._execution_lock:
            backing = self._portfolio_backing()
            sp = backing.subportfolios.get(pindex)
            pending = self._execution.pending(pindex)
            cash = max(0.0, float(getattr(sp, "available_cash", 0.0) or 0.0)
                       - self._execution.reserved_cash(pindex))
            all_cash = sum(float(s.available_cash or 0) for s in backing.subportfolios.values())
            cash = min(cash, max(0.0, all_cash - self._execution.reserved_cash()))
            if self._execution.broker_cash is not None:
                cash = min(cash, max(0.0, self._execution.broker_cash - self._execution.reserved_cash()))
            if self._execution.observed_broker_cash is not None:
                cash = min(cash, max(0.0, self._execution.observed_broker_cash))
            rejected_this_minute = (self._buy_blocked_at is not None
                                   and self.context.current_dt <= self._buy_blocked_at)
            all_pending = self._execution.pending()
            block_reason = self._execution.block_reason
            if block_reason not in {"cash_nav_mismatch", "positions_before_fill", "missing_cash", "broker_cash_rejected"}:
                block_reason = next((r["accounting_error"] for r in all_pending
                                     if r.get("accounting_error")), "")
            if rejected_this_minute and not block_reason:
                block_reason = "buy_rejected_this_minute"
            return {"available_cash": cash, "reserved_cash": self._execution.reserved_cash(pindex),
                    "pending_value": self._execution.pending_value(pindex),
                    "pending_buys": [r["security"] for r in pending if r["is_buy"]],
                    "pending_sells": [r["security"] for r in pending if not r["is_buy"]],
                    "blocked": bool(block_reason), "block_reason": block_reason,
                    "cash_ready": not (self._execution.cash_pending or all_pending or block_reason)}

    def _record_buy_cash_rejection(self, message: str) -> None:
        self._buy_blocked_at = self.context.current_dt
        with self._execution_lock:
            match = re.search(r"v_enable_balance_t=([0-9.]+)", message)
            if match:
                self._execution.rejection_cash_limit = number(match.group(1))
                self._execution.block_reason = "broker_cash_rejected"

    def _restore_execution_state(self, state: Optional[Dict[str, Any]]) -> None:
        if not state:
            return
        subs = self._portfolio_backing().subportfolios.values()
        quantities = SecurityPositionMap()
        for sp in subs:
            for security, position in sp.positions.items():
                quantities[security] = quantities.get(security, 0) + position.total_amount
        self._execution.restore(
            state, trading_day=self._now().date().isoformat(),
            virtual_cash=sum(sp.available_cash for sp in subs), positions=quantities,
        )
        for key, row in self._execution.orders.items():
            if row["terminal"]:
                continue
            if row["status"] == OrderStatus.canceling.value:
                # Older snapshots only recorded the broker status.
                row["cancel_request_state"] = OrderStatus.canceling.value
            order = Order(order_id=key, security=row["security"], amount=row["amount"],
                          filled=row["applied_amount"], price=row.get("price") or row["last_price"],
                          status=row["status"], is_buy=row["is_buy"], pindex=row["pindex"],
                          add_time=datetime.fromisoformat(row["created_at"]))
            order.extra["order_remark"] = row.get("remark", "")
            plan = _ResolvedOrder(**{name: row[name] for name in _ResolvedOrder.__dataclass_fields__})
            self._register_order(order)
            broker_id = row.get("broker_id")
            pending_id = "unknown:" + key
            tracked = self._pending_virtual_orders.get(str(broker_id))
            if broker_id and (tracked is None or
                              (isinstance(tracked, _PendingVirtualOrder) and tracked.order.order_id == key)):
                pending_id = str(broker_id)
                order._broker_order_id = broker_id
                self._broker_order_index[pending_id] = key
            self._pending_virtual_orders[pending_id] = _PendingVirtualOrder(
                order=order, plan=plan, created_at=order.add_time, last_status=row["status"], restored=True)
        log.info("恢复执行账本: 待确认订单=%d, 预留现金=%.2f, 待资金对账=%s",
                 len(self._pending_virtual_orders), self._execution.reserved_cash(), self._execution.cash_pending)

    def _resolve_order_amount(self, order: Order, last_price: float) -> Tuple[int, bool]:
        price = last_price if last_price > 0 else 1.0
        if getattr(order, "_is_target_amount", False):
            target = int(getattr(order, "_target_amount", 0))
            current = self._get_position_amount(order.security, pindex=self._get_order_pindex(order))
            delta = target - current
            return abs(delta), delta > 0

        if getattr(order, "_is_target_value", False):
            target_value = float(getattr(order, "_target_value", 0.0))
            current_amount = self._get_position_amount(order.security, pindex=self._get_order_pindex(order))
            target_amount = self._amount_from_value(target_value, price)
            delta_amount = target_amount - current_amount
            return abs(delta_amount), delta_amount > 0

        if hasattr(order, "_target_value") and not getattr(order, "_is_target_value", False):
            target_value = float(getattr(order, "_target_value", 0.0))
            amount = self._amount_from_value(abs(target_value), price)
            return amount, bool(order.is_buy)

        amount = int(order.amount or 0)
        return abs(amount), bool(order.is_buy)

    def _get_order_pindex(self, order: Order) -> int:
        try:
            return int(getattr(order, "pindex", 0) or 0)
        except Exception:
            return 0

    def _portfolio_backing(self) -> Portfolio:
        if isinstance(self.context.portfolio, LivePortfolioProxy):
            return self.portfolio_proxy.backing
        return self.context.portfolio

    def _get_subportfolio(self, pindex: int):
        backing = self._portfolio_backing()
        subs = getattr(backing, "subportfolios", {}) or {}
        if pindex in subs:
            return subs[pindex]
        if pindex == 0:
            return subs.get(0)
        return None

    def _resolve_price_percent(self, style: object, is_buy: bool) -> float:
        return pricing.resolve_market_percent(
            style,
            is_buy,
            self.config.buy_price_percent,
            self.config.sell_price_percent,
        )

    def _get_position_amount(self, security: str, pindex: int = 0) -> int:
        sp = self._get_subportfolio(pindex)
        positions = sp.positions if sp is not None else self._portfolio_backing().positions
        pos = positions.get(security)
        return int(pos.total_amount) if pos else 0

    def _get_open_position_symbols(self) -> Set[str]:
        backing = self._portfolio_backing()
        positions: Dict[str, Position] = {}
        subs = getattr(backing, "subportfolios", {}) or {}
        if subs:
            for sp in subs.values():
                positions.update(getattr(sp, "positions", {}) or {})
        else:
            positions = getattr(backing, "positions", {}) or {}
        result: Set[str] = set()
        for sec, pos in positions.items():
            try:
                amount = int(getattr(pos, "total_amount", 0) or 0)
            except Exception:
                amount = 0
            if amount > 0:
                result.add(sec)
        return result

    def _get_closeable_amount(self, security: str, pindex: int = 0) -> int:
        sp = self._get_subportfolio(pindex)
        positions = sp.positions if sp is not None else self._portfolio_backing().positions
        pos = positions.get(security)
        if not pos:
            return 0
        return int(pos.closeable_amount or pos.total_amount or 0)

    async def _load_broker_positions_for_order_sync(
        self,
        orders: List[Order],
    ) -> Optional[Dict[str, Position]]:
        """Fetch broker positions once before resolving orders that touch known virtual positions."""
        if not self.broker or not self.broker.supports_account_sync():
            return None
        subs = getattr(self._portfolio_backing(), "subportfolios", {}) or {}
        if len(subs) <= 1:
            return None

        need_sync = False
        for order in orders:
            sp = self._get_subportfolio(self._get_order_pindex(order))
            if sp is None:
                continue
            pos = (getattr(sp, "positions", {}) or {}).get(order.security)
            if pos is not None and int(getattr(pos, "total_amount", 0) or 0) > 0:
                need_sync = True
                break
        if not need_sync:
            return None

        try:
            if self._loop and self._loop.is_running():
                snapshot = await self._run_blocking(self.broker.sync_account)
            else:
                snapshot = self.broker.sync_account()
        except Exception as exc:
            log.debug(f"下单前同步券商持仓失败: {exc}")
            return None
        if not snapshot:
            return None
        return self._broker_positions_from_snapshot(snapshot)

    @_execution_locked
    def _sync_order_position_from_broker(
        self,
        order: Order,
        broker_positions: Dict[str, Position],
    ) -> bool:
        """Align a uniquely owned virtual position with broker quantity before sizing an order."""
        security = order.security
        if self._execution_position_protected(security):
            return False
        pindex = self._get_order_pindex(order)
        sp = self._get_subportfolio(pindex)
        if sp is None:
            return False
        pos = (getattr(sp, "positions", {}) or {}).get(security)
        if pos is None or int(getattr(pos, "total_amount", 0) or 0) <= 0:
            return False
        if self._is_snapshot_excluded_position(security, self._snapshot_excluded_positions(pindex)):
            return False

        owners = []
        for idx, owner_sp in (getattr(self._portfolio_backing(), "subportfolios", {}) or {}).items():
            owner_pos = (getattr(owner_sp, "positions", {}) or {}).get(security)
            if owner_pos is not None and int(getattr(owner_pos, "total_amount", 0) or 0) > 0:
                owners.append(idx)
        if owners != [pindex]:
            return False

        broker_pos = broker_positions.get(security)
        if broker_pos is None or int(getattr(broker_pos, "total_amount", 0) or 0) <= 0:
            return False

        old_total, old_closeable, changed = self._apply_broker_position_to_virtual(pos, broker_pos)
        sp.update_value()
        self._portfolio_backing().update_value()

        if changed:
            log.warning(
                "下单前按券商持仓纠偏: pindex=%s, %s, total %d->%d, closeable %d->%d",
                pindex,
                security,
                old_total,
                int(pos.total_amount or 0),
                old_closeable,
                int(pos.closeable_amount or 0),
            )
        return changed

    def _apply_broker_position_to_virtual(
        self,
        pos: Position,
        broker_pos: Position,
    ) -> Tuple[int, int, bool]:
        old_total = int(getattr(pos, "total_amount", 0) or 0)
        old_closeable = int(getattr(pos, "closeable_amount", 0) or 0)
        old_price = float(getattr(pos, "price", 0.0) or 0.0)
        old_cost = float(getattr(pos, "avg_cost", 0.0) or 0.0)

        new_total = int(broker_pos.total_amount or 0)
        new_closeable = max(0, min(int(broker_pos.closeable_amount or 0), new_total))
        pos.total_amount = new_total
        pos.closeable_amount = new_closeable
        if broker_pos.avg_cost > 0:
            pos.avg_cost = broker_pos.avg_cost
            pos.acc_avg_cost = broker_pos.avg_cost
        if broker_pos.price > 0:
            pos.price = broker_pos.price
        pos.value = broker_pos.value if broker_pos.value > 0 else pos.total_amount * pos.price
        changed = (
            old_total != int(pos.total_amount or 0)
            or old_closeable != int(pos.closeable_amount or 0)
            or abs(old_price - float(pos.price or 0.0)) > 1e-9
            or abs(old_cost - float(pos.avg_cost or 0.0)) > 1e-9
        )
        return old_total, old_closeable, changed

    def _apply_virtual_order_fill(
        self, order: Order, plan: _ResolvedOrder,
        status_snapshot: Optional[Dict[str, Any]] = None, *, log_waiting: bool = True,
    ) -> bool:
        if self._status_to_text((status_snapshot or {}).get("status")) == OrderStatus.canceling.value:
            self._set_cancel_request_state(order, OrderStatus.canceling.value)
        if len(self._portfolio_backing().subportfolios) <= 1:
            return self._apply_single_account_fill(order, plan, status_snapshot, log_waiting=log_waiting)
        with self._execution_lock:
            key = str(order.order_id)
            sp = self._get_subportfolio(plan.pindex)
            if sp is None:
                raise RuntimeError("Missing subportfolio for execution: %s" % plan.pindex)
            fill_time = self._now()
            row = self._execution.reserve(key, asdict(plan), fill_time.isoformat())
            snapshot = dict(status_snapshot or {})
            snapshot.setdefault("status", self._status_to_text(order.status))
            cancel_info = str((snapshot.get("raw") or {}).get("m_strCancelInfo", ""))
            if plan.is_buy and "可用资金不足" in cancel_info:
                order.extra["error"] = cancel_info
                self._record_buy_cash_rejection(cancel_info)
            position = sp.positions.get(plan.security)
            amount, value, fees = self._execution.update(
                key, snapshot,
                max_delta=None if plan.is_buy else int(getattr(position, "total_amount", 0) or 0),
            )
            order.status = row["status"]
            order.filled = max(int(order.filled or 0), row["applied_amount"])
            if not amount and not fees:
                if log_waiting and not row["terminal"]:
                    log.info("订单待确认，保留预算: %s, status=%s, filled=%d/%d, reserve=%.2f",
                             plan.security, row["status"], row["applied_amount"], plan.amount,
                             self._execution.order_reserve(row))
                return False
            if amount:
                if position is None:
                    if not plan.is_buy:
                        raise RuntimeError("Missing position for confirmed sell: %s" % plan.security)
                    position = Position(security=plan.security)
                    sp.positions[plan.security] = position
                position.update_position(amount if plan.is_buy else -amount, value / amount)
                position.update_price(plan.last_price)
                if position.total_amount <= 0:
                    sp.positions.pop(plan.security, None)
            cash_change = (-value if plan.is_buy else value) - fees
            sp.available_cash = float(sp.available_cash or 0) + cash_change
            sp.transferable_cash = min(float(sp.transferable_cash or 0), sp.available_cash)
            if self._execution.broker_cash is not None:
                self._execution.broker_cash = max(0.0, self._execution.broker_cash + min(0.0, cash_change))
            backing = self._portfolio_backing()
            position_amount = sum(
                int(getattr(s.positions.get(plan.security), "total_amount", 0) or 0)
                for s in backing.subportfolios.values())
            self._execution.record_fill_position(row, position_amount, value, fees, fill_time)
            backing.update_value()
            log.info("虚拟子账户[%s]增量成交: %s %s %d股, 成交额=%.2f, 累计=%d/%d",
                     plan.pindex, "买入" if plan.is_buy else "卖出", plan.security,
                     amount, value, row["applied_amount"], plan.amount)
            return True

    def _apply_single_account_fill(
        self,
        order: Order,
        plan: _ResolvedOrder,
        status_snapshot: Optional[Dict[str, Any]] = None,
        *,
        log_waiting: bool = True,
    ) -> bool:
        """Update the strategy-side subportfolio ledger after a live order is accepted.

        Real brokers expose one physical account, while strategies may use multiple
        virtual subportfolios. The broker snapshot cannot tell which pindex owns a
        position, so this ledger must be maintained from the order's pindex.
        """
        status_snapshot = status_snapshot or {}
        raw_status = status_snapshot.get("status", getattr(order, "status", None))
        if isinstance(raw_status, OrderStatus):
            status = raw_status.value
        else:
            status = str(raw_status or "").lower()
        if status in {"rejected", "canceled", "cancelled"}:
            log.info("跳过虚拟子账户更新: %s 状态=%s", plan.security, status)
            return False
        if status not in {"filled", "partly_canceled"}:
            if log_waiting:
                log.info("跳过虚拟子账户更新: %s 状态=%s，等待后续成交回报", plan.security, status or "unknown")
            return False

        sp = self._get_subportfolio(plan.pindex)
        if sp is None:
            log.warning("无法更新虚拟子账户: pindex=%s 不存在", plan.pindex)
            return False

        filled_amount = (
            status_snapshot.get("filled_amount")
            or status_snapshot.get("traded_volume")
            or status_snapshot.get("trade_volume")
            or status_snapshot.get("filled_volume")
        )
        if filled_amount is None and status == "filled":
            filled_amount = plan.amount
        amount = int(filled_amount or 0)
        if amount <= 0:
            return False

        fill_price = self._to_float(
            status_snapshot.get("filled_price")
            or status_snapshot.get("trade_price")
            or status_snapshot.get("price")
            or plan.price
            or plan.last_price,
            default=plan.last_price,
        )
        if fill_price <= 0:
            fill_price = plan.last_price

        if plan.is_buy:
            position = sp.positions.get(plan.security)
            if position is None:
                position = Position(security=plan.security)
                sp.positions[plan.security] = position
            position.update_position(amount, fill_price)
            position.update_price(plan.last_price or fill_price)
            sp.available_cash = max(0.0, float(sp.available_cash or 0.0) - amount * fill_price)
            sp.transferable_cash = min(float(sp.transferable_cash or 0.0), sp.available_cash)
            action = "买入"
        else:
            position = sp.positions.get(plan.security)
            if position is None:
                return False
            sell_amount = min(amount, int(position.total_amount or 0))
            if sell_amount <= 0:
                return False
            position.update_position(-sell_amount, fill_price)
            sp.available_cash = float(sp.available_cash or 0.0) + sell_amount * fill_price
            sp.transferable_cash = float(sp.transferable_cash or 0.0) + sell_amount * fill_price
            if position.total_amount <= 0:
                sp.positions.pop(plan.security, None)
            else:
                position.update_price(plan.last_price or fill_price)
            action = "卖出"

        backing = self._portfolio_backing()
        sp.update_value()
        backing.update_value()
        log.info(
            "虚拟子账户[%s]已更新: %s %s %d股 @ %.4f",
            plan.pindex,
            action,
            plan.security,
            amount,
            fill_price,
        )
        return True

    # ------------------------------------------------------------------
    # 券商管理
    # ------------------------------------------------------------------

    def _create_broker(self) -> BrokerBase:
        if self._broker_factory:
            return self._broker_factory()

        cfg = get_broker_config()
        name = (self.broker_name or cfg.get('default') or 'simulator').lower()

        if name == 'qmt':
            qcfg = cfg.get('qmt') or {}
            account_id = qcfg.get('account_id')
            if not account_id:
                raise RuntimeError("缺少 QMT_ACCOUNT_ID，请在 .env.live 中配置")
            return QmtBroker(
                account_id=account_id,
                account_type=qcfg.get('account_type', 'stock'),
                data_path=qcfg.get('data_path'),
                session_id=qcfg.get('session_id'),
                auto_subscribe=qcfg.get('auto_subscribe'),
            )
        if name == 'qmt-remote':
            rcfg = cfg.get('qmt-remote') or {}
            return RemoteQmtBroker(
                account_id=rcfg.get('account_id') or rcfg.get('account_key') or 'remote',
                account_type=rcfg.get('account_type', 'stock'),
                config=rcfg,
            )
        if name == 'simulator':
            scfg = cfg.get('simulator') or {}
            return SimulatorBroker(
                account_id=scfg.get('account_id', 'simulator'),
                account_type=scfg.get('account_type', 'stock'),
                initial_cash=scfg.get('initial_cash', 1_000_000),
            )
        raise ValueError(f"未知券商类型: {name}")

    # ------------------------------------------------------------------
    # Tick 订阅
    # ------------------------------------------------------------------

    def register_tick_subscription(self, symbols: Sequence[str], markets: Sequence[str]) -> None:
        if not symbols and not markets:
            return
        limit = max(1, self.config.tick_subscription_limit)
        if len(self._tick_symbols.union(symbols)) > limit:
            raise ValueError(f"tick 订阅超限：最多 {limit} 个，当前 {len(self._tick_symbols)} 个")

        self._tick_subscription_updated = True
        self._tick_symbols.update(symbols)
        self._tick_markets.update(markets)
        persist_subscription_state(self._tick_symbols, self._tick_markets)

        self._sync_provider_subscription()
        log.info(
            "已登记 tick 订阅: symbols=%s markets=%s",
            list(self._tick_symbols),
            list(self._tick_markets),
        )

    def unregister_tick_subscription(self, symbols: Sequence[str], markets: Sequence[str]) -> None:
        self._tick_subscription_updated = True
        for sym in symbols:
            self._tick_symbols.discard(sym)
        for mk in markets:
            self._tick_markets.discard(mk)
        persist_subscription_state(self._tick_symbols, self._tick_markets)
        self._sync_provider_subscription(unsubscribe=True, symbols=list(symbols), markets=list(markets))

    def unsubscribe_all_ticks(self) -> None:
        self._tick_subscription_updated = True
        self._tick_symbols.clear()
        self._tick_markets.clear()
        persist_subscription_state(self._tick_symbols, self._tick_markets)
        self._sync_provider_subscription(unsubscribe=True, symbols=None, markets=None)

    def get_current_tick_snapshot(self, symbol: str) -> Optional[Dict[str, Any]]:
        if symbol in self._latest_ticks:
            return self._latest_ticks[symbol]
        tick = self._fetch_tick_snapshot(symbol)
        if tick:
            self._latest_ticks[symbol] = tick
        return tick

    def _fetch_tick_snapshot(self, symbol: str) -> Optional[Dict[str, Any]]:
        try:
            if self.broker and hasattr(self.broker, "get_current_tick"):
                tick = self.broker.get_current_tick(symbol)  # type: ignore[attr-defined]
                if tick:
                    return tick
        except Exception:
            return None
        try:
            provider = get_data_provider()
            if provider and hasattr(provider, "get_current_tick"):
                return provider.get_current_tick(symbol)  # type: ignore[attr-defined]
        except Exception:
            return None
        return None

    def _sync_provider_subscription(
        self,
        initial: bool = False,
        unsubscribe: bool = False,
        symbols: Optional[List[str]] = None,
        markets: Optional[List[str]] = None,
    ) -> None:
        """
        将当前订阅状态同步给数据提供者。
        """
        try:
            provider = get_data_provider()
            if not provider:
                return
            if unsubscribe:
                provider.unsubscribe_ticks(symbols)  # type: ignore[attr-defined]
                if markets:
                    provider.unsubscribe_markets(markets)  # type: ignore[attr-defined]
                return
            # subscribe
            if self.handle_tick_func and hasattr(provider, "set_tick_callback"):
                provider.set_tick_callback(self._provider_tick_callback)  # type: ignore[attr-defined]
                self._provider_tick_callback_bound = True
            if self._tick_symbols:
                provider.subscribe_ticks(list(self._tick_symbols))  # type: ignore[attr-defined]
            if self._tick_markets:
                provider.subscribe_markets(list(self._tick_markets))  # type: ignore[attr-defined]
            if initial and (self._tick_symbols or self._tick_markets):
                log.info(
                    "已向数据源同步历史 tick 订阅: symbols=%s markets=%s",
                    list(self._tick_symbols),
                    list(self._tick_markets),
                )
        except Exception as exc:
            log.warning("同步数据源 tick 订阅失败", exc_info=True)

    def _provider_tick_callback(self, data: Any) -> None:
        """
        数据源推送 tick 时的直通回调：不拆分、不加工，直接转发给策略的 handle_tick。
        """
        if not self.handle_tick_func or not self._loop:
            return
        try:
            asyncio.run_coroutine_threadsafe(self._call_hook(self.handle_tick_func, data), self._loop)  # type: ignore[arg-type]
        except Exception:
            pass
    async def _tick_loop(self) -> None:
        if not self.config.tick_sync_enabled:
            return
        interval = max(1, self.config.tick_sync_interval)
        assert self._loop is not None
        while not self._stop_event.is_set():
            # provider 已绑定 tick 回调则不再轮询，避免重复采样或回落到精简快照
            if self._provider_tick_callback_bound:
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
                except asyncio.TimeoutError:
                    continue
                continue

            if self._tick_symbols:
                for sym in list(self._tick_symbols):
                    try:
                        tick = await self._run_blocking(self._fetch_tick_snapshot, sym)
                    except Exception:
                        tick = None
                    if tick:
                        self._latest_ticks[sym] = tick
                        await self._call_hook(self.handle_tick_func, tick)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
            except asyncio.TimeoutError:
                continue

    # ------------------------------------------------------------------
    # 后台任务
    # ------------------------------------------------------------------

    def _start_background_jobs(self) -> None:
        assert self._loop is not None
        if self.config.account_sync_enabled and self.broker and self.broker.supports_account_sync():
            self._background_tasks.append(self._loop.create_task(
                self._periodic_task(
                    "account-sync",
                    self.config.account_sync_interval,
                    self._account_sync_step,
                )
            ))
        if self.config.order_sync_enabled and self.broker and self.broker.supports_orders_sync():
            self._background_tasks.append(self._loop.create_task(
                self._periodic_task(
                    "order-sync",
                    self.config.order_sync_interval,
                    self._order_sync_step,
                )
            ))
        if self.config.risk_check_enabled:
            self._background_tasks.append(self._loop.create_task(
                self._periodic_task(
                    "risk",
                    self.config.risk_check_interval,
                    self._risk_step,
                )
            ))
        if self.config.broker_heartbeat_interval > 0 and self.broker:
            self._background_tasks.append(self._loop.create_task(
                self._periodic_task(
                    "heartbeat",
                    self.config.broker_heartbeat_interval,
                    self._heartbeat_step,
                )
            ))
        # Tick 轮询
        self._background_tasks.append(self._loop.create_task(self._tick_loop()))

    async def _periodic_task(self, name: str, interval: int, coro_func: Callable[[], Awaitable[None]]) -> None:
        if interval <= 0:
            return
        assert self._loop is not None and self._stop_event is not None
        while not self._stop_event.is_set():
            try:
                await coro_func()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning(f"后台任务 {name} 执行失败: {exc}")
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
            except asyncio.TimeoutError:
                continue

    async def _account_sync_step(self) -> None:
        if not self.broker or not self.broker.supports_account_sync():
            return
        assert self._loop is not None
        query_id = next(self._account_query_ids)
        try:
            snapshot = await self._run_blocking(self.broker.sync_account)
        except Exception as exc:
            log.warning(f"账户同步失败，准备检查券商连接: {exc}")
            await self._reconnect_broker(f"account-sync failed: {exc}")
            return
        if snapshot:
            try:
                if self._apply_account_snapshot(snapshot, query_id=query_id):
                    self._last_account_refresh = datetime.now()
            except Exception as exc:
                log.warning(f"账户同步数据解析失败: {exc}")

    async def _order_sync_step(self, *, on_startup: bool = False) -> None:
        if not self.broker or not self.broker.supports_orders_sync():
            return
        assert self._loop is not None
        now = datetime.now()
        recovering = {
            key for key, pending in self._pending_virtual_orders.items()
            if isinstance(pending, _PendingVirtualOrder)
            and (pending.restored or pending.created_at.date() < now.date())
            and str(pending.order.order_id) in self._execution.orders
        }
        try:
            getter = getattr(self.broker, "get_orders", None)
            if recovering and callable(getter) and getattr(getter, "__func__", None) is not BrokerBase.get_orders:
                # The usual strategy query tolerates failures by returning an empty list.
                broker_orders = await self._run_blocking(lambda: getter(from_broker=True))
                if not isinstance(broker_orders, list) or any(
                    not isinstance(item, dict) or not (broker_id(item) or item.get("order_remark"))
                    for item in broker_orders
                ):
                    raise ValueError("券商委托全量快照不完整")
            else:
                recovering.clear()
                broker_orders = await self._run_blocking(self._sync_orders_from_broker)
            if broker_orders:
                self._apply_order_snapshots(broker_orders)
        except Exception as exc:
            if recovering:
                log.warning("恢复待确认订单时查询券商委托失败，保留本地记录: %s", exc)
                return
            log.warning(f"订单同步失败，准备检查券商连接: {exc}")
            await self._reconnect_broker(f"order-sync failed: {exc}")
            return

        if not self._pending_virtual_orders:
            return

        dirty = False
        stale_removed = False
        missing = {}
        timeout_s = self._pending_order_timeout_seconds()
        visible_order_ids = self._extract_broker_order_ids(broker_orders)
        for order_id, pending_value in list(self._pending_virtual_orders.items()):
            pending = self._coerce_pending_virtual_order(order_id, pending_value)
            if pending is None:
                self._pending_virtual_orders.pop(order_id, None)
                continue
            order = pending.order
            plan = pending.plan
            row = self._execution.orders.get(str(order.order_id), {})
            previous_status = row.get("status")
            status_dict = None
            resolved_id = order_id
            if order_id in recovering:
                try:
                    status_dict = await self._recovered_order_status(row, broker_orders, now.date())
                except Exception as exc:
                    if self._should_log_pending_order_waiting(pending, now):
                        log.warning("恢复委托时查单失败，继续跟踪: order_id=%s, err=%s", order_id, exc)
                    continue
                if status_dict is None:
                    if self._should_log_pending_order_waiting(pending, now):
                        log.warning("券商委托标识或状态不完整，保留待确认记录: order_id=%s", order_id)
                    continue
                if not status_dict:
                    if (now - pending.created_at).total_seconds() >= timeout_s:
                        missing[order_id] = pending
                    continue
                resolved_id = broker_id(status_dict)
            elif order_id.startswith("unknown:"):
                matches = matching_records(row, broker_orders, now.date()) if row.get("remark") else []
                if not matches or len(matches) != 1 or not broker_id(matches[0]):
                    continue
                resolved_id = broker_id(matches[0])
            if resolved_id != order_id and resolved_id not in self._pending_virtual_orders:
                self._pending_virtual_orders.pop(order_id, None)
                self._pending_virtual_orders[resolved_id] = pending
                if self._broker_order_index.get(order_id) == order.order_id:
                    self._broker_order_index.pop(order_id)
                row["broker_id"] = resolved_id
                self._broker_order_index[resolved_id] = order.order_id
                order._broker_order_id = resolved_id
                order_id = resolved_id
                dirty = True
            elif resolved_id != order_id and status_dict is None:
                continue
            broker_visible = visible_order_ids is not None and order_id in visible_order_ids
            if broker_visible:
                pending.last_seen_in_broker_orders = now
            try:
                if status_dict is None:
                    status_dict = await self.broker.get_order_status(order_id)
                status_dict = status_dict or {}
            except Exception as exc:
                log.debug(f"同步待确认订单状态失败: order_id={order_id}, err={exc}")
                continue

            has_status_snapshot = bool(status_dict)
            if has_status_snapshot:
                status_text = self._status_to_text(status_dict.get("status", getattr(order, "status", "")))
                pending.last_status = status_text
                pending.last_status_at = now
            else:
                status_text = self._status_to_text(pending.last_status or getattr(order, "status", ""))
            if status_text:
                order.status = status_text
            fill_snapshot = status_dict if has_status_snapshot else {"status": status_text}
            log_waiting = self._should_log_pending_order_waiting(pending, now)
            if self._apply_virtual_order_fill(order, plan, fill_snapshot, log_waiting=log_waiting):
                dirty = True
                self._suppress_position_sync_until = datetime.now() + timedelta(seconds=30)
            if pending.restored and previous_status != row.get("status"):
                dirty = True
            ledger_row = self._execution.orders.get(str(order.order_id))
            terminal = ledger_row["terminal"] if ledger_row is not None else status_text in TERMINAL
            if terminal or status_text == OrderStatus.canceling.value:
                pending.reverted_open_since = None
                pending.cancel_revert_exhausted_logged = False
            elif has_status_snapshot:
                if status_text in {"open", "filling"}:
                    if self._get_cancel_request_state(order) == OrderStatus.canceling.value:
                        if pending.reverted_open_since is None:
                            pending.reverted_open_since = now
                            if not (pending.restored and pending.created_at.date() < now.date()):
                                log.warning(
                                    "已报待撤订单状态回退为 %s，持续观察 %.0fs 后将尝试补撤: order_id=%s, stock=%s",
                                    status_text,
                                    self._cancel_revert_retry_seconds(),
                                    order_id,
                                    plan.security,
                                )
                    else:
                        pending.reverted_open_since = None
                else:
                    pending.reverted_open_since = None
            if terminal:
                self._pending_virtual_orders.pop(order_id, None)
                dirty = True
            elif not on_startup and resolved_id == order_id and (now - pending.created_at).total_seconds() >= timeout_s:
                removed = await self._expire_pending_virtual_order(
                    order_id,
                    pending,
                    broker_visible=broker_visible,
                    has_status_snapshot=has_status_snapshot,
                    status_text=status_text,
                    elapsed_s=(now - pending.created_at).total_seconds(),
                )
                stale_removed = stale_removed or removed

        if missing:
            dirty = await self._reconcile_missing_orders(missing, now) or dirty

        if dirty or stale_removed:
            if not recovering and not self._pending_virtual_orders:
                self.refresh_account_snapshot(force=True)
            try:
                if recovering:
                    save_subportfolios(refresh_from_broker=False)
                else:
                    save_g()
            except Exception as exc:
                log.debug(f"订单同步后保存运行态失败: {exc}")

    async def _recovered_order_status(self, row, broker_orders, today):
        """Prefer the full broker book. Only a definite miss can enter position reconciliation."""
        matches = matching_records(row, broker_orders, today)
        if matches is None or len(matches) > 1:
            return None
        if matches:
            match = matches[0]
            return match if broker_id(match) and match.get("status") else None
        oid = row.get("broker_id")
        if not oid:
            return {}
        try:
            status = await self.broker.get_order_status(str(oid))
        except Exception as exc:
            if str(exc).strip().lower() == f"order not found: {oid}" or getattr(exc, "code", "") == "ORDER_NOT_FOUND":
                return {}
            raise
        if not isinstance(status, dict):
            raise ValueError("券商单笔查单回报不完整")
        if not status:
            return {}
        status = {"order_id": str(oid), **status}
        matches = matching_records(row, [status], today)
        if matches is None or (matches and not status.get("status")):
            return None
        return status if matches else {}

    async def _reconcile_missing_orders(self, missing, now):
        getter = getattr(self.broker, "get_trades", None)
        if (not self.broker.supports_account_sync() or not callable(getter)
                or getattr(getter, "__func__", None) is BrokerBase.get_trades):
            return False
        try:
            trades = await self._run_blocking(getter)
            if not isinstance(trades, list) or any(
                not isinstance(t, dict) or not (broker_id(t) or t.get("order_remark")) for t in trades
            ):
                raise ValueError("券商成交明细不完整")
            query_id = next(self._account_query_ids)
            account = await self._run_blocking(self.broker.sync_account)
            quantities = position_totals(account)
        except Exception as exc:
            if any(self._should_log_pending_order_waiting(p, now) for p in missing.values()):
                log.warning("核对缺失委托时未取得完整券商数据，保留本地记录: %s", exc)
            return False

        dirty = False
        removed = False
        with self._execution_lock:
            if query_id < self._last_applied_account_query:
                return False
            for oid, pending in missing.items():
                if self._pending_virtual_orders.get(oid) is not pending:
                    continue
                if self._active_order_submissions or (pending.last_status_at and pending.last_status_at >= now):
                    continue
                order = pending.order
                row = self._execution.orders[str(order.order_id)]
                fills = matching_records(row, trades, now.date())
                if fills is None:
                    continue
                if fills:
                    if len({broker_id(fill) for fill in fills if broker_id(fill)}) > 1:
                        continue
                    try:
                        fill = cumulative_trade_fill(fills)
                    except ValueError as exc:
                        log.warning("委托成交回报不一致，保留待确认记录: order_id=%s, err=%s", oid, exc)
                        continue
                    if not row["applied_amount"] <= fill["filled"] <= row["amount"]:
                        continue
                    fill["status"] = "filled" if fill["filled"] == row["amount"] else "filling"
                    dirty = self._apply_virtual_order_fill(order, pending.plan, fill, log_waiting=False) or dirty
                    if row["applied_amount"] != fill["filled"]:
                        continue
                if not row["terminal"]:
                    symbols = security_code_aliases(row["security"])
                    broker_qty = quantities.get(row["security"], 0)
                    local_qty = sum(
                        pos.total_amount for sp in self._portfolio_backing().subportfolios.values()
                        for s, pos in sp.positions.items() if s in symbols
                    )
                    opposite_pending = any(p.plan.security in symbols and p.plan.is_buy != row["is_buy"]
                                           for p in missing.values())
                    if (local_qty != broker_qty or opposite_pending or has_unresolved_freeze(account, row, now.date())
                            or row.get("accounting_error") or row["status"] == "settlement_pending"):
                        if self._should_log_pending_order_waiting(pending, now):
                            log.warning("缺失委托尚未核平: order_id=%s, stock=%s, 本地持仓=%s, 券商持仓=%s",
                                        oid, row["security"], local_qty, broker_qty)
                        continue
                    row["status_before_reconciliation"] = pending.last_status
                    row.update(status=OrderStatus.reconciled.value, terminal=True)
                    order.status = OrderStatus.reconciled
                row["reconciled_at"] = now.isoformat()
                self._pending_virtual_orders.pop(oid)
                order._broker_order_id = None
                if self._broker_order_index.get(oid) == order.order_id:
                    self._broker_order_index.pop(oid)
                removed = True
                log.info("已按券商成交和持仓清理本地待确认订单: order_id=%s, stock=%s, 累计成交=%d/%d",
                         oid, row["security"], row["applied_amount"], row["amount"])
        if removed:
            # Account reconciliation may save the portfolio. Release the ledger lock
            # before taking the runtime save lock, as in the regular account sync.
            self._apply_account_snapshot(account, query_id=query_id)
        return dirty or removed

    def _coerce_pending_virtual_order(
        self,
        order_id: str,
        pending_value: Any,
    ) -> Optional[_PendingVirtualOrder]:
        if isinstance(pending_value, _PendingVirtualOrder):
            return pending_value
        try:
            order, plan = pending_value
        except Exception:
            log.warning("无法解析待确认订单: order_id=%s, value=%r", order_id, pending_value)
            return None
        return _PendingVirtualOrder(order=order, plan=plan, created_at=datetime.now())

    def _status_to_text(self, raw_status: Any) -> str:
        if isinstance(raw_status, OrderStatus):
            return raw_status.value
        return str(raw_status or "").lower()

    def _config_value(self, name: str, default: Any) -> Any:
        if hasattr(self.config, name):
            value = getattr(self.config, name)
            if value is not None:
                return value
        if isinstance(self.config, dict):
            value = self.config.get(name)
            if value is not None:
                return value
        return default

    def _pending_order_timeout_seconds(self) -> float:
        default_s = max(60, int(getattr(self.config, "trade_max_wait_time", 16) or 16) * 3)
        try:
            value = float(self._config_value("pending_order_timeout", default_s))
        except Exception:
            value = float(default_s)
        return max(5.0, value)

    def _cancel_revert_retry_seconds(self) -> float:
        try:
            value = float(self._config_value("cancel_revert_retry_seconds", 120))
        except Exception:
            value = 120.0
        return max(1.0, value)

    def _cancel_revert_max_retries(self) -> int:
        try:
            value = int(self._config_value("cancel_revert_max_retries", 3))
        except Exception:
            value = 3
        return max(0, value)

    def _extract_broker_order_ids(self, orders_snapshot: Any) -> Optional[Set[str]]:
        if orders_snapshot is None:
            return None
        if isinstance(orders_snapshot, dict):
            nested = orders_snapshot.get("orders")
            if nested is None:
                nested = orders_snapshot.get("value")
            if isinstance(nested, (list, tuple)):
                items = list(nested)
            else:
                items = [orders_snapshot]
        else:
            try:
                items = list(orders_snapshot)
            except Exception:
                return None

        ids: Set[str] = set()
        id_keys = ("order_id", "orderId", "entrust_id", "entrust_no", "order_no", "order_sysid", "id")
        for item in items:
            oid = None
            if isinstance(item, dict):
                for key in id_keys:
                    if item.get(key):
                        oid = item.get(key)
                        break
            else:
                for key in id_keys:
                    if hasattr(item, key):
                        oid = getattr(item, key)
                        if oid:
                            break
            if oid:
                ids.add(str(oid))
        return ids

    def _should_log_pending_order_waiting(self, pending: _PendingVirtualOrder, now: datetime) -> bool:
        interval_s = max(30.0, float(self.config.order_sync_interval or 10) * 6)
        if pending.last_open_log_at is None:
            pending.last_open_log_at = now
            return True
        if (now - pending.last_open_log_at).total_seconds() >= interval_s:
            pending.last_open_log_at = now
            return True
        return False

    def _get_cancel_request_state(self, order: Order) -> Optional[str]:
        with self._execution_lock:
            row = self._execution.orders.get(str(order.order_id))
            state = row if row is not None else order.extra
            value = state.get("cancel_request_state")
            return str(value) if value is not None else None

    def _get_cancel_revert_retry_count(self, order: Order) -> int:
        with self._execution_lock:
            row = self._execution.orders.get(str(order.order_id))
            state = row if row is not None else order.extra
            try:
                return max(0, int(state.get("cancel_revert_retry_count") or 0))
            except Exception:
                return 0

    def _set_cancel_request_state(
        self,
        order: Order,
        new_state: Optional[str],
        *,
        allow_from_canceling: bool = False,
        increment_revert_retry: bool = False,
    ) -> bool:
        """Record a request before dispatch and retain broker-confirmed cancellation in progress."""
        with self._execution_lock:
            row = self._execution.orders.get(str(order.order_id))
            state = row if row is not None else order.extra
            current = state.get("cancel_request_state")
            if current == new_state:
                return False
            if current == OrderStatus.canceling.value and not allow_from_canceling:
                return False
            state["cancel_request_state"] = new_state
            if increment_revert_retry:
                state["cancel_revert_retry_count"] = max(0, int(state.get("cancel_revert_retry_count") or 0)) + 1
        if row is not None:
            # Checkpoint the current ledger even when the broker cannot refresh the account.
            save_subportfolios(refresh_from_broker=False)
        return True

    async def _expire_pending_virtual_order(
        self,
        order_id: str,
        pending: _PendingVirtualOrder,
        *,
        broker_visible: bool,
        has_status_snapshot: bool,
        status_text: str,
        elapsed_s: float,
    ) -> bool:
        if not self.broker or status_text in TERMINAL or status_text in {"canceling", "settlement_pending"}:
            return False
        now = datetime.now()
        if pending.last_cancel_at and (now - pending.last_cancel_at).total_seconds() < 30:
            return False
        retrying_revert = False
        retry_attempt = 0
        max_retries = 0
        reverted_for_s = 0.0
        cancel_state = self._get_cancel_request_state(pending.order)
        if cancel_state == OrderStatus.canceling.value:
            if (
                not has_status_snapshot
                or status_text not in {"open", "filling"}
                or pending.reverted_open_since is None
                or (pending.restored and pending.created_at.date() < now.date())
            ):
                return False
            revert_wait_s = self._cancel_revert_retry_seconds()
            reverted_for_s = (now - pending.reverted_open_since).total_seconds()
            if reverted_for_s < revert_wait_s:
                return False
            max_retries = self._cancel_revert_max_retries()
            retry_count = self._get_cancel_revert_retry_count(pending.order)
            if max_retries <= 0 or retry_count >= max_retries:
                if not pending.cancel_revert_exhausted_logged:
                    pending.cancel_revert_exhausted_logged = True
                    log.warning(
                        "已报待撤订单持续回退为 %s (%.1fs)，已达最大补撤次数(%d)，停止自动补撤，请人工检查券商柜台: order_id=%s, stock=%s",
                        status_text,
                        reverted_for_s,
                        max_retries,
                        order_id,
                        pending.plan.security,
                    )
                return False
            if not self._set_cancel_request_state(
                pending.order,
                "requested",
                allow_from_canceling=True,
                increment_revert_retry=True,
            ):
                return False
            retrying_revert = True
            retry_attempt = retry_count + 1
            pending.reverted_open_since = None
            pending.cancel_revert_exhausted_logged = False
        elif not self._set_cancel_request_state(pending.order, "requested"):
            return False
        pending.last_cancel_at = now
        try:
            accepted = await self.broker.cancel_order(order_id)
        except Exception as exc:
            log.warning("超时订单撤单结果未知，保留预算并继续查单: order_id=%s, err=%s", order_id, exc)
            return False

        try:
            snapshot = await self.broker.get_order_status(order_id) or {}
        except Exception as exc:
            log.warning("撤单后查单失败: order_id=%s, err=%s", order_id, exc)
            snapshot = {}
        broker_status = self._status_to_text(snapshot.get("status"))
        if broker_status in TERMINAL:
            self._apply_virtual_order_fill(pending.order, pending.plan, snapshot)
            row = self._execution.orders.get(str(pending.order.order_id))
            if row is None or row["terminal"]:
                pending.order.status = snapshot["status"]
                self._pending_virtual_orders.pop(order_id, None)
                return True
        elif broker_status == OrderStatus.canceling.value:
            self._set_cancel_request_state(pending.order, broker_status)
        elif accepted is False:
            if retrying_revert:
                self._set_cancel_request_state(pending.order, OrderStatus.canceling.value)
                log.warning(
                    "已报待撤回退订单第 %d/%d 次补撤未获受理，保留预算继续观察: order_id=%s",
                    retry_attempt,
                    max_retries,
                    order_id,
                )
                return False
            if self._set_cancel_request_state(pending.order, None):
                log.warning("超时订单撤单未获受理，保留预算等待重试: order_id=%s", order_id)
                return False
        if retrying_revert:
            log.warning(
                "已报待撤订单持续回退为 %s (%.1fs)，已发起第 %d/%d 次补撤，继续查询成交和终态: order_id=%s, stock=%s, status=%s",
                status_text,
                reverted_for_s,
                retry_attempt,
                max_retries,
                order_id,
                pending.plan.security,
                broker_status or status_text or "unknown",
            )
        else:
            log.info("超时订单已请求撤单，继续查询成交和终态: order_id=%s, stock=%s, status=%s, elapsed=%.1fs",
                     order_id, pending.plan.security, broker_status or status_text or "unknown", elapsed_s)
        return False

    async def _risk_step(self) -> None:
        if not self._risk:
            return
        try:
            summary = self._risk.get_status_summary()
            log.info(summary)
        except Exception:
            pass

    async def _heartbeat_step(self) -> None:
        if not self.broker:
            return
        assert self._loop is not None
        try:
            connected = self._broker_is_connected()
            if connected is False:
                await self._reconnect_broker("broker disconnected")
                return
        except Exception as exc:
            log.debug(f"检查券商连接状态失败: {exc}")
        try:
            await self._run_blocking(self.broker.heartbeat)
        except Exception as exc:
            log.warning(f"券商心跳异常，准备重连: {exc}")
            await self._reconnect_broker(f"heartbeat failed: {exc}")

    def _broker_is_connected(self) -> Optional[bool]:
        if not self.broker:
            return None
        is_connected = getattr(self.broker, "is_connected", None)
        if is_connected is None:
            return None
        if callable(is_connected):
            return bool(is_connected())
        return bool(is_connected)

    async def _reconnect_broker(self, reason: str) -> bool:
        if not self.broker:
            return False
        assert self._loop is not None
        if self._broker_reconnect_lock is None:
            self._broker_reconnect_lock = asyncio.Lock()

        async with self._broker_reconnect_lock:
            now = self._now()
            if self._last_broker_reconnect_at is not None:
                elapsed = (now - self._last_broker_reconnect_at).total_seconds()
                cooldown = max(1, min(10, int(self.config.broker_heartbeat_interval or 1)))
                if elapsed < cooldown:
                    log.debug("券商重连仍在冷却期: reason=%s elapsed=%.2fs", reason, elapsed)
                    return False
            self._last_broker_reconnect_at = now

            order_lock = self._order_lock
            if order_lock is not None:
                await order_lock.acquire()
            try:
                log.warning("开始重连券商: %s", reason)
                try:
                    await self._run_blocking(self.broker.cleanup)
                except Exception as exc:
                    log.debug(f"券商重连前清理失败: {exc}")

                await self._run_blocking(self.broker.connect)
                query_id = next(self._account_query_ids)
                summary = self._safe_account_info()
                positions = summary.get('positions') or []
                log.info(
                    "✅ 券商重连成功: broker=%s, account_id=%s, 可用资金=%s, 总资产=%s, 持仓数=%s",
                    self.broker.__class__.__name__,
                    summary.get('account_id') or getattr(self.broker, 'account_id', ''),
                    summary.get('available_cash'),
                    summary.get('total_value'),
                    len(positions),
                )
                if summary and self._apply_account_snapshot(summary, query_id=query_id):
                    self._last_account_refresh = datetime.now()
                self._sync_provider_subscription(initial=True)
                return True
            except Exception as exc:
                log.error(f"券商重连失败: {exc}", exc_info=True)
                return False
            finally:
                if order_lock is not None:
                    order_lock.release()

    # ------------------------------------------------------------------
    # 工具函数
    # ------------------------------------------------------------------

    def _restore_subportfolios(self) -> None:
        """券商连接后恢复子账户状态。

        受策略选项 ``use_subportfolio_snapshot`` 控制（默认 True）。
        策略可在 initialize() 中通过 set_option('use_subportfolio_snapshot', False) 关闭。

        A) 快照存在 & 选项为 True（断点恢复）：
           从 subportfolios.json 完整重建子账户结构，保留虚拟子账户归属与数量。
           恢复后会尽量用券商/行情实时价格刷新持仓价格与市值。

        B) 快照不存在（首次启动）：
           initialize() 已调用 set_subportfolios 创建结构，
           用券商真实总资产 starting_cash 按比例缩放现金。
        """
        from .models import SubPortfolio, Position

        settings = get_settings()
        use_snapshot = settings.options.get('use_subportfolio_snapshot', True)

        portfolio = self.context.portfolio
        backing = getattr(portfolio, 'backing', portfolio)

        snapshot = load_subportfolios()
        if use_snapshot and snapshot and 'subportfolios' in snapshot:
            saved_subs = snapshot['subportfolios']
            if len(saved_subs) <= 1:
                log.debug("子账户快照仅含 %d 个子账户，跳过恢复", len(saved_subs))
                self._subportfolios_restored = True
                return
            saved_at = snapshot.get('saved_at', '未知')
            log.info("从快照恢复子账户状态 (saved_at=%s)", saved_at)

            # 清除现有子账户，从 JSON 完整重建；随后只刷新价格/市值，不改变归属与数量。
            backing.subportfolios.clear()
            for idx_str, saved in saved_subs.items():
                idx = int(idx_str)
                sp = SubPortfolio(
                    type=saved.get('type', 'stock'),
                    available_cash=float(saved['available_cash']),
                    transferable_cash=float(saved.get('transferable_cash', saved['available_cash'])),
                    locked_cash=float(saved.get('locked_cash', 0.0)),
                    total_value=float(saved['total_value']),
                )
                excluded_positions = self._snapshot_excluded_positions(idx)
                skipped_excluded = 0
                for sec, pos_data in (saved.get('positions') or {}).items():
                    if self._is_snapshot_excluded_position(sec, excluded_positions):
                        skipped_excluded += 1
                        continue
                    total_amount = int(pos_data.get('total_amount', 0) or 0)
                    if total_amount <= 0:
                        continue
                    sp.positions[sec] = Position(
                        security=pos_data['security'],
                        total_amount=total_amount,
                        closeable_amount=int(pos_data.get('closeable_amount', total_amount)),
                        avg_cost=float(pos_data.get('avg_cost', 0.0)),
                        price=float(pos_data.get('price', 0.0)),
                        acc_avg_cost=float(pos_data.get('acc_avg_cost', pos_data.get('avg_cost', 0.0))),
                        value=float(pos_data.get('value', 0.0)),
                        side=pos_data.get('side', 'long'),
                    )
                if skipped_excluded:
                    sp.update_value()
                    log.info(
                        "  子账户[%s]: 跳过快照排除持仓 %d 只，恢复总值调整为 %.2f",
                        idx,
                        skipped_excluded,
                        sp.total_value,
                    )
                backing.subportfolios[idx] = sp
                log.info(
                    "  子账户[%s]: %d 只持仓, 现金 %.2f, 总值 %.2f",
                    idx, len(sp.positions), sp.available_cash, sp.total_value,
                )

            self._restore_execution_state(snapshot.get("execution_state"))
            broker_snapshot = None
            try:
                broker_snapshot = self.broker.sync_account() if self.broker and self.broker.supports_account_sync() else None
            except Exception as exc:
                log.debug(f"恢复子账户后获取券商快照失败: {exc}")

            self._recover_missing_subportfolio_positions(backing, broker_snapshot)
            self._refresh_subportfolio_prices(backing, snapshot=broker_snapshot)
            self._reconcile_subportfolio_cash(
                backing,
                self._to_float((broker_snapshot or {}).get("available_cash"), default=None) if broker_snapshot else None,
                snapshot=broker_snapshot,
            )
            backing.update_value()
            self._subportfolios_restored = True
            # 由 _bootstrap 在所有初始化钩子及恢复步骤结束后统一保存。
            return

        # 回退：首次启动（无快照），按比例分配券商真实资金
        subs = backing.subportfolios
        if len(subs) <= 1:
            self._subportfolios_restored = True
            return

        old_total = sum(sp.total_value for sp in subs.values())
        if old_total <= 0:
            self._subportfolios_restored = True
            return

        real_total = backing.starting_cash
        if real_total <= 0 or abs(real_total - old_total) < 0.01:
            self._subportfolios_restored = True
            return

        log.info(
            "首次启动，子账户按比例分配: 原始总额 %.2f → 券商实际 %.2f",
            old_total, real_total,
        )
        for idx, sp in subs.items():
            ratio = sp.total_value / old_total
            old_cash = sp.total_value
            new_cash = real_total * ratio
            sp.available_cash = new_cash
            sp.transferable_cash = new_cash
            sp.total_value = new_cash
            log.info(
                "  子账户[%s]: %.2f → %.2f (%.0f%%)",
                idx, old_cash, new_cash, ratio * 100,
            )
        self._subportfolios_restored = True

    def _snapshot_excluded_positions(self, pindex: Optional[int] = None) -> Set[str]:
        raw = get_settings().options.get("subportfolio_snapshot_excluded_positions") or {}
        excluded: Set[str] = set()
        if isinstance(raw, dict):
            keys: List[Any] = ["*"]
            if pindex is not None:
                keys.extend([pindex, str(pindex)])
            for key in keys:
                values = raw.get(key)
                if isinstance(values, (list, tuple, set)):
                    excluded.update(str(v) for v in values if v)
        elif isinstance(raw, (list, tuple, set)):
            excluded.update(str(v) for v in raw if v)
        return excluded

    @staticmethod
    def _is_snapshot_excluded_position(security: str, excluded: Set[str]) -> bool:
        return any(security == item or security.startswith(item) for item in excluded)

    def _broker_positions_from_snapshot(
        self,
        snapshot: Optional[Dict[str, Any]],
        pindex: Optional[int] = None,
    ) -> Dict[str, Position]:
        excluded = self._snapshot_excluded_positions(pindex)
        positions: Dict[str, Position] = {}
        for item in (snapshot or {}).get("positions") or []:
            security = item.get("security")
            if not security:
                continue
            if self._is_snapshot_excluded_position(security, excluded):
                continue
            amount = int(item.get("amount", item.get("total_amount", 0)) or 0)
            if amount <= 0:
                continue
            price = self._position_snapshot_price(item, amount=amount)
            market_value = self._to_float(item.get("market_value"), default=0.0)
            positions[security] = Position(
                security=security,
                total_amount=amount,
                closeable_amount=int(item.get("closeable_amount", amount)),
                avg_cost=self._to_float(item.get("avg_cost"), default=0.0),
                price=price,
                value=market_value if market_value > 0 else amount * price,
            )
        return positions

    def _virtual_position_amount(self, backing: Portfolio) -> int:
        amount = 0
        for sp in (getattr(backing, "subportfolios", {}) or {}).values():
            for pos in (getattr(sp, "positions", {}) or {}).values():
                amount += int(getattr(pos, "total_amount", 0) or 0)
        return amount

    def _select_subportfolio_for_position_recovery(self, backing: Portfolio) -> Optional[int]:
        subs = getattr(backing, "subportfolios", {}) or {}
        if not subs:
            return None
        ratios = self._subportfolio_cash_sync_ratios(backing)
        if ratios:
            return max(ratios, key=ratios.get)
        return max(
            subs,
            key=lambda idx: (
                float(getattr(subs[idx], "total_value", 0.0) or 0.0),
                float(getattr(subs[idx], "available_cash", 0.0) or 0.0),
            ),
        )

    @_execution_locked
    def _recover_missing_subportfolio_positions(
        self,
        backing: Portfolio,
        snapshot: Optional[Dict[str, Any]],
    ) -> bool:
        if self._execution.pending() or self._execution.cash_pending or self._virtual_position_amount(backing) > 0:
            return False

        idx = self._select_subportfolio_for_position_recovery(backing)
        if idx is None:
            return False
        broker_positions = self._broker_positions_from_snapshot(snapshot, pindex=idx)
        if not broker_positions:
            return False
        sp = (getattr(backing, "subportfolios", {}) or {}).get(idx)
        if sp is None:
            return False

        sp.positions = broker_positions
        sp.update_value()
        log.warning(
            "子账户快照无持仓但券商账户有 %d 只持仓，已临时恢复到子账户[%s]。请确认虚拟子账户归属是否符合预期。",
            len(broker_positions),
            idx,
        )
        return True

    def _position_owner_indices(self, backing: Portfolio, security: str) -> List[int]:
        owners: List[int] = []
        for idx, sp in (getattr(backing, "subportfolios", {}) or {}).items():
            if self._is_snapshot_excluded_position(security, self._snapshot_excluded_positions(idx)):
                continue
            pos = (getattr(sp, "positions", {}) or {}).get(security)
            if pos is not None and int(getattr(pos, "total_amount", 0) or 0) > 0:
                owners.append(idx)
        return owners

    def _is_snapshot_excluded_for_any_subportfolio(self, backing: Portfolio, security: str) -> bool:
        for idx in (getattr(backing, "subportfolios", {}) or {}).keys():
            if self._is_snapshot_excluded_position(security, self._snapshot_excluded_positions(idx)):
                return True
        return self._is_snapshot_excluded_position(security, self._snapshot_excluded_positions(None))

    def _select_subportfolio_for_broker_only_position(
        self,
        backing: Portfolio,
        security: str,
    ) -> Optional[int]:
        ratios = self._subportfolio_cash_sync_ratios(backing)
        candidates = [
            idx
            for idx, ratio in ratios.items()
            if ratio > 0 and not self._is_snapshot_excluded_position(security, self._snapshot_excluded_positions(idx))
        ]
        if len(candidates) == 1:
            return candidates[0]
        if self._virtual_position_amount(backing) <= 0:
            idx = self._select_subportfolio_for_position_recovery(backing)
            if idx is not None and not self._is_snapshot_excluded_position(
                security,
                self._snapshot_excluded_positions(idx),
            ):
                return idx
        return None

    @_execution_locked
    def _sync_subportfolio_positions_from_broker_snapshot(
        self,
        backing: Portfolio,
        snapshot: Optional[Dict[str, Any]],
        force_log: bool = False,
        log_broker_only_recovery: bool = False,
    ) -> bool:
        """Synchronize virtual subportfolio quantities when broker ownership is unambiguous."""
        if self._suppress_position_sync_until and datetime.now() < self._suppress_position_sync_until:
            log.debug("刚完成虚拟成交更新，跳过本轮多子账户持仓同步")
            return False
        if snapshot is None or "positions" not in snapshot:
            return False
        subs = getattr(backing, "subportfolios", {}) or {}
        if len(subs) <= 1:
            return False
        broker_positions = {
            security: pos
            for security, pos in self._broker_positions_from_snapshot(snapshot).items()
            if not self._is_snapshot_excluded_for_any_subportfolio(backing, security)
        }

        changed = False
        for security, broker_pos in broker_positions.items():
            if self._execution_position_protected(security):
                continue
            owners = self._position_owner_indices(backing, security)
            if len(owners) == 1:
                sp = subs.get(owners[0])
                pos = (getattr(sp, "positions", {}) or {}).get(security) if sp is not None else None
                if sp is None or pos is None:
                    continue
                _, _, pos_changed = self._apply_broker_position_to_virtual(pos, broker_pos)
                if pos_changed:
                    changed = True
                sp.update_value()
                continue
            if len(owners) > 1:
                continue

            idx = self._select_subportfolio_for_broker_only_position(backing, security)
            sp = subs.get(idx) if idx is not None else None
            if sp is None:
                continue
            sp.positions[security] = Position(
                security=security,
                total_amount=int(broker_pos.total_amount or 0),
                closeable_amount=max(0, min(int(broker_pos.closeable_amount or 0), int(broker_pos.total_amount or 0))),
                avg_cost=float(broker_pos.avg_cost or 0.0),
                price=float(broker_pos.price or 0.0),
                acc_avg_cost=float(broker_pos.acc_avg_cost or broker_pos.avg_cost or 0.0),
                value=float(broker_pos.value or 0.0),
                side=getattr(broker_pos, "side", "long"),
            )
            sp.update_value()
            changed = True
            if log_broker_only_recovery:
                log.warning("券商持仓未在子账户快照中找到，已恢复到子账户[%s]: %s", idx, security)

        virtual_securities = set()
        for sp in subs.values():
            virtual_securities.update((getattr(sp, "positions", {}) or {}).keys())
        for security in sorted(virtual_securities - set(broker_positions.keys())):
            if self._execution_position_protected(security):
                continue
            if self._is_snapshot_excluded_for_any_subportfolio(backing, security):
                continue
            owners = self._position_owner_indices(backing, security)
            if len(owners) != 1:
                continue
            idx = owners[0]
            sp = subs.get(idx)
            if sp is None:
                continue
            sp.positions.pop(security, None)
            sp.update_value()
            changed = True
            log.warning("券商账户已无该持仓，已从子账户[%s]快照移除: %s", idx, security)

        if changed:
            backing.update_value()
        return changed

    def _execution_position_protected(self, security: str) -> bool:
        return security in self._execution.expected_positions or any(
            row["security"] == security for row in self._execution.pending())

    @_execution_locked
    def _refresh_subportfolio_prices(
        self,
        backing: Portfolio,
        snapshot: Optional[Dict[str, Any]] = None,
        force_log: bool = False,
    ) -> bool:
        """Refresh virtual positions with live broker cost/price without changing ownership."""
        price_map: Dict[str, float] = {}
        avg_cost_map: Dict[str, float] = {}

        if snapshot is None:
            try:
                snapshot = self.broker.sync_account() if self.broker and self.broker.supports_account_sync() else None
            except Exception as exc:
                log.debug(f"刷新子账户持仓信息时获取券商快照失败: {exc}")
                snapshot = None

        for item in (snapshot or {}).get("positions") or []:
            security = item.get("security")
            if not security:
                continue
            avg_cost = self._to_float(item.get("avg_cost"), default=0.0)
            if avg_cost > 0:
                avg_cost_map[security] = avg_cost
            amount = int(item.get("amount", item.get("total_amount", 0)) or 0)
            price = self._position_snapshot_price(item, amount=amount)
            if price > 0:
                price_map[security] = price

        securities: Set[str] = set()
        for sp in (getattr(backing, "subportfolios", {}) or {}).values():
            securities.update((getattr(sp, "positions", {}) or {}).keys())

        for security in securities:
            if security in price_map:
                continue
            tick = self._fetch_tick_snapshot(security)
            if not tick:
                continue
            price = self._to_float(
                tick.get("last_price")
                or tick.get("lastPrice")
                or tick.get("price")
                or tick.get("last"),
                default=0.0,
            )
            if price > 0:
                price_map[security] = price

        if not price_map and not avg_cost_map:
            return False

        refreshed = 0
        for sp in (getattr(backing, "subportfolios", {}) or {}).values():
            for security, pos in (getattr(sp, "positions", {}) or {}).items():
                changed = False
                avg_cost = avg_cost_map.get(security)
                if avg_cost is not None and avg_cost > 0:
                    pos.avg_cost = avg_cost
                    pos.acc_avg_cost = avg_cost
                    changed = True
                price = price_map.get(security)
                if price is not None and price > 0:
                    pos.update_price(price)
                    changed = True
                if changed:
                    refreshed += 1

        return refreshed > 0

    def _refresh_subportfolio_snapshot_for_save(self, force_log: bool = False) -> bool:
        """Refresh subportfolio prices and broker cash before save_g writes JSON."""
        if not self._subportfolios_restored:
            log.debug("子账户尚未完成恢复，跳过保存前刷新")
            return "skip_save"

        backing = self._portfolio
        snapshot = None
        query_id = next(self._account_query_ids)
        if self.broker and self.broker.supports_account_sync():
            if self._broker_is_connected() is False:
                log.debug("券商连接不可用，保留上次子账户快照")
                return "skip_save"
            try:
                snapshot = self.broker.sync_account()
            except Exception as exc:
                log.debug(f"保存子账户快照前同步券商账户失败: {exc}")
                return "skip_save"
            if not snapshot:
                log.warning("保存前券商账户快照为空，保留上次子账户快照")
                return "skip_save"

        with self._execution_lock:
            if snapshot and not self._accept_account_query(query_id):
                return False
            recovered = self._recover_missing_subportfolio_positions(backing, snapshot)
            synced_positions = self._sync_subportfolio_positions_from_broker_snapshot(
                backing, snapshot=snapshot, force_log=force_log, log_broker_only_recovery=True,
            )
            refreshed = self._refresh_subportfolio_prices(backing, snapshot=snapshot, force_log=force_log)
            cash_reconciled = self._reconcile_subportfolio_cash(
                backing, self._to_float((snapshot or {}).get("available_cash"), default=None), snapshot=snapshot,
            )
            if recovered or synced_positions or refreshed or cash_reconciled:
                backing.update_value()
            return recovered or synced_positions or refreshed or cash_reconciled

    def _init_broker(self) -> None:
        self._ensure_broker_created()
        assert self.broker is not None
        self.broker.connect()
        query_id = next(self._account_query_ids)
        summary = self._safe_account_info()
        if self.broker.supports_account_sync() and not summary:
            raise RuntimeError("券商首次账户同步失败，停止初始化")
        positions = summary.get('positions') or []
        log.info(
            "✅ 券商 %s 连接成功: account_id=%s, type=%s, 可用资金=%s, 总资产=%s, 持仓数=%s",
            self.broker.__class__.__name__,
            summary.get('account_id') or getattr(self.broker, 'account_id', ''),
            summary.get('account_type') or getattr(self.broker, 'account_type', ''),
            summary.get('available_cash'),
            summary.get('total_value'),
            len(positions),
        )
        self._log_account_positions(summary)
        if summary:
            self._apply_account_snapshot(summary, query_id=query_id)

    def _ensure_broker_created(self) -> None:
        if self.broker is None:
            self.broker = self._create_broker()

    def _acquire_live_locks(self) -> None:
        if self._runtime_lock and self._instance_lock:
            return
        self._ensure_broker_created()
        assert self.broker is not None

        metadata = self._build_live_lock_metadata()
        runtime_dir = Path(self.config.runtime_dir).expanduser().resolve()
        runtime_lock = ManagedLiveLock(
            lock_path=runtime_dir / ".live.lock",
            metadata_path=runtime_dir / ".live.lock.json",
            metadata=dict(metadata, lock_kind="runtime_dir"),
            busy_message=f"实盘启动被拒绝：RUNTIME_DIR 已被其他 live 实例占用 ({runtime_dir})",
        )
        runtime_lock.acquire()
        try:
            instance_key = self._build_instance_lock_key(metadata)
            instance_dir = get_live_lock_dir()
            instance_lock = ManagedLiveLock(
                lock_path=instance_dir / f"{instance_key}.lock",
                metadata_path=instance_dir / f"{instance_key}.json",
                metadata=dict(metadata, lock_kind="logical_instance", instance_key=instance_key),
                busy_message="实盘启动被拒绝：检测到同机同策略同账号的重复 live 实例",
            )
            instance_lock.acquire()
        except Exception:
            runtime_lock.release()
            raise

        self._runtime_lock = runtime_lock
        self._instance_lock = instance_lock

    def _release_live_locks(self) -> None:
        if self._instance_lock:
            self._instance_lock.release()
            self._instance_lock = None
        if self._runtime_lock:
            self._runtime_lock.release()
            self._runtime_lock = None

    def _build_live_lock_metadata(self) -> Dict[str, Any]:
        assert self.broker is not None
        broker = self.broker
        broker_type = broker.__class__.__name__
        account_identity, account_parts = self._resolve_account_identity(broker)
        return build_lock_metadata(
            strategy_name=self.config.strategy_name or self.strategy_path.stem,
            strategy_path=str(self.strategy_path.resolve()),
            runtime_dir=str(Path(self.config.runtime_dir).expanduser().resolve()),
            broker_type=broker_type,
            broker_name=self.broker_name or broker_type,
            account_identity=account_identity,
            account_id=account_parts.get("account_id"),
            account_key=account_parts.get("account_key"),
            sub_account_id=account_parts.get("sub_account_id"),
        )

    def _resolve_account_identity(self, broker: BrokerBase) -> Tuple[str, Dict[str, str]]:
        def _text(value: Any) -> str:
            if value is None:
                return ""
            return str(value).strip()

        raw_parts = {
            "account_id": _text(getattr(broker, "account_id", "")),
            "account_key": _text(getattr(broker, "account_key", "")),
            "sub_account_id": _text(getattr(broker, "sub_account_id", "")),
        }
        cfg = getattr(broker, "config", None)
        if cfg:
            raw_parts["account_key"] = raw_parts["account_key"] or _text(getattr(cfg, "account_key", None))
            raw_parts["sub_account_id"] = raw_parts["sub_account_id"] or _text(
                getattr(cfg, "sub_account_id", None)
            )
            raw_parts["account_id"] = raw_parts["account_id"] or _text(getattr(cfg, "account_id", None))

        parts = {key: value for key, value in raw_parts.items() if value}
        ordered: List[str] = []
        if parts.get("account_key"):
            ordered.append(f"account_key={parts['account_key']}")
        if parts.get("sub_account_id"):
            ordered.append(f"sub_account_id={parts['sub_account_id']}")
        if parts.get("account_id"):
            ordered.append(f"account_id={parts['account_id']}")
        if not ordered:
            ordered.append(f"account_id=unknown:{broker.__class__.__name__}")
        return "|".join(ordered), parts

    def _build_instance_lock_key(self, metadata: Dict[str, Any]) -> str:
        key = "|".join(
            [
                metadata.get("host", ""),
                os.path.normcase(str(self.strategy_path.resolve())),
                metadata.get("broker_type", ""),
                metadata.get("account_identity", ""),
            ]
        )
        digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
        return f"live-instance-{digest}"

    @staticmethod
    def _task_meta_key(
        module: Optional[str],
        func_name: Optional[str],
        schedule_type: Optional[str],
        time_expr: Any,
        weekday: Any,
        monthday: Any,
    ) -> Tuple[Any, ...]:
        return (
            module or '',
            func_name or '',
            schedule_type or '',
            str(time_expr) if time_expr is not None else '',
            None if weekday is None else int(weekday),
            None if monthday is None else int(monthday),
        )

    def _dedupe_scheduler_tasks(self) -> None:
        tasks = list(get_tasks())
        if not tasks:
            return
        seen = set()
        unique: List[Any] = []
        for task in tasks:
            module = getattr(task.func, '__module__', None)
            name = getattr(task.func, '__name__', None)
            key = self._task_meta_key(
                module,
                name,
                task.schedule_type.value,
                task.time,
                task.weekday,
                task.monthday,
            )
            if key in seen:
                continue
            seen.add(key)
            unique.append(task)
        if len(unique) == len(tasks):
            return
        sync_scheduler._tasks = unique  # type: ignore[attr-defined]

    def _resolve_hook_args(self, func: Callable, extra_args: Tuple[Any, ...]) -> Tuple[Any, ...]:
        base_args: Tuple[Any, ...] = (self.context, *extra_args)
        try:
            sig = inspect.signature(func)
        except (ValueError, TypeError):
            return base_args

        params = list(sig.parameters.values())
        if not params:
            return ()
        if any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in params):
            return base_args

        positional = [
            p
            for p in params
            if p.kind in (
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
            )
        ]
        max_args = len(positional)
        if max_args <= 0:
            return ()
        if max_args >= len(base_args):
            return base_args
        return base_args[:max_args]

    async def _run_blocking(self, func: Callable, *args) -> Any:
        """取消协程时等待同步调用结束，避免关闭连接后线程仍继续查询。"""
        assert self._loop is not None
        future = self._loop.run_in_executor(None, func, *args)
        try:
            return await asyncio.shield(future)
        except asyncio.CancelledError:
            # asyncio.run 的退出取消与 _shutdown 的任务取消可能先后到达。
            # 重复取消也不能把 executor 的 Future 取消掉：线程并不会随之停止。
            while True:
                try:
                    await asyncio.shield(future)
                    break
                except asyncio.CancelledError:
                    if future.done():
                        break
                except Exception as exc:
                    log.debug(f"等待已取消任务的同步调用结束时发生异常: {exc}")
                    break
            raise

    async def _call_hook(self, func: Optional[Callable], *extra_args) -> None:
        if not func:
            return
        args = self._resolve_hook_args(func, extra_args)
        if asyncio.iscoroutinefunction(func):
            await func(*args)
        else:
            assert self._loop is not None
            await self._run_blocking(func, *args)

    async def _call_broker_lifecycle_hook(self, hook_name: str) -> None:
        if not self.broker:
            return
        hook = getattr(self.broker, hook_name, None)
        if not callable(hook):
            return
        try:
            if asyncio.iscoroutinefunction(hook):
                await hook()
            else:
                assert self._loop is not None
                await self._run_blocking(hook)
        except Exception as exc:
            log.warning(f"broker 生命周期钩子 {hook_name} 执行失败: {exc}")

    def _migrate_scheduler_tasks(self) -> None:
        from .scheduler import get_tasks

        tasks = get_tasks()
        if not tasks or not self.async_scheduler:
            return
        for task in tasks:
            strategy = OverlapStrategy.SKIP
            if task.schedule_type.value == 'daily':
                self.async_scheduler.run_daily(task.func, task.time, strategy)
            elif task.schedule_type.value == 'weekly':
                self.async_scheduler.run_weekly(
                    task.func,
                    task.weekday,
                    task.time,
                    task.reference_security,
                    task.force,
                    strategy,
                )
            elif task.schedule_type.value == 'monthly':
                self.async_scheduler.run_monthly(
                    task.func,
                    task.monthday,
                    task.time,
                    task.reference_security,
                    task.force,
                    strategy,
                )

    def _snapshot_strategy_metadata(self, strategy_hash: Optional[str]) -> None:
        try:
            metadata = {
                "version": 1,
                "strategy_hash": strategy_hash,
                "settings": self._collect_settings_snapshot(),
                "tasks": self._collect_scheduler_tasks_snapshot(),
            }
            if self._strategy_start_date:
                metadata["strategy_start_date"] = self._strategy_start_date.isoformat()
            persist_strategy_metadata(metadata)
        except Exception as exc:
            log.debug(f"策略元数据快照失败: {exc}")

    def _persist_strategy_start_date(self) -> None:
        if not self._strategy_start_date:
            return
        try:
            metadata = load_strategy_metadata()
            if not metadata or metadata.get('version') != 1:
                return
            if metadata.get('strategy_start_date') == self._strategy_start_date.isoformat():
                return
            metadata = dict(metadata)
            metadata['strategy_start_date'] = self._strategy_start_date.isoformat()
            persist_strategy_metadata(metadata)
        except Exception as exc:
            log.debug(f"策略起始日写入失败: {exc}")

    def _apply_market_period_override(self) -> None:
        expr = (self.config.scheduler_market_periods or "").strip()
        if not expr:
            return
        try:
            periods = parse_market_periods_string(expr)
            set_option('market_period', [(start, end) for start, end in periods])
            log.info("⚙️  已应用自定义交易时段: %s", expr)
        except Exception as exc:
            log.warning("环境变量 SCHEDULER_MARKET_PERIODS 解析失败(%s): %s", expr, exc)

    def _collect_settings_snapshot(self) -> Dict[str, Any]:
        snapshot: Dict[str, Any] = {}
        settings = get_settings()
        snapshot['benchmark'] = settings.benchmark
        options = self._serialize_options(settings.options or {})
        if isinstance(options.get('market_period'), (list, tuple)):
            options['market_period'] = self._serialize_market_periods(options['market_period'])
        snapshot['options'] = options
        order_cost_snapshot: Dict[str, Dict[str, Any]] = {}
        order_cost_override_snapshot: Dict[str, Dict[str, Any]] = {}
        for asset, cost in (settings.order_cost or {}).items():
            order_cost_snapshot[str(asset)] = {
                'open_tax': cost.open_tax,
                'close_tax': cost.close_tax,
                'open_commission': cost.open_commission,
                'close_commission': cost.close_commission,
                'min_commission': cost.min_commission,
                'close_today_commission': cost.close_today_commission,
                'commission_type': getattr(cost, 'commission_type', 'by_money'),
            }
        snapshot['order_cost'] = order_cost_snapshot
        for asset, cost in (getattr(settings, 'order_cost_overrides', {}) or {}).items():
            order_cost_override_snapshot[str(asset)] = {
                'open_tax': cost.open_tax,
                'close_tax': cost.close_tax,
                'open_commission': cost.open_commission,
                'close_commission': cost.close_commission,
                'min_commission': cost.min_commission,
                'close_today_commission': cost.close_today_commission,
                'commission_type': getattr(cost, 'commission_type', 'by_money'),
            }
        if order_cost_override_snapshot:
            snapshot['order_cost_overrides'] = order_cost_override_snapshot
        if settings.slippage:
            payload = {'class': settings.slippage.__class__.__name__}
            if hasattr(settings.slippage, 'value'):
                payload['value'] = getattr(settings.slippage, 'value', None)
            if hasattr(settings.slippage, 'ratio'):
                payload['ratio'] = getattr(settings.slippage, 'ratio', None)
            if hasattr(settings.slippage, 'steps'):
                payload['steps'] = getattr(settings.slippage, 'steps', None)
            snapshot['slippage'] = payload
        sl_map = getattr(settings, 'slippage_map', {}) or {}
        sl_map_snapshot: Dict[str, Any] = {}
        for key, cfg in sl_map.items():
            payload = self._serialize_slippage_config(cfg)
            if payload is not None:
                sl_map_snapshot[key] = payload
        if sl_map_snapshot:
            snapshot['slippage_map'] = sl_map_snapshot
        return snapshot

    @staticmethod
    def _serialize_options(options: Dict[str, Any]) -> Dict[str, Any]:
        def _normalize(value: Any) -> Any:
            if isinstance(value, (datetime, date, Time)):
                return value.isoformat()
            if isinstance(value, dict):
                return {k: _normalize(v) for k, v in value.items()}
            if isinstance(value, (list, tuple, set)):
                return [_normalize(v) for v in value]
            return value

        return {key: _normalize(value) for key, value in dict(options).items()}

    @staticmethod
    def _parse_date_value(value: Any) -> Optional[date]:
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        if isinstance(value, str):
            try:
                return date.fromisoformat(value)
            except ValueError:
                try:
                    return datetime.fromisoformat(value).date()
                except ValueError:
                    return None
        return None

    @staticmethod
    def _parse_datetime_value(value: Any) -> Optional[datetime]:
        if isinstance(value, datetime):
            return value
        if isinstance(value, str):
            try:
                return datetime.fromisoformat(value)
            except ValueError:
                return None
        return None

    @staticmethod
    def _serialize_slippage_config(config: Any) -> Optional[Dict[str, Any]]:
        if isinstance(config, PriceRelatedSlippage):
            return {'class': 'PriceRelatedSlippage', 'ratio': float(config.ratio)}
        if isinstance(config, StepRelatedSlippage):
            return {'class': 'StepRelatedSlippage', 'steps': int(config.steps)}
        if isinstance(config, FixedSlippage):
            return {'class': 'FixedSlippage', 'value': float(config.value)}
        if hasattr(config, 'to_dict'):
            try:
                return {'class': config.__class__.__name__, **config.to_dict()}
            except Exception:
                return None
        return None

    @staticmethod
    def _deserialize_slippage_config(payload: Dict[str, Any]) -> Optional[Any]:
        if not isinstance(payload, dict):
            return None
        cls = payload.get('class')
        try:
            if cls == 'PriceRelatedSlippage':
                return PriceRelatedSlippage(payload.get('ratio', 0.0))
            if cls == 'StepRelatedSlippage':
                return StepRelatedSlippage(payload.get('steps', 0))
            if cls == 'FixedSlippage':
                return FixedSlippage(payload.get('value', 0.0))
        except Exception:
            return None
        return None

    def _collect_scheduler_tasks_snapshot(self) -> List[Dict[str, Any]]:
        tasks_meta: List[Dict[str, Any]] = []
        seen = set()
        for task in get_tasks():
            func = task.func
            module = getattr(func, '__module__', None)
            name = getattr(func, '__name__', None)
            if not module or not name:
                continue
            key = self._task_meta_key(
                module,
                name,
                task.schedule_type.value,
                task.time,
                task.weekday,
                task.monthday,
            )
            if key in seen:
                continue
            seen.add(key)
            tasks_meta.append(
                {
                    'module': module,
                    'func': name,
                    'schedule_type': task.schedule_type.value,
                    'time': task.time,
                    'weekday': task.weekday,
                    'monthday': task.monthday,
                    'enabled': getattr(task, 'enabled', True),
                }
            )
        return tasks_meta

    def _restore_strategy_metadata(self, meta: Dict[str, Any]) -> bool:
        if not meta or meta.get('version') != 1:
            return False
        try:
            raw_start_date = meta.get('strategy_start_date')
            if raw_start_date:
                parsed_start_date = self._parse_date_value(raw_start_date)
                if parsed_start_date:
                    self._strategy_start_date = parsed_start_date
                else:
                    log.debug(f"策略起始日格式无效: {raw_start_date}")
            self._apply_settings_snapshot(meta.get('settings') or {})
            self._apply_scheduler_tasks_snapshot(meta.get('tasks') or [])
            return True
        except Exception as exc:
            log.warning(f"恢复策略元数据失败: {exc}")
            return False

    def _apply_settings_snapshot(self, snapshot: Dict[str, Any]) -> None:
        if not snapshot:
            return
        benchmark = snapshot.get('benchmark')
        if benchmark:
            try:
                set_benchmark(benchmark)
            except Exception as exc:
                log.warning(f"恢复 benchmark 失败: {exc}")
        options = snapshot.get('options') or {}
        for key, value in options.items():
            try:
                if key == 'market_period' and value:
                    value = self._deserialize_market_periods(value)
                set_option(key, value)
            except Exception as exc:
                log.debug(f"恢复 option {key} 失败: {exc}")
        order_costs = snapshot.get('order_cost') or {}
        for asset, payload in order_costs.items():
            try:
                cost = OrderCost(**payload)
                set_order_cost(cost, type=asset)
            except Exception as exc:
                log.debug(f"恢复 order_cost({asset}) 失败: {exc}")
        order_cost_overrides = snapshot.get('order_cost_overrides') or {}
        for asset, payload in order_cost_overrides.items():
            try:
                cost = OrderCost(**payload)
                # asset 形如 type_code
                if '_' in asset:
                    type_prefix, ref_code = asset.split('_', 1)
                    set_order_cost(cost, type=type_prefix, ref=ref_code)
            except Exception as exc:
                log.debug(f"恢复 order_cost_overrides({asset}) 失败: {exc}")
        sl_map = snapshot.get('slippage_map') or {}
        if sl_map:
            try:
                settings = get_settings()
                settings.slippage_map = {}
                for key, payload in sl_map.items():
                    cfg = self._deserialize_slippage_config(payload)
                    if cfg:
                        settings.slippage_map[key] = cfg
                if settings.slippage is None and 'all' in settings.slippage_map:
                    settings.slippage = settings.slippage_map.get('all')
            except Exception as exc:
                log.debug(f"恢复 slippage_map 失败: {exc}")
        slippage = snapshot.get('slippage')
        if slippage:
            cls = slippage.get('class')
            try:
                if cls == 'FixedSlippage':
                    set_slippage(FixedSlippage(slippage.get('value', 0.0)))
                elif cls == 'PriceRelatedSlippage':
                    set_slippage(PriceRelatedSlippage(slippage.get('ratio', 0.0)))
                elif cls == 'StepRelatedSlippage':
                    set_slippage(StepRelatedSlippage(slippage.get('steps', 0)))
            except Exception as exc:
                log.debug(f"恢复 slippage 失败: {exc}")

    def _apply_scheduler_tasks_snapshot(self, tasks: List[Dict[str, Any]]) -> None:
        try:
            unschedule_all()
        except Exception:
            pass
        if not tasks:
            return
        normalized_tasks: List[Dict[str, Any]] = []
        seen = set()
        for task_meta in tasks:
            key = self._task_meta_key(
                task_meta.get('module'),
                task_meta.get('func'),
                task_meta.get('schedule_type'),
                task_meta.get('time'),
                task_meta.get('weekday'),
                task_meta.get('monthday'),
            )
            if key in seen:
                continue
            seen.add(key)
            normalized_tasks.append(task_meta)

        for task_meta in normalized_tasks:
            func = self._resolve_callable(task_meta.get('module'), task_meta.get('func'))
            if not func:
                log.warning(f"无法恢复调度任务: {task_meta}")
                continue
            schedule_type = task_meta.get('schedule_type')
            time_expr = task_meta.get('time', 'every_bar')
            enabled = bool(task_meta.get('enabled', True))
            try:
                if schedule_type == 'daily':
                    run_daily(func, time_expr)
                elif schedule_type == 'weekly':
                    run_weekly(func, task_meta.get('weekday'), time_expr)
                elif schedule_type == 'monthly':
                    run_monthly(func, task_meta.get('monthday'), time_expr)
                current_tasks = get_tasks()
                if current_tasks:
                    current_task = current_tasks[-1]
                    current_task.enabled = bool(enabled)
            except Exception as exc:
                log.warning(f"恢复调度任务失败 {task_meta}: {exc}")

    def _resolve_callable(self, module_name: Optional[str], func_name: Optional[str]) -> Optional[Callable]:
        if not module_name or not func_name:
            return None
        module = sys.modules.get(module_name)
        if not module:
            try:
                module = importlib.import_module(module_name)
            except Exception:
                return None
        return getattr(module, func_name, None)

    def _compute_strategy_hash(self) -> Optional[str]:
        try:
            data = self.strategy_path.read_bytes()
            return hashlib.md5(data).hexdigest()
        except Exception:
            return None

    def _serialize_market_periods(self, periods: Sequence[Tuple[Time, Time]]) -> List[List[str]]:
        serialized: List[List[str]] = []
        for start, end in periods:
            if isinstance(start, Time) and isinstance(end, Time):
                serialized.append([start.strftime("%H:%M:%S"), end.strftime("%H:%M:%S")])
        return serialized

    def _deserialize_market_periods(self, raw: Sequence[Sequence[Any]]) -> List[Tuple[Time, Time]]:
        periods: List[Tuple[Time, Time]] = []
        for item in raw:
            if not isinstance(item, (list, tuple)) or len(item) != 2:
                continue
            try:
                start = datetime.strptime(str(item[0]), "%H:%M:%S").time()
                end = datetime.strptime(str(item[1]), "%H:%M:%S").time()
                periods.append((start, end))
            except Exception:
                continue
        return periods

    def refresh_account_snapshot(self, force: bool = False, reconcile_cash: bool = True) -> None:
        if self._initializing or self._shutdown_started:
            return
        if not self.broker or not self.broker.supports_account_sync():
            return
        if self._broker_is_connected() is False:
            return
        now = datetime.now()
        if not force and self._last_account_refresh and (now - self._last_account_refresh).total_seconds() < 1:
            return
        query_id = next(self._account_query_ids)
        try:
            snapshot = self.broker.sync_account()
        except Exception as exc:
            log.debug(f"即时账户刷新失败: {exc}")
            return
        if snapshot and self._apply_account_snapshot(snapshot, reconcile_cash=reconcile_cash, query_id=query_id):
            self._last_account_refresh = datetime.now()
            # 多子账户仅观察资金的快照，仍需由策略的下一次读取触发完整对账。
            if reconcile_cash or len(self._portfolio.subportfolios) == 1:
                self.portfolio_proxy._last_refresh = self._last_account_refresh

    def _subportfolio_cash_sync_ratios(self, target: Portfolio) -> Dict[int, float]:
        ratios_option = get_settings().options.get("subportfolio_external_cash_sync_ratios")
        subs = getattr(target, "subportfolios", {}) or {}
        ratios: Dict[int, float] = {}

        if isinstance(ratios_option, dict):
            for idx in subs.keys():
                raw = ratios_option.get(idx, ratios_option.get(str(idx), 0.0))
                try:
                    ratios[idx] = max(0.0, float(raw or 0.0))
                except Exception:
                    ratios[idx] = 0.0
        elif isinstance(ratios_option, (list, tuple)):
            for idx in subs.keys():
                try:
                    ratios[idx] = max(0.0, float(ratios_option[idx] or 0.0))
                except Exception:
                    ratios[idx] = 0.0

        if not ratios or sum(ratios.values()) <= 0:
            total = sum(max(0.0, float(getattr(sp, "total_value", 0.0) or 0.0)) for sp in subs.values())
            if total > 0:
                ratios = {
                    idx: max(0.0, float(getattr(sp, "total_value", 0.0) or 0.0)) / total
                    for idx, sp in subs.items()
                }
            else:
                count = len(subs)
                ratios = {idx: 1.0 / count for idx in subs.keys()} if count else {}

        total_ratio = sum(ratios.values())
        if total_ratio <= 0:
            return {}
        return {idx: value / total_ratio for idx, value in ratios.items()}

    @_execution_locked
    def _reconcile_subportfolio_cash(self, target: Portfolio, real_cash: Optional[float],
                                    snapshot: Optional[Dict[str, Any]] = None) -> bool:
        if real_cash is not None:
            self._execution.observed_broker_cash = number(real_cash)
        if real_cash is None:
            return False
        if self._active_order_submissions > 0:
            log.debug("存在正在等待回报的券商订单，跳过本轮多子账户现金对账")
            return False
        if self._pending_virtual_orders:
            log.debug("存在未确认券商订单，跳过本轮多子账户现金对账")
            return False
        subs = getattr(target, "subportfolios", {}) or {}
        if len(subs) <= 1:
            return False

        virtual_cash = sum(float(getattr(sp, "available_cash", 0.0) or 0.0) for sp in subs.values())
        if snapshot is not None:
            # Do not turn pre-fill cash into a fictitious external deposit.
            if not self._execution.check_cash(snapshot, virtual_cash, trading_day=self._now().date().isoformat()):
                signature = (self._execution.block_reason, round(float(real_cash), 2), round(virtual_cash, 2))
                if signature != self._last_cash_guard_log:
                    self._last_cash_guard_log = signature
                    log.warning("资金快照待核对，保留本地账本: reason=%s, broker_cash=%.2f, virtual_cash=%.2f, "
                                "delta=%.2f, pending=%d, last_fill=%s, broker_total=%s, 剩余费用核对上限=%.2f",
                                self._execution.block_reason, real_cash, virtual_cash,
                                float(real_cash) - virtual_cash, len(self._execution.pending()),
                                self._execution.last_fill_at, snapshot.get("total_value"), self._execution.fee_allowance)
                return False
            self._last_cash_guard_log = None
            frozen = frozen_cash_amount(snapshot)
            # External/manual open orders are a physical buying-power cap, not a
            # withdrawal from the virtual ledger. Their frozen balance still exists.
            real_cash = float(real_cash) + frozen
        elif self._execution.cash_pending or self._execution.pending():
            return False
        cash_delta = float(real_cash) - virtual_cash
        threshold = float(get_settings().options.get("subportfolio_external_cash_sync_threshold", 1.0) or 0.0)
        if snapshot is not None and 0 < -cash_delta <= self._execution.fee_allowance:
            # Broker settlement is denominated in cents; the external-transfer threshold can be larger.
            threshold = min(threshold, 0.005)
        if abs(cash_delta) < max(0.005, threshold):
            return False

        ratios = self._subportfolio_cash_sync_ratios(target)
        if not ratios:
            return False

        if cash_delta > 0:
            for idx, ratio in ratios.items():
                sp = subs.get(idx)
                if sp is None:
                    continue
                add_cash = cash_delta * ratio
                sp.available_cash = float(sp.available_cash or 0.0) + add_cash
                sp.transferable_cash = float(sp.transferable_cash or 0.0) + add_cash
                sp.update_value()
            log.info(
                "检测到券商账户新增现金 %.2f，已按子账户比例分配: %s",
                cash_delta,
                {idx: round(ratio, 4) for idx, ratio in ratios.items()},
            )
            return True

        withdraw = -cash_delta
        remaining = withdraw
        for idx, ratio in ratios.items():
            sp = subs.get(idx)
            if sp is None:
                continue
            reduce_cash = min(float(sp.available_cash or 0.0), withdraw * ratio)
            sp.available_cash = float(sp.available_cash or 0.0) - reduce_cash
            sp.transferable_cash = min(float(sp.transferable_cash or 0.0), sp.available_cash)
            sp.update_value()
            remaining -= reduce_cash

        if remaining > threshold:
            for sp in subs.values():
                if remaining <= threshold:
                    break
                reduce_cash = min(float(sp.available_cash or 0.0), remaining)
                sp.available_cash = float(sp.available_cash or 0.0) - reduce_cash
                sp.transferable_cash = min(float(sp.transferable_cash or 0.0), sp.available_cash)
                sp.update_value()
                remaining -= reduce_cash

        if remaining > threshold:
            log.warning(
                "券商账户现金低于虚拟子账户现金 %.2f，但虚拟现金不足以完全扣减，剩余差额 %.2f",
                withdraw,
                remaining,
            )
        else:
            log.info(
                "检测到券商账户现金减少 %.2f，本地现金从 %.2f 对齐到 %.2f，已按子账户比例扣减: %s",
                withdraw, virtual_cash, real_cash,
                {idx: round(ratio, 4) for idx, ratio in ratios.items()},
            )
        # Only consume the allowance for money actually debited from the subportfolios.
        self._execution.fee_allowance = max(0.0, self._execution.fee_allowance - (withdraw - remaining))
        return True

    def _accept_account_query(self, query_id: int) -> bool:
        # Call under the execution lock. A slower, earlier RPC cannot roll back the latest broker balance.
        if query_id <= self._last_applied_account_query:
            return False
        self._last_applied_account_query = query_id
        return True

    def _apply_account_snapshot(self, snapshot: Dict[str, Any], reconcile_cash: bool = True, *, query_id=None) -> bool:
        with self._execution_lock:
            if query_id is None:
                query_id = next(self._account_query_ids)
            if not self._accept_account_query(query_id):
                return False
            cash_reconciled = self._merge_account_snapshot(snapshot, reconcile_cash)
            if cash_reconciled is None:
                return False
        if cash_reconciled:
            try:
                save_g()
            except Exception as exc:
                log.debug(f"同步券商现金到子账户后保存运行态失败: {exc}")
        return True

    def _merge_account_snapshot(self, snapshot: Dict[str, Any], reconcile_cash: bool) -> Optional[bool]:
        try:
            target = self.portfolio_proxy.backing if isinstance(self.context.portfolio, LivePortfolioProxy) else self.context.portfolio
            cash = snapshot.get('available_cash')
            if cash is not None:
                self._execution.observed_broker_cash = number(cash)
            transferable = snapshot.get('transferable_cash')
            locked = snapshot.get('locked_cash')
            if locked is None:
                locked = snapshot.get('frozen_cash')
            total = snapshot.get('total_value')
            if cash is not None:
                target.available_cash = float(cash)
            if transferable is not None:
                target.transferable_cash = float(transferable)
            if locked is not None:
                target.locked_cash = float(locked)
            if total is not None:
                target.total_value = float(total)
            has_positions = 'positions' in snapshot
            positions = snapshot.get('positions') or []
            stock_subportfolio = None
            try:
                stock_subportfolio = target.subportfolios.get('stock')
            except Exception:
                stock_subportfolio = None
            if has_positions:
                target.positions.clear()
            if stock_subportfolio is not None:
                stock_subportfolio.available_cash = float(getattr(target, 'available_cash', 0.0) or 0.0)
                stock_subportfolio.transferable_cash = float(getattr(target, 'transferable_cash', 0.0) or 0.0)
                if has_positions:
                    stock_subportfolio.positions.clear()
            if has_positions:
                for item in positions:
                    security = item.get('security')
                    if not security:
                        continue
                    amount = int(item.get('amount', item.get('total_amount', 0)) or 0)
                    if amount <= 0:
                        continue
                    price = self._position_snapshot_price(item, amount=amount)
                    market_value = self._to_float(item.get('market_value'), default=0.0)
                    position = Position(
                        security=security,
                        total_amount=amount,
                        closeable_amount=int(item.get('closeable_amount', amount)),
                        avg_cost=float(item.get('avg_cost', 0.0) or 0.0),
                        price=price,
                        value=market_value if market_value > 0 else amount * price,
                        buy_time=self._parse_datetime_value(item.get('buy_time', item.get('init_time'))),
                        last_buy_time=self._parse_datetime_value(
                            item.get('last_buy_time', item.get('transact_time', item.get('buy_time', item.get('init_time'))))
                        ),
                    )
                    target.positions[security] = position
                    if stock_subportfolio is not None:
                        stock_subportfolio.positions[security] = position

            # 首次连接券商时，用券商真实总资产锚定 starting_cash。
            # 必须在 update_value() 之前设置，因为 update_value 会用子账户
            # 聚合值覆盖 total_value，导致 starting_cash 取到错误的值。
            if not self._initial_nav_synced and total is not None and float(total) > 0:
                target.starting_cash = float(total)
                self._initial_nav_synced = True
                log.info("券商首次同步，starting_cash = %.2f", target.starting_cash)

            # 当只有单个默认子账户时，将券商快照同步到该子账户，
            # 避免 update_value() 聚合时用旧的子账户值覆盖券商数据。
            # 多子账户时不动——各子账户由策略自行管理。
            if len(target.subportfolios) == 1:
                sp = next(iter(target.subportfolios.values()))
                if cash is not None:
                    sp.available_cash = float(cash)
                if transferable is not None:
                    sp.transferable_cash = float(transferable)
                elif cash is not None:
                    sp.transferable_cash = float(cash)
                if locked is not None:
                    sp.locked_cash = float(locked)
                if has_positions:
                    sp.positions = SecurityPositionMap(target.positions)
                cash_reconciled = False
            else:
                if has_positions:
                    self._sync_subportfolio_positions_from_broker_snapshot(target, snapshot=snapshot)
                    self._refresh_subportfolio_prices(target, snapshot=snapshot)
                if not reconcile_cash:
                    cash_reconciled = False
                elif self._pending_virtual_orders:
                    log.debug("存在未确认券商订单，跳过本轮多子账户现金对账")
                    cash_reconciled = False
                elif self._active_order_submissions > 0:
                    log.debug("存在正在等待回报的券商订单，跳过本轮多子账户现金对账")
                    cash_reconciled = False
                else:
                    cash_reconciled = self._reconcile_subportfolio_cash(
                        target,
                        float(cash) if cash is not None else None,
                        snapshot=snapshot,
                    )

            target.update_value()
            return cash_reconciled
        except Exception as exc:
            log.debug(f"应用账户快照失败: {exc}")
            return None

    def _safe_account_info(self) -> Dict[str, Any]:
        if not self.broker:
            return {}
        try:
            if self.broker.supports_account_sync():
                info = self.broker.sync_account() or {}
            else:
                info = self.broker.get_account_info() or {}
            # 如果券商返回的是自定义对象，尽量转成 dict
            if not isinstance(info, dict):
                info = getattr(info, '__dict__', {}) or {}
            return info
        except Exception as exc:
            log.debug(f"获取账户信息失败: {exc}")
            return {}

    def _log_account_positions(self, summary: Dict[str, Any], limit: int = 888) -> None:
        """
        以 print_portfolio_info 风格输出券商账户概览，避免原始 list 噪音。
        """
        try:
            positions = list(summary.get('positions') or [])
            total_value = self._to_float(summary.get('total_value'))
            cash = self._to_float(summary.get('available_cash'))
            invested = 0.0
            entries: List[Dict[str, Any]] = []
            for item in positions:
                code = item.get('security') or item.get('code')
                if not code:
                    continue
                amount = int(item.get('amount', item.get('total_amount', 0)) or 0)
                if amount <= 0:
                    continue
                closeable = int(item.get('closeable_amount', amount) or amount)
                avg_cost = self._to_float(item.get('avg_cost'))
                price = self._position_snapshot_price(item, amount=amount)
                value = self._to_float(item.get('market_value'), default=price * amount)
                if value == 0.0:
                    value = price * amount
                invested += value
                cost_value = avg_cost * amount
                pnl = value - cost_value
                pnl_pct = (pnl / cost_value * 100.0) if cost_value > 0 else 0.0
                weight = ((value / total_value) * 100.0) if total_value > 0 else 0.0
                name = item.get('display_name') or item.get('name') or self._lookup_security_name(code)
                entries.append(
                    {
                        'code': code,
                        'name': name,
                        'amount': amount,
                        'closeable': closeable,
                        'avg_cost': avg_cost,
                        'price': price,
                        'value': value,
                        'pnl': pnl,
                        'pnl_pct': pnl_pct,
                        'weight': weight,
                    }
                )

            position_ratio = (invested / total_value * 100.0) if total_value > 0 else 0.0
            log.info(
                "📊 券商账户概览: 总资产 %s, 可用资金 %s, 仓位 %.2f%%",
                self._format_currency(total_value),
                self._format_currency(cash),
                position_ratio,
            )
            if not entries:
                log.info("当前持仓：无")
                return

            entries.sort(key=lambda x: x['value'], reverse=True)
            entries = entries[:limit]
            headers = ["股票代码", "名称", "持仓", "可用", "成本价", "现价", "市值", "盈亏", "盈亏%", "占比%"]
            rows = [
                [
                    entry['code'],
                    entry['name'],
                    str(entry['amount']),
                    str(entry['closeable']),
                    f"{entry['avg_cost']:.3f}",
                    f"{entry['price']:.3f}",
                    f"{entry['value']:,.2f}",
                    f"{entry['pnl']:,.2f}",
                    f"{entry['pnl_pct']:.2f}%",
                    f"{entry['weight']:.2f}%",
                ]
                for entry in entries
            ]
            log.info("\n" + self._render_table(headers, rows))
        except Exception as exc:
            log.debug(f"打印券商持仓失败: {exc}")

    def _lookup_security_name(self, code: str) -> str:
        if not code:
            return ""
        cached = self._security_name_cache.get(code)
        if cached is not None:
            return cached
        name = ""
        try:
            info = get_security_info(code)
            name = getattr(info, "display_name", None) or getattr(info, "name", "") if info else ""
        except Exception:
            name = ""
        self._security_name_cache[code] = name or ""
        return name or ""

    @classmethod
    def _render_table(cls, headers: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
        widths = [cls._display_width(str(h)) for h in headers]
        normalized_rows: List[List[str]] = []
        for row in rows:
            str_row = [str(cell) for cell in row]
            normalized_rows.append(str_row)
            for idx, cell in enumerate(str_row):
                widths[idx] = max(widths[idx], cls._display_width(cell))

        def _border(char: str) -> str:
            return "+" + "+".join(char * (w + 2) for w in widths) + "+"

        def _format_row(values: Sequence[str]) -> str:
            segments = [
                f" {cls._pad_cell(str(value), widths[idx])} "
                for idx, value in enumerate(values)
            ]
            return "|" + "|".join(segments) + "|"

        lines = [_border("-"), _format_row(headers), _border("-")]
        for row in normalized_rows:
            lines.append(_format_row(row))
        lines.append(_border("-"))
        return "\n".join(lines)

    @staticmethod
    def _maybe_float(value: Any) -> Optional[float]:
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _format_currency(value: float) -> str:
        return f"{value:,.2f}"

    @staticmethod
    def _to_float(value: Any, default: float = 0.0) -> float:
        try:
            return float(value)
        except (TypeError, ValueError):
            return default

    @classmethod
    def _position_snapshot_price(
        cls,
        item: Dict[str, Any],
        amount: Optional[int] = None,
    ) -> float:
        raw = item.get("raw") if isinstance(item.get("raw"), dict) else {}
        for candidate in (
            item.get("current_price"),
            item.get("price"),
            item.get("last_price"),
            item.get("lastPrice"),
            item.get("last"),
            item.get("m_dLastPrice"),
            raw.get("m_dLastPrice"),
            raw.get("m_dSettlementPrice"),
            raw.get("m_dLastSettlementPrice"),
        ):
            price = cls._to_float(candidate, default=0.0)
            if price > 0:
                return price

        resolved_amount = amount
        if resolved_amount is None:
            resolved_amount = int(item.get("amount", item.get("total_amount", 0)) or 0)
        market_value = cls._to_float(item.get("market_value"), default=0.0)
        if market_value <= 0:
            for candidate in (
                item.get("m_dMarketValue"),
                item.get("m_dInstrumentValue"),
                raw.get("m_dMarketValue"),
                raw.get("m_dInstrumentValue"),
            ):
                market_value = cls._to_float(candidate, default=0.0)
                if market_value > 0:
                    break
        if resolved_amount and resolved_amount > 0 and market_value > 0:
            return market_value / resolved_amount
        return 0.0

    @staticmethod
    def _display_width(text: str) -> int:
        width = 0
        for char in text:
            if unicodedata.combining(char):
                continue
            east_width = unicodedata.east_asian_width(char)
            width += 2 if east_width in ("F", "W") else 1
        return width

    @classmethod
    def _pad_cell(cls, text: str, target_width: int) -> str:
        current = cls._display_width(text)
        padding = max(target_width - current, 0)
        return text + (" " * padding)
class LivePortfolioProxy:
    """
    代理 Portfolio，确保访问现金/持仓时优先刷新券商快照。
    """

    __slots__ = ("_engine", "_backing", "_last_refresh", "_refresh_interval")

    def __init__(self, engine: "LiveEngine", backing: Portfolio):
        object.__setattr__(self, "_engine", engine)
        object.__setattr__(self, "_backing", backing)
        throttle_ms = getattr(engine.config, "portfolio_refresh_throttle_ms", 200)
        object.__setattr__(self, "_refresh_interval", max(float(throttle_ms) / 1000.0, 0.0))
        object.__setattr__(self, "_last_refresh", datetime.min)

    def _refresh_if_needed(self):
        last = object.__getattribute__(self, "_last_refresh")
        now = datetime.now()
        interval = object.__getattribute__(self, "_refresh_interval")
        if interval > 0 and (now - last).total_seconds() < interval:
            return
        engine = object.__getattribute__(self, "_engine")
        engine.refresh_account_snapshot(force=True)
        object.__setattr__(self, "_last_refresh", datetime.now())

    @property
    def available_cash(self) -> float:
        self._refresh_if_needed()
        return object.__getattribute__(self, "_backing").available_cash

    @property
    def total_value(self) -> float:
        self._refresh_if_needed()
        return object.__getattribute__(self, "_backing").total_value

    @property
    def positions(self):
        self._refresh_if_needed()
        return object.__getattribute__(self, "_backing").positions

    def __getattr__(self, item):
        if item.startswith("_"):
            raise AttributeError(item)
        self._refresh_if_needed()
        return getattr(object.__getattribute__(self, "_backing"), item)

    def __setattr__(self, key, value):
        if key in LivePortfolioProxy.__slots__:
            object.__setattr__(self, key, value)
        else:
            setattr(object.__getattribute__(self, "_backing"), key, value)

    @property
    def backing(self) -> Portfolio:
        return object.__getattribute__(self, "_backing")


class TradingCalendarGuard:
    """
    控制交易日启动行为：如果今天不是交易日则等待下次检查。
    """

    def __init__(self, config: LiveConfig):
        self.config = config
        self._next_check: Optional[datetime] = None
        self._confirmed_date: Optional[date] = None
        self._warned_date: Optional[date] = None
        self.on_warning: Optional[Callable[[str], None]] = None
        self._last_diag_log_time: Optional[datetime] = None
        self._diag_log_interval_seconds: int = 300

    async def ensure_trade_day(self, now: datetime) -> bool:
        today = now.date()
        if self._confirmed_date == today:
            return True
        if self._next_check and now < self._next_check:
            return False
        confirmed: Optional[bool] = await self._is_trading_day(today)
        wait_minutes = max(1, int(self._config_value("calendar_retry_minutes", 1)))
        next_check = now + timedelta(minutes=wait_minutes)
        if not confirmed and today.weekday() < 5 and get_data_provider().name == "qmt-remote":
            # QMT 切日依赖行情连接，不能让夜间重试间隔跨过盘前任务。
            cutoff = now.replace(hour=8, minute=55, second=0, microsecond=0)
            if now < cutoff:
                next_check = min(next_check, cutoff)
            else:
                confirmed = self._check_jq_calendar(today)
                if confirmed is None and now.time() < Time(10):
                    next_check = now.replace(second=0, microsecond=0) + timedelta(minutes=1)
        if confirmed:
            self._confirmed_date = today
            return True
        self._next_check = next_check
        log.debug("未确认今日为交易日，下一次检查时间 %s", next_check.strftime("%Y-%m-%d %H:%M"))
        return False

    def _check_jq_calendar(self, today: date) -> Optional[bool]:
        """最近交易日早于今天表示休市，查不到日期则继续重试。"""
        try:
            days = get_data_provider("jqdata").get_trade_days(end_date=today, count=1)
            latest = pd.Timestamp(days[-1]).date() if len(days) else None
        except Exception as exc:
            log.warning("聚宽交易日历查询失败: %s", exc)
            latest = None
        if latest is not None and latest < today:
            return False
        confirmed = True if latest == today else None
        if self._warned_date != today:
            self._warned_date = today
            action = "聚宽已确认交易日，按计划调度" if confirmed else "聚宽也未确认，继续重试"
            message = f"QMT 未确认 {today} 为交易日，{action}，请检查行情连接"
            log.warning(message)
            if self.on_warning:
                self.on_warning(message)
        return confirmed

    async def _is_trading_day(self, target: date) -> bool:
        query = f"{target}~{target}"
        try:
            from bullet_trade.data.api import get_trade_days

            days = get_trade_days(str(target), str(target))
            if hasattr(days, "empty"):
                result = not days.empty
                if not result:
                    self._log_calendar_diag(
                        now=datetime.now(),
                        target=target,
                        reason="empty_dataframe",
                        extra={"query": query},
                    )
                return result
            if days is None:
                self._log_calendar_diag(
                    now=datetime.now(),
                    target=target,
                    reason="days_none",
                    extra={"query": query},
                )
                return False
            if isinstance(days, (list, tuple, set)):
                if not days:
                    self._log_calendar_diag(
                        now=datetime.now(),
                        target=target,
                        reason="days_empty",
                        extra={"query": query},
                    )
                    return False
                for day in days:
                    try:
                        if pd.to_datetime(day).date() == target:
                            return True
                    except Exception:
                        continue
                self._log_calendar_diag(
                    now=datetime.now(),
                    target=target,
                    reason="target_not_in_days",
                    extra={"query": query, "sample_days": self._sample_days(days)},
                )
                return False
            try:
                iterator = iter(days)
            except TypeError:
                self._log_calendar_diag(
                    now=datetime.now(),
                    target=target,
                    reason="days_not_iterable",
                    extra={"query": query, "days_type": type(days).__name__},
                )
                return False
            has_value = False
            sample_days: List[Any] = []
            for day in iterator:
                has_value = True
                if len(sample_days) < 5:
                    sample_days.append(day)
                try:
                    if pd.to_datetime(day).date() == target:
                        return True
                except Exception:
                    continue
            if has_value:
                self._log_calendar_diag(
                    now=datetime.now(),
                    target=target,
                    reason="target_not_in_iterable",
                    extra={"query": query, "sample_days": self._sample_days(sample_days)},
                )
                return False
        except Exception as exc:
            self._log_calendar_diag(
                now=datetime.now(),
                target=target,
                reason="get_trade_days_exception",
                extra={"query": query, "error": repr(exc)},
            )
        if get_data_provider().name == "qmt-remote":
            return False
        weekend_skip = bool(self._config_value("calendar_skip_weekend", True))
        if weekend_skip and target.weekday() >= 5:
            self._log_calendar_diag(
                now=datetime.now(),
                target=target,
                reason="weekend_skip",
                extra={"weekday": target.weekday()},
            )
            return False
        return True

    @staticmethod
    def _sample_days(days: Any, limit: int = 5) -> str:
        values: List[str] = []
        try:
            for idx, day in enumerate(days):
                if idx >= limit:
                    break
                values.append(str(day))
        except Exception:
            return "unavailable"
        return ",".join(values) if values else "empty"

    def _log_calendar_diag(
        self,
        *,
        now: datetime,
        target: date,
        reason: str,
        extra: Optional[Dict[str, Any]] = None,
    ) -> None:
        if self._last_diag_log_time:
            elapsed = (now - self._last_diag_log_time).total_seconds()
            if elapsed < self._diag_log_interval_seconds:
                return
        self._last_diag_log_time = now
        payload: Dict[str, Any] = {"target": str(target), "reason": reason}
        if extra:
            payload.update(extra)
        log.debug("TradingCalendarGuard 诊断: %s", payload)

    def _config_value(self, name: str, default: Any) -> Any:
        if hasattr(self.config, name):
            value = getattr(self.config, name)
            if value is not None:
                return value
        if isinstance(self.config, dict):
            value = self.config.get(name)
            if value is not None:
                return value
        return default

    def seconds_until_next_check(self, now: datetime) -> float:
        if not self._next_check:
            return 1.0
        return max(0.1, (self._next_check - now).total_seconds())
