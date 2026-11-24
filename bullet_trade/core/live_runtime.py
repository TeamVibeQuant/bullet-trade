"""
Live 运行态管理

能力：
- 初始化/加载运行目录并恢复 g
- 周期性持久化 g
- 记录异步调度器游标与 Tick 订阅状态，重启后恢复
"""

from __future__ import annotations

import atexit
import json
import os
import pickle
import threading
import time
from contextlib import nullcontext
from datetime import datetime
from typing import Any, Callable, Dict, Optional, Sequence, Set, Tuple

from .globals import g, log


_runtime_dir: Optional[str] = None
_autosave_thread: Optional[threading.Thread] = None
_stop_flag = threading.Event()
_save_lock = threading.RLock()
_state_cache: Optional[Dict[str, Any]] = None
_state_lock = threading.Lock()
_restored_from_disk = False

_SAVE_SUCCESS_LOG_INTERVAL_SECONDS = 60 * 60
_save_success_log_times: Dict[str, float] = {}
_save_success_log_lock = threading.Lock()

# 子账户持久化：由 LiveEngine 注册 portfolio 引用，save_g 时自动保存
_portfolio_ref: Any = None
_portfolio_price_refresher: Optional[Callable[..., bool]] = None
_execution_state_exporter: Optional[Callable] = None
_execution_state_lock: Any = None


def register_execution_state(exporter: Callable, lock: Any) -> None:
    """Save cash, positions and their applied-fill watermark in one atomic file."""
    global _execution_state_exporter, _execution_state_lock
    _execution_state_exporter = exporter
    _execution_state_lock = lock


def _log_save_success(log_key: str, message: str) -> None:
    """首次保存成功立即记录，之后同类日志每小时最多输出一次。"""
    now = time.monotonic()
    with _save_success_log_lock:
        last_log_at = _save_success_log_times.get(log_key)
        if (
            last_log_at is not None
            and now - last_log_at < _SAVE_SUCCESS_LOG_INTERVAL_SECONDS
        ):
            return
        _save_success_log_times[log_key] = now
    log.info(message)


def _g_path() -> str:
    assert _runtime_dir is not None
    return os.path.join(_runtime_dir, 'g.pkl')


def _state_path() -> str:
    assert _runtime_dir is not None
    return os.path.join(_runtime_dir, 'live_state.json')


def _load_state() -> Dict[str, Any]:
    global _state_cache
    if _runtime_dir is None:
        return {}
    with _state_lock:
        if _state_cache is not None:
            return _state_cache
        path = _state_path()
        try:
            if os.path.exists(path):
                with open(path, 'r', encoding='utf-8') as f:
                    _state_cache = json.load(f)
            else:
                _state_cache = {}
        except Exception:
            _state_cache = {}
        return _state_cache


def _write_state(state: Dict[str, Any]) -> None:
    if _runtime_dir is None:
        return
    with _state_lock:
        tmp = _state_path() + '.tmp'
        os.makedirs(os.path.dirname(tmp), exist_ok=True)
        try:
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump(state, f, ensure_ascii=False, indent=2, sort_keys=True)
            os.replace(tmp, _state_path())
            global _state_cache
            _state_cache = dict(state)
        except Exception:
            pass


def init_live_runtime(runtime_dir: str) -> None:
    """
    初始化 live 运行态：创建目录并尝试加载 g，同时准备扩展状态。
    """
    global _runtime_dir, _restored_from_disk, _portfolio_ref, _portfolio_price_refresher
    global _execution_state_exporter, _execution_state_lock
    stop_g_autosave()
    _runtime_dir = os.path.abspath(os.path.expanduser(runtime_dir))
    os.makedirs(_runtime_dir, exist_ok=True)
    # 重置状态缓存
    global _state_cache
    _state_cache = None
    _restored_from_disk = False
    _portfolio_ref = None
    _portfolio_price_refresher = None
    _execution_state_exporter = None
    _execution_state_lock = None
    with _save_success_log_lock:
        _save_success_log_times.clear()
    # 加载 g
    try:
        path = _g_path()
        if os.path.exists(path):
            with open(path, 'rb') as f:
                data = pickle.load(f)
            if isinstance(data, dict):
                # 仅替换内部数据字典
                g._data = data  # type: ignore[attr-defined]
                _restored_from_disk = True
                log.warn(f"** [live_runtime] 成功加载全局变量 g {g}")
        else:
            log.warn(f"init_live_runtime g 路径 {path} 不存在")
    except Exception as e:
        # 读取失败不阻断
        log.error("init_live_runtime 加载 g 失败")
        pass


def save_g() -> None:
    """
    立即保存 g 到 RUNTIME_DIR/g.pkl，并附带保存子账户快照。
    """
    # 策略线程、自动保存线程和退出保存共用临时文件，必须串行写入。
    with _save_lock:
        if _runtime_dir is None:
            return
        try:
            tmp = _g_path() + '.tmp'
            with open(tmp, 'wb') as f:
                pickle.dump(getattr(g, '_data', {}), f, protocol=pickle.HIGHEST_PROTOCOL)
            os.replace(tmp, _g_path())
            _log_save_success('g', f'🛟 已保存 g 到 {_g_path()}')

        except Exception as e:
            log.error(f'🛟 保存 g 失败: {e}')

        # 附带保存子账户快照
        try:
            save_subportfolios()
        except Exception:
            pass


def _autosave_worker(interval_sec: int) -> None:
    while not _stop_flag.wait(max(1, interval_sec)):
        try:
            save_g()
        except Exception:
            continue


def start_g_autosave(interval_sec: int = 60) -> None:
    """
    启动后台线程周期性保存 g。
    """
    global _autosave_thread
    if _autosave_thread and _autosave_thread.is_alive():
        return
    _stop_flag.clear()
    _autosave_thread = threading.Thread(target=_autosave_worker, args=(interval_sec,), daemon=True)
    _autosave_thread.start()
    atexit.register(save_g)


def stop_g_autosave() -> None:
    """唤醒等待中的线程，等正在执行的保存结束，并注销退出保存回调。"""
    global _autosave_thread
    _stop_flag.set()
    atexit.unregister(save_g)
    thread = _autosave_thread
    if thread is not None and thread is not threading.current_thread():
        thread.join()
        _autosave_thread = None


def close_live_runtime(*, save: bool = True) -> None:
    """在券商断开前完成最终保存，随后禁止迟到的回调继续访问该运行态。"""
    global _runtime_dir, _portfolio_ref, _portfolio_price_refresher
    global _execution_state_exporter, _execution_state_lock
    stop_g_autosave()
    with _save_lock:
        try:
            if save:
                save_g()
        finally:
            _portfolio_price_refresher = None
            _portfolio_ref = None
            _execution_state_exporter = None
            _execution_state_lock = None
            _runtime_dir = None


def load_scheduler_cursor() -> Optional[datetime]:
    """
    读取最近一次调度游标（用于重启恢复）。
    """
    state = _load_state()
    cursor = (state.get('scheduler') or {}).get('last_cursor')
    if not cursor:
        return None
    try:
        return datetime.fromisoformat(cursor)
    except Exception:
        return None


def persist_scheduler_cursor(dt: datetime) -> None:
    """
    保存调度游标。
    """
    state = _load_state()
    scheduler = dict(state.get('scheduler') or {})
    scheduler['last_cursor'] = dt.isoformat()
    state['scheduler'] = scheduler
    _write_state(state)


def load_subscription_state() -> Tuple[Set[str], Set[str]]:
    """
    返回上次记录的 tick 订阅（symbol & market）。
    """
    state = _load_state()
    record = state.get('subscriptions') or {}
    symbols = set(record.get('symbols') or [])
    markets = set(record.get('markets') or [])
    return symbols, markets


def persist_subscription_state(symbols: Sequence[str], markets: Sequence[str]) -> None:
    """
    保存 tick 订阅状态，便于重启恢复。
    """
    state = _load_state()
    state['subscriptions'] = {
        'symbols': sorted({str(s) for s in symbols}),
        'markets': sorted({str(m) for m in markets}),
    }
    _write_state(state)


def register_portfolio(portfolio: Any) -> None:
    """注册 Portfolio 引用，使 save_g 自动附带保存子账户状态。"""
    global _portfolio_ref
    _portfolio_ref = portfolio


def register_portfolio_price_refresher(refresher: Optional[Callable[..., bool]]) -> None:
    """注册保存子账户前的价格刷新回调。"""
    global _portfolio_price_refresher
    _portfolio_price_refresher = refresher


def _subportfolios_path() -> str:
    assert _runtime_dir is not None
    return os.path.join(_runtime_dir, 'subportfolios.json')


def _snapshot_excluded_positions(pindex: Any) -> Set[str]:
    try:
        from .settings import get_settings

        raw = get_settings().options.get('subportfolio_snapshot_excluded_positions') or {}
    except Exception:
        return set()

    excluded: Set[str] = set()
    if isinstance(raw, dict):
        for key in (pindex, str(pindex)):
            values = raw.get(key)
            if isinstance(values, (list, tuple, set)):
                excluded.update(str(v) for v in values if v)
        values = raw.get('*')
        if isinstance(values, (list, tuple, set)):
            excluded.update(str(v) for v in values if v)
    elif isinstance(raw, (list, tuple, set)):
        excluded.update(str(v) for v in raw if v)
    return excluded


def _is_snapshot_excluded_position(security: str, excluded: Set[str]) -> bool:
    return any(security == item or security.startswith(item) for item in excluded)


def save_subportfolios(*, refresh_from_broker: bool = True) -> None:
    with _execution_state_lock or nullcontext():
        _save_subportfolios(refresh_from_broker=refresh_from_broker)


def _save_subportfolios(*, refresh_from_broker: bool) -> None:
    """将所有子账户的 positions + cash 序列化为 JSON。"""
    if _runtime_dir is None or _portfolio_ref is None:
        return
    try:
        # 穿透 LivePortfolioProxy
        backing = getattr(_portfolio_ref, 'backing', _portfolio_ref)
        subs = getattr(backing, 'subportfolios', None)
        if not subs or len(subs) <= 1:
            return

        if refresh_from_broker and _portfolio_price_refresher is not None:
            try:
                refresh_result = _portfolio_price_refresher(True)
                if refresh_result == "skip_save":
                    log.warn("🛟 保存子账户快照前刷新器要求跳过本次保存")
                    return
            except TypeError:
                try:
                    refresh_result = _portfolio_price_refresher()
                    if refresh_result == "skip_save":
                        log.warn("🛟 保存子账户快照前刷新器要求跳过本次保存")
                        return
                except Exception as exc:
                    log.debug(f'🛟 保存子账户快照前刷新价格失败: {exc}')
            except Exception as exc:
                log.debug(f'🛟 保存子账户快照前刷新价格失败: {exc}')

        data: Dict[str, Any] = {'subportfolios': {}, 'saved_at': datetime.now().isoformat()}
        if _execution_state_exporter is not None:
            data['execution_state'] = _execution_state_exporter()
        for idx, sp in subs.items():
            excluded_positions = _snapshot_excluded_positions(idx)
            positions_data: Dict[str, Any] = {}
            for sec, pos in sp.positions.items():
                if _is_snapshot_excluded_position(sec, excluded_positions):
                    continue
                try:
                    total_amount = int(getattr(pos, 'total_amount', 0) or 0)
                except Exception:
                    total_amount = 0
                if total_amount <= 0:
                    continue
                positions_data[sec] = {
                    'security': pos.security,
                    'total_amount': total_amount,
                    'closeable_amount': pos.closeable_amount,
                    'avg_cost': pos.avg_cost,
                    'price': pos.price,
                    'acc_avg_cost': getattr(pos, 'acc_avg_cost', pos.avg_cost),
                    'value': pos.value,
                    'side': getattr(pos, 'side', 'long'),
                }
            serialized_total_value = sp.total_value
            if excluded_positions:
                serialized_positions_value = sum(
                    float(pos_data.get('value', 0.0) or 0.0)
                    for pos_data in positions_data.values()
                )
                serialized_total_value = (
                    float(getattr(sp, 'available_cash', 0.0) or 0.0)
                    + float(getattr(sp, 'locked_cash', 0.0) or 0.0)
                    + serialized_positions_value
                )
            data['subportfolios'][str(idx)] = {
                'type': sp.type,
                'available_cash': sp.available_cash,
                'transferable_cash': sp.transferable_cash,
                'locked_cash': sp.locked_cash,
                'total_value': serialized_total_value,
                'positions': positions_data,
            }

        tmp = _subportfolios_path() + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2, sort_keys=True)
        os.replace(tmp, _subportfolios_path())
        _log_save_success(
            'subportfolios',
            f'🛟 已保存子账户快照到 {_subportfolios_path()}',
        )
    except Exception as e:
        log.error(f'🛟 保存子账户快照失败: {e}')


def load_subportfolios() -> Optional[Dict[str, Any]]:
    """读取 subportfolios.json，返回 raw dict 或 None。"""
    if _runtime_dir is None:
        return None
    path = _subportfolios_path()
    try:
        if os.path.exists(path):
            with open(path, 'r', encoding='utf-8') as f:
                return json.load(f)
    except Exception as e:
        log.warn(f'加载子账户快照失败: {e}')
    return None


def runtime_restored() -> bool:
    return _restored_from_disk


def load_strategy_metadata() -> Dict[str, Any]:
    state = _load_state()
    return dict(state.get('strategy') or {})


def persist_strategy_metadata(metadata: Dict[str, Any]) -> None:
    state = _load_state()
    state['strategy'] = metadata
    _write_state(state)
