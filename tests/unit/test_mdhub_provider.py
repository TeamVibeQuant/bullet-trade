"""Offline integration checks for adjusted accounting and intraday clock boundaries."""
from datetime import datetime as DateTime
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import shutil
from unittest.mock import patch

import pandas as pd
import pytest

from bullet_trade.core.engine import BacktestEngine
from bullet_trade.core.models import Context, Portfolio
from bullet_trade.core.settings import OrderCost, PriceRelatedSlippage, set_option, set_order_cost, set_slippage
from bullet_trade.data import api
from bullet_trade.data.providers.mdhub import LocalDataError, MDHubProvider
from bullet_trade.data.providers.mdhub_cache import MDHubFrameCache


@pytest.fixture
def local_provider(tmp_path):
    days = ["2024-01-02", "2024-01-03", "2024-01-04"]
    (tmp_path / "trading_calendar.txt").write_text("\n".join(days))
    for i, day in enumerate(days):
        daily = pd.DataFrame([dict(time=pd.Timestamp(day), code="600000.XSHG", open=100 + i * 10,
            close=108 + i * 10, high=500, low=1, volume=10000, money=1000000,
            factor=2 if i == 0 else 4, high_limit=200, low_limit=50, paused=0,
            pre_close=98 + i * 10, avg=105 + i * 10)])
        minute = pd.DataFrame([dict(time=pd.Timestamp(day + " " + t), code="600000.XSHG",
            open=100 + i * 10, close=price + i * 10, high=price + 1, low=99,
            volume=1000, money=100000, high_limit=200, low_limit=50, paused=0)
            for t, price in [("09:35", 102), ("09:40", 105), ("15:00", 108)]])
        info = pd.DataFrame([dict(display_name="测试", name="TEST", start_date=pd.Timestamp("2000-01-01"),
                                  end_date=pd.Timestamp("2200-01-01"), type="stock")], index=["600000.XSHG"])
        index = daily[["time", "code", "open", "close", "high", "low", "volume", "money"]].copy()
        index["code"] = "000300.XSHG"
        for folder, frame in [("price/daily", daily), ("price/5m", minute),
                              ("all_securities", info), ("index_price/daily/000300.XSHG", index)]:
            path = tmp_path / folder / f"{day}.parquet"
            path.parent.mkdir(parents=True, exist_ok=True)
            frame.to_parquet(path)
        path = tmp_path / "index_stocks/000300.XSHG" / f"{day}.txt"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("600000.XSHG\n")
    provider = MDHubProvider({"data_dir": tmp_path})
    api.set_data_provider(provider)
    return provider


def test_adjustment_and_turnover(local_provider):
    p = local_provider
    kwargs = dict(security="600000.XSHG", end_date="2024-01-03", count=2,
                  fields=["close", "volume", "money", "factor"])
    post = p.get_price(**kwargs, fq="post")
    raw = p.get_price(**kwargs, fq=None)
    pre = p.get_price(**kwargs, fq="pre")
    assert post.close.tolist() == [108, 118]  # already adjusted; never multiply again
    assert raw.close.tolist() == [54, 29.5]
    assert pre.close.tolist() == [27, 29.5]
    assert raw.volume.tolist() == [20000, 40000]
    assert (post.money == raw.money).all()
    assert (post.close * post.volume == raw.close * raw.volume).all()
    assert pre.factor.tolist() == [0.5, 1]


@pytest.mark.parametrize("clock,price", [("09:00",108), ("09:30",110), ("09:34",110),
                                        ("09:35",112), ("09:39",112), ("09:40",115), ("15:05",118)])
def test_clock_safe_current_and_matching(local_provider, clock, price):
    now = DateTime.fromisoformat("2024-01-03 " + clock)
    set_option("backtest_price_fq", "post")
    api.set_current_context(Context(Portfolio(), now))
    assert api.get_current_data()["600000.XSHG"].last_price == price
    engine = BacktestEngine()
    assert engine._resolve_base_exec_price("600000.XSHG", now, "post") == price


def test_minute_alias_does_not_invent_or_look_ahead(local_provider):
    bars = local_provider.get_price("600000.SH", end_date="2024-01-03 09:39", count=2,
                                    frequency="1m", fields=["close"], fq="post")
    assert bars.index.tolist() == [pd.Timestamp("2024-01-02 15:00"), pd.Timestamp("2024-01-03 09:35")]
    assert bars.close.tolist() == [108, 112]


def write_opening(provider, minutes=10):
    path = provider.root / f"price/1m_open{minutes}/2024-01-03.parquet"
    path.parent.mkdir(exist_ok=True)
    # Deliberately distinct from both the daily open and the 09:35/09:40 5m bars.
    first = 121 if minutes == 10 else 151
    frame = pd.DataFrame(dict(time=pd.date_range("2024-01-03 09:31", periods=minutes, freq="min"),
                              code="600000.XSHG", open=110, close=range(first, first + minutes), high=181, low=109,
                              volume=100, money=12000, high_limit=200, low_limit=50, paused=0))
    frame.iloc[::-1].to_parquet(path, index=False)
    return path


@pytest.mark.parametrize("clock,price", [
    ("09:29", 108), ("09:30:59", 110), ("09:31", 121), ("09:34:59", 124),
    ("09:35", 125), ("09:36", 126), ("09:40", 130), ("09:41", 115), ("15:00", 118),
])
def test_open10_current_data_and_matching(local_provider, clock, price):
    write_opening(local_provider)
    now = DateTime.fromisoformat("2024-01-03 " + clock)
    set_option("backtest_price_fq", "post")
    api.set_current_context(Context(Portfolio(), now))
    assert api.get_current_data()["600000.XSHG"].last_price == price
    assert BacktestEngine()._resolve_base_exec_price("600000.XSHG", now, "post") == price
    for fq in ("pre", None):
        quote = local_provider.get_backtest_current("600000.SH", now, fq=fq)
        divisor = 2 if fq is None and clock == "09:29" else 4
        assert quote == dict(last_price=price / divisor, high_limit=50, low_limit=12.5, paused=False)


def test_open10_history_keeps_real_timestamps_and_native_5m(local_provider):
    write_opening(local_provider)
    p = local_provider
    kwargs = dict(security="600000.SH", fields=["close", "volume"], fq="post")
    before = p.get_price(**kwargs, frequency="minute", end_date="2024-01-03 09:32", count=3)
    assert before.close.tolist() == [108, 121, 122]
    assert before.index[-1] == pd.Timestamp("2024-01-03 09:32")
    window = dict(start_date="2024-01-03 09:34", end_date="2024-01-03 15:00")
    bars = p.get_price(**kwargs, **window, frequency="min")
    assert bars.index.is_unique
    assert bars.close.tolist() == [124, 125, 126, 127, 128, 129, 130, 118]
    assert bars.volume.tolist() == [100] * 7 + [1000]
    assert p.get_price(**kwargs, **window, frequency="5m").close.tolist() == [112, 115, 118]


def test_open10_cache_isolated_from_5m_and_new_backfill(local_provider):
    kwargs = dict(security="600000.SH", end_date="2024-01-03 09:36", count=1, fq="post")
    old = cached_provider(local_provider, ["600000.SH"])
    assert old.get_price(**kwargs, frequency="1m").close.iloc[0] == 112
    write_opening(local_provider)
    assert old.get_backtest_current("600000.SH", kwargs["end_date"])["last_price"] == 112
    assert old.cache_manifest()["open10_dates"] == []
    new = cached_provider(local_provider, ["600000.SH"])
    assert new.get_price(**kwargs, frequency="1m").close.iloc[0] == 126
    assert new.io_stats["minute_source_rows"] == 10
    assert new.cache_manifest()["open10_dates"] == ["2024-01-03"]
    warm = cached_provider(local_provider, ["600000.SH"])
    with patch("pandas.read_parquet", side_effect=AssertionError("warm cache reread source")):
        assert warm.get_price(**kwargs, frequency="5min").close.iloc[0] == 112
        assert warm.get_price(**kwargs, frequency="1m").close.iloc[0] == 126
        assert warm.get_backtest_current("600000.SH", kwargs["end_date"])["last_price"] == 126


def test_open10_partial_coverage_and_outside_pool(local_provider):
    add_second_stock(local_provider)
    path = write_opening(local_provider)
    frame = pd.read_parquet(path)
    frame[frame.time.dt.minute != 35].to_parquet(path)
    p = cached_provider(local_provider, ["600000.SH"])
    assert p.get_backtest_current("600000.SH", "2024-01-03 09:35")["last_price"] == 112
    assert p.get_backtest_current("000001.SZ", "2024-01-03 09:34")["last_price"] == 110
    assert p.get_backtest_current("000001.SZ", "2024-01-03 09:36")["last_price"] == 212
    bars = p.get_price(["600000.SH", "000001.SZ"], end_date="2024-01-03 09:36", count=2,
                       frequency="1m", fields=["close"], fq="post", panel=False)
    assert bars.groupby("code").close.agg(list).to_dict() == {
        "000001.XSHE": [208, 212], "600000.XSHG": [112, 126]}


@pytest.mark.parametrize("minutes,bad_time", [(10, "09:41"), (30, "10:01")])
def test_bad_opening_timestamp_is_not_silently_ignored(local_provider, minutes, bad_time):
    path = write_opening(local_provider, minutes)
    frame = pd.read_parquet(path)
    frame.loc[0, "time"] = pd.Timestamp("2024-01-03 " + bad_time)
    frame.to_parquet(path)
    with pytest.raises(LocalDataError, match="opening minute"):
        local_provider.get_backtest_current("600000.SH", "2024-01-03 09:36")


@pytest.mark.parametrize("clock,price", [
    ("09:30:59", 110), ("09:31", 151), ("09:34:59", 154), ("09:40", 160),
    ("09:41", 161), ("09:59:59", 179), ("10:00", 180), ("10:01", 115),
])
def test_open30_clock_and_matching(local_provider, clock, price):
    write_opening(local_provider)
    write_opening(local_provider, 30)
    now = DateTime.fromisoformat("2024-01-03 " + clock)
    set_option("backtest_price_fq", "post")
    api.set_current_context(Context(Portfolio(), now))
    assert api.get_current_data()["600000.XSHG"].last_price == price
    assert BacktestEngine()._resolve_base_exec_price("600000.XSHG", now, "post") == price
    assert local_provider.get_backtest_current("600000.SH", now, fq="pre")["last_price"] == price / 4
    assert local_provider.cache_manifest()["open10_dates"] == []


def test_open30_falls_back_by_symbol_and_timestamp(local_provider):
    add_second_stock(local_provider)
    write_opening(local_provider)
    path = write_opening(local_provider, 30)
    frame = pd.read_parquet(path)
    frame[~frame.time.dt.minute.isin([36, 45])].to_parquet(path)
    p = cached_provider(local_provider, ["600000.SH"])
    assert p.get_backtest_current("600000.SH", "2024-01-03 09:36")["last_price"] == 126
    assert p.get_backtest_current("600000.SH", "2024-01-03 09:37")["last_price"] == 157
    assert p.get_backtest_current("000001.SZ", "2024-01-03 09:37")["last_price"] == 212
    assert p.get_backtest_current("600000.SH", "2024-01-03 09:45")["last_price"] == 115
    bars = p.get_price(["600000.SH", "000001.SZ"], start_date="2024-01-03 09:35",
                       end_date="2024-01-03 09:37", frequency="1m", fields=["close"], fq="post", panel=False)
    assert bars.groupby("code").close.agg(list).to_dict() == {
        "000001.XSHE": [212], "600000.XSHG": [155, 126, 157]}
    assert p.cache_manifest()["open30_dates"] == p.cache_manifest()["open10_dates"] == ["2024-01-03"]


def test_open30_backfill_pinned_until_next_run_and_history_isolated(local_provider):
    write_opening(local_provider)
    kwargs = dict(security="600000.SH", end_date="2024-01-03 09:42", count=3, fq="post")
    old = cached_provider(local_provider)
    assert old.get_backtest_current("600000.SH", "2024-01-03 09:36")["last_price"] == 126
    write_opening(local_provider, 30)
    assert old.get_price(**kwargs, frequency="1m").close.tolist() == [128, 129, 130]
    assert old.cache_manifest()["open30_dates"] == []
    fresh = cached_provider(local_provider)
    assert fresh.get_price(**kwargs, frequency="minute").close.tolist() == [160, 161, 162]
    assert fresh.io_stats["minute_source_rows"] == 30
    all_day = fresh.get_price("600000.SH", start_date="2024-01-03", end_date="2024-01-03",
                              frequency="1m", fields=["close"], fq="post")
    assert all_day.close.tolist() == list(range(151, 181)) + [118]
    assert fresh.cache_manifest()["open10_dates"] == []
    # Three native bars at 09:42 also require the preceding trading day.
    assert fresh.get_price(**kwargs, frequency="5m").close.tolist() == [108, 112, 115]
    warm = cached_provider(local_provider)
    with patch("pandas.read_parquet", side_effect=AssertionError("unexpected reread")):
        assert warm.get_price(**kwargs, frequency="1m").close.tolist() == [160, 161, 162]
        assert warm.get_price(**kwargs, frequency="5m").close.tolist() == [108, 112, 115]


def write_full_day(provider):
    path = provider.root / "price/1m/2024-01-03.parquet"
    path.parent.mkdir(exist_ok=True)
    ticks = pd.date_range("2024-01-03 09:31", periods=120, freq="min").append(
        pd.date_range("2024-01-03 13:01", periods=120, freq="min"))
    frame = pd.DataFrame(dict(time=ticks, code="600000.XSHG", open=110, high=181, low=109,
                              close=[n / 10 for n in range(1200, 1440)], volume=10, money=1200,
                              high_limit=200, low_limit=50, paused=0))
    frame.iloc[::-1].to_parquet(path, index=False)
    return path


@pytest.mark.parametrize("clock,price", [
    ("09:30:59", 110), ("09:34:59", 120.3), ("09:35", 120.4), ("09:36", 120.5),
    ("10:00", 122.9), ("10:01", 123), ("11:30", 131.9), ("12:45", 131.9),
    ("13:00:59", 131.9), ("13:01", 132), ("13:34", 135.3), ("14:59:59", 143.8), ("15:00", 118),
])
def test_full_minute_clock_and_matching(local_provider, clock, price):
    write_full_day(local_provider)
    write_opening(local_provider, 30)
    write_opening(local_provider)
    now = DateTime.fromisoformat("2024-01-03 " + clock)
    set_option("backtest_price_fq", "post")
    api.set_current_context(Context(Portfolio(), now))
    assert api.get_current_data()["600000.XSHG"].last_price == price
    assert BacktestEngine()._resolve_base_exec_price("600000.XSHG", now, "post") == price
    assert local_provider.get_backtest_current("600000.SH", now, fq=None)["last_price"] == price / 4
    manifest = local_provider.cache_manifest()
    assert manifest["open30_dates"] == manifest["open10_dates"] == []


def test_full_minute_sparse_fallback_by_symbol_and_timestamp(local_provider):
    add_second_stock(local_provider)
    write_opening(local_provider)
    half = write_opening(local_provider, 30)
    full = write_full_day(local_provider)
    for path, missing in [(full, ["09:36", "09:37", "09:40"]), (half, ["09:37", "09:40"]),
                          (local_provider.root / "price/1m_open10/2024-01-03.parquet", ["09:40"])]:
        frame = pd.read_parquet(path)
        frame[~frame.time.dt.strftime("%H:%M").isin(missing)].to_parquet(path, index=False)
    p = cached_provider(local_provider, ["600000.SH"])
    for clock, expected in [("09:35", 120.4), ("09:36", 156), ("09:37", 127), ("09:40", 115)]:
        assert p.get_backtest_current("600000.SH", "2024-01-03 " + clock)["last_price"] == expected
    assert p.get_backtest_current("000001.SZ", "2024-01-03 09:36")["last_price"] == 212
    history = p.get_price(["600000.SH", "000001.SZ"], start_date="2024-01-03 09:35",
                          end_date="2024-01-03 09:40", frequency="1min", fields=["close", "volume"],
                          fq="post", panel=False)
    first = history[history.code == "600000.XSHG"]
    assert first.close.tolist() == [120.4, 156, 127, 120.7, 120.8, 115]
    assert first.volume.tolist() == [10, 100, 100, 10, 10, 1000]
    assert history[history.code == "000001.XSHE"].close.tolist() == [212, 215]


def test_full_minute_backfill_pinned_and_cache_isolated(local_provider):
    write_opening(local_provider, 30)
    old = cached_provider(local_provider)
    assert old.get_backtest_current("600000.SH", "2024-01-03 10:01")["last_price"] == 115
    write_full_day(local_provider)
    assert old.get_backtest_current("600000.SH", "2024-01-03 09:36")["last_price"] == 156
    assert old.cache_manifest()["full_1m_dates"] == []
    fresh = cached_provider(local_provider)
    kwargs = dict(security="600000.SH", start_date="2024-01-03", end_date="2024-01-03",
                  fields=["close"], fq="post")
    full = fresh.get_price(**kwargs, frequency="minute")
    assert len(full) == 240 and full.index.is_unique and full.index.is_monotonic_increasing
    assert fresh.cache_manifest()["full_1m_dates"] == ["2024-01-03"]
    assert fresh.io_stats["minute_source_rows"] == 240
    assert fresh.get_price(**kwargs, frequency="5m").close.tolist() == [112, 115, 118]
    warm = cached_provider(local_provider)
    with patch("pandas.read_parquet", side_effect=AssertionError("unexpected reread")):
        assert warm.get_price(**kwargs, frequency="5min").close.tolist() == [112, 115, 118]
        pd.testing.assert_frame_equal(warm.get_price(**kwargs, frequency="min"), full)


def test_full_minute_across_lunch_and_days_without_coarse_file(local_provider):
    write_full_day(local_provider)
    (local_provider.root / "price/5m/2024-01-03.parquet").unlink()
    kwargs = dict(security="600000.SH", count=3, frequency="1m", fields=["close"], fq="post")
    assert local_provider.get_price(**kwargs, end_date="2024-01-03 13:01").close.tolist() == [131.8, 131.9, 132]
    assert local_provider.get_price(**kwargs, end_date="2024-01-04 09:35").close.tolist() == [143.8, 143.9, 122]
    assert local_provider.get_backtest_current("600000.SH", "2024-01-03 13:00")["last_price"] == 131.9


@pytest.mark.parametrize("bad_time", ["09:30", "11:31", "13:00", "15:01"])
def test_full_minute_invalid_grid_rejected(local_provider, bad_time):
    path = write_full_day(local_provider)
    frame = pd.read_parquet(path)
    frame.loc[0, "time"] = pd.Timestamp("2024-01-03 " + bad_time)
    frame.to_parquet(path, index=False)
    with pytest.raises(LocalDataError, match="full-day minute"):
        local_provider.get_backtest_current("600000.SH", "2024-01-03 09:36")


def test_frames_calendar_and_metadata(local_provider):
    p = local_provider
    frame = p.get_price(["600000.XSHG", "000300.XSHG"], start_date="2024-01-02",
                        end_date="2024-01-03", fields=["close"], panel=False, fq="post")
    assert list(frame.columns) == ["time", "code", "close"]
    assert len(frame) == 4
    assert len(p.get_trade_days(end_date="2024-01-06", count=2)) == 2
    assert p.get_index_stocks("000300.SH", "2024-01-06") == ["600000.XSHG"]
    assert p.get_security_info("600000.SH", "2024-01-06")["display_name"] == "测试"
    assert p.get_price("000300.XSHG", end_date="2024-01-03", count=1, fq=None).close.iloc[0] == 118


def test_missing_partition_fails_through_public_api(local_provider):
    (local_provider.root / "price/daily/2024-01-03.parquet").unlink()
    with pytest.raises(LocalDataError, match="2024-01-03"):
        api.get_price("600000.XSHG", end_date="2024-01-03", count=1, fq="post")
    with pytest.raises(NotImplementedError):
        local_provider.get_price("600000.XSHG", end_date="2024-01-02", frequency="15m")


def test_missing_intraday_does_not_fall_back_to_close(local_provider):
    (local_provider.root / "price/5m/2024-01-03.parquet").unlink()
    with pytest.raises(LocalDataError):
        local_provider.get_backtest_current("600000.XSHG", DateTime(2024, 1, 3, 9, 35))


@pytest.mark.parametrize("corruption", ["factor", "date"])
def test_corrupt_partition_is_rejected(local_provider, corruption):
    path = local_provider.root / "price/daily/2024-01-03.parquet"
    frame = pd.read_parquet(path)
    if corruption == "factor":
        frame = frame.drop(columns="factor")
    else:
        frame["time"] = pd.Timestamp("2024-01-04")
    frame.to_parquet(path)
    with pytest.raises(LocalDataError):
        local_provider.get_price("600000.XSHG", end_date="2024-01-03", count=1, fq="post")


def test_paused_rows_and_fill_policy(local_provider):
    path = local_provider.root / "price/daily/2024-01-03.parquet"
    frame = pd.read_parquet(path)
    frame["paused"] = 1
    frame.to_parquet(path)
    kwargs = dict(security="600000.XSHG", end_date="2024-01-03", count=1, fq="post")
    assert local_provider.get_price(**kwargs, skip_paused=True).index[-1] == pd.Timestamp("2024-01-02")
    assert pd.isna(local_provider.get_price(**kwargs, fill_paused=False).close.iloc[-1])
    assert local_provider.get_backtest_current("600000.XSHG", DateTime(2024, 1, 3, 9, 30))["paused"]


def test_index_prefetch_is_sliced_and_return_values_are_isolated(local_provider):
    p = local_provider
    p.get_price("000300.XSHG", start_date="2024-01-02", end_date="2024-01-04", fq="post")
    with patch("pandas.read_parquet", side_effect=AssertionError("cached history should not reread files")):
        early = p.get_price("000300.XSHG", end_date="2024-01-02", count=1, fields=["close"], fq="post")
        assert early.close.tolist() == [108]
        early.iloc[0, 0] = -100
        again = p.get_price("000300.XSHG", end_date="2024-01-02", count=1, fields=["close"], fq="post")
        assert again.close.tolist() == [108]


def test_index_cache_never_fills_a_missing_day(local_provider):
    p = local_provider
    p.get_price("000300.XSHG", end_date="2024-01-04", count=1, fq="post")
    (p.root / "index_price/daily/000300.XSHG/2024-01-03.parquet").unlink()
    with pytest.raises(LocalDataError, match="2024-01-03"):
        p.get_price("000300.XSHG", end_date="2024-01-04", count=2, fq="post")


@pytest.mark.parametrize("frequency,security,opening,expected", [
    ("1d", "000300.XSHG", 0, 118),
    ("1m", "600000.XSHG", 0, 112),
    ("1m", "600000.XSHG", 10, 129),
    ("1m", "600000.XSHG", 30, 159),
    ("5m", "600000.XSHG", 30, 112),
])
def test_session_block_cache_keeps_time_boundary(local_provider, frequency, security, opening, expected):
    from bullet_trade.core.exceptions import FutureDataError
    from bullet_trade.data.backtest_session import (
        create_backtest_data_session, set_current_backtest_data_session, reset_current_backtest_data_session,
    )
    if opening:
        write_opening(local_provider, opening)
    session = create_backtest_data_session(overrides={"enabled": True, "price_block_cache_enabled": True},
        start_date=pd.Timestamp("2024-01-02"), end_date=pd.Timestamp("2024-01-04"),
        frequency="day", provider_name="mdhub")
    token = set_current_backtest_data_session(session)
    try:
        api.set_current_context(Context(Portfolio(), DateTime(2024, 1, 3, 15, 5)))
        set_option("avoid_future_data", True)
        end = "2024-01-03 15:00" if frequency == "1d" else "2024-01-03 09:39"
        kwargs = dict(security=security, end_date=end, count=1, fields=["close"], frequency=frequency, fq="post")
        result = api.get_price(**kwargs)
        assert result.close.iloc[-1] == expected
        result.iloc[-1, 0] = -100
        assert api.get_price(**kwargs).close.iloc[-1] == expected
        assert session.stats.cache_hits >= 1
        if frequency == "1m":
            api.set_current_context(Context(Portfolio(), DateTime(2024, 1, 3, 9, 39)))
            with pytest.raises(FutureDataError):
                api.get_price(**{**kwargs, "end_date": "2024-01-03 09:40"})
    finally:
        session.close()
        reset_current_backtest_data_session(token)


def test_engine_accounting_nav_and_t_plus_one(local_provider):
    from bullet_trade.core.orders import order
    from bullet_trade.core.scheduler import run_daily
    reports = []

    def buy(context):
        if context.current_dt.day == 2:
            order("600000.XSHG", 100)

    def sell_same_day(context):
        if context.current_dt.day == 2:
            order("600000.XSHG", -100)

    def report(context):
        reports.append(context.portfolio.total_value)

    def initialize(context):
        assert context.run_params["type"] == "full_backtest"
        assert context.run_params["run_type"] == "full_backtest"
        set_option("backtest_price_fq", "post")
        set_option("avoid_future_data", True)
        set_slippage(PriceRelatedSlippage(0))
        set_order_cost(OrderCost(open_commission=0, close_commission=0, close_tax=0, min_commission=0))
        run_daily(buy, "09:30")
        run_daily(sell_same_day, "09:35")
        run_daily(report, "15:05")

    # Network is disabled during the entire engine run.
    with patch("socket.socket.connect", side_effect=AssertionError("unexpected network")):
        engine = BacktestEngine(initialize=initialize, start_date="2024-01-02", end_date="2024-01-03",
                                initial_cash=100000, benchmark="000300.XSHG")
        results = engine.run()
    assert len(results["trades"]) == 1
    assert results["trades"][0].price == 100
    assert reports == [100800, 101800]  # callback sees current close, in post units
    assert engine.context.portfolio.total_value == 101800
    assert engine.context.portfolio.positions["600000.XSHG"].total_amount == 100
    assert not results["events"]  # no second dividend/share adjustment


def cached_provider(source, pool=None, cache_dir=None):
    return MDHubProvider({"data_dir": source.root, "candidate_codes": pool,
                          "cache_dir": cache_dir or source.root.parent / (source.root.name + "_cache")})


def add_second_stock(source):
    for directory in ("price/daily", "price/5m"):
        for path in (source.root / directory).glob("*.parquet"):
            original = pd.read_parquet(path)
            second = original.copy()
            second["code"] = "000001.XSHE"
            second["close"] += 100
            pd.concat([original, second], ignore_index=True).to_parquet(path)


def test_candidate_filter_and_pool_external_holdings(local_provider):
    add_second_stock(local_provider)
    p = cached_provider(local_provider, ["600000.SH"])
    when = DateTime(2024, 1, 3, 9, 39)
    assert p.get_backtest_current("600000.XSHG", when)["last_price"] == 112
    assert p.io_stats["minute_source_rows"] == 3
    assert p.get_backtest_current("000001.SZ", when)["last_price"] == 212
    assert p.io_stats["minute_source_rows"] == 9  # A separate full-source fallback view.
    assert p.io_stats["universe_fallback_requests"] == 1
    mixed = p.get_price(["600000.XSHG", "000001.XSHE"], start_date="2024-01-03 09:30",
                         end_date=when, frequency="5m", fields=["close"], fq="post", panel=False)
    assert dict(zip(mixed.code, mixed.close)) == {"600000.XSHG": 112, "000001.XSHE": 212}
    p.add_candidate_codes(["000001.SZ"])
    before = p.io_stats["universe_fallback_requests"]
    assert p.get_backtest_current("000001.XSHE", when)["last_price"] == 212
    assert p.io_stats["universe_fallback_requests"] == before


def test_persistent_cache_reuse_preserves_fq_and_completed_bar_boundary(local_provider):
    kwargs = dict(security="600000.XSHG", end_date="2024-01-03 09:39", count=2,
                  frequency="1m", fields=["close", "volume"], fq="post")
    cold = cached_provider(local_provider, ["600000.XSHG"])
    expected = cold.get_price(**kwargs)
    warm = cached_provider(local_provider, ["600000.XSHG"])
    with patch("pandas.read_parquet", side_effect=AssertionError("warm cache reread source")):
        result = warm.get_price(**kwargs)
        pd.testing.assert_frame_equal(result, expected, check_exact=True)
        assert result.index.tolist() == [pd.Timestamp("2024-01-02 15:00"), pd.Timestamp("2024-01-03 09:35")]
        raw = warm.get_price(**{**kwargs, "fq": None})
        assert raw.close.tolist() == [54, 28]
        assert raw.volume.tolist() == [2000, 4000]
        result.iloc[-1, 0] = -100
        assert warm.get_price(**kwargs).close.iloc[-1] == 112
        assert warm.get_backtest_current("600000.XSHG", DateTime(2024, 1, 3, 9, 34))["last_price"] == 110
        assert warm.get_backtest_current("600000.XSHG", DateTime(2024, 1, 3, 9, 39))["last_price"] == 112
    assert warm._persistent_cache.stats["hits"] == 4
    assert warm.io_stats["source_reads"] == 0


def test_source_rewrite_invalidates_across_runs_even_with_preserved_mtime(local_provider):
    kwargs = dict(security="600000.XSHG", end_date="2024-01-03", count=1, fq="post")
    assert cached_provider(local_provider).get_price(**kwargs).close.iloc[-1] == 118
    path = local_provider.root / "price/daily/2024-01-03.parquet"
    stamp = path.stat()
    frame = pd.read_parquet(path)
    frame["close"] = 999.0
    frame.to_parquet(path)
    os.utime(path, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
    fresh = cached_provider(local_provider)
    assert fresh.get_price(**kwargs).close.iloc[-1] == 999
    assert fresh._persistent_cache.stats["invalidations"] == 1


def test_deleted_source_cannot_be_hidden_by_disk_cache(local_provider):
    kwargs = dict(security="600000.XSHG", end_date="2024-01-03", count=1, fq="post")
    cached_provider(local_provider).get_price(**kwargs)
    (local_provider.root / "price/daily/2024-01-03.parquet").unlink()
    with pytest.raises(LocalDataError, match="2024-01-03"):
        cached_provider(local_provider).get_price(**kwargs)


@pytest.mark.parametrize("corruption", ["payload", "metadata", "partial"])
def test_corrupt_or_incomplete_disk_cache_rebuilds(local_provider, corruption):
    kwargs = dict(security="600000.XSHG", end_date="2024-01-03", count=1, fq="post")
    cold = cached_provider(local_provider)
    expected = cold.get_price(**kwargs)
    cache_dir = cold._persistent_cache.directory
    payload = next(cache_dir.rglob("*.arrow"))
    if corruption == "payload":
        payload.write_bytes(b"corrupted IPC")
    elif corruption == "metadata":
        payload.with_suffix(".json").write_text("invalid JSON")
    else:
        payload.with_suffix(".json").unlink()
    fresh = cached_provider(local_provider)
    pd.testing.assert_frame_equal(fresh.get_price(**kwargs), expected, check_exact=True)
    assert fresh.io_stats["source_reads"] == 1
    assert fresh._persistent_cache.stats["writes"] == 1


def test_cache_separates_data_roots_and_candidate_pools(local_provider):
    add_second_stock(local_provider)
    cold = cached_provider(local_provider, ["600000.XSHG"])
    kwargs = dict(end_date="2024-01-03 09:39", count=1, frequency="5m", fq="post")
    assert cold.get_price("600000.XSHG", **kwargs).close.iloc[-1] == 112
    other_pool = cached_provider(local_provider, ["000001.XSHE"])
    assert other_pool.get_price("000001.XSHE", **kwargs).close.iloc[-1] == 212
    assert other_pool.io_stats["minute_source_reads"] == 1
    another_root = local_provider.root.parent / (local_provider.root.name + "_second_source")
    shutil.copytree(local_provider.root, another_root)
    path = another_root / "price/5m/2024-01-03.parquet"
    frame = pd.read_parquet(path)
    frame.loc[frame.code == "600000.XSHG", "close"] = 888
    frame.to_parquet(path)
    second = MDHubProvider({"data_dir": another_root, "cache_dir": cold._persistent_cache.directory,
                           "candidate_codes": ["600000.XSHG"]})
    assert second.get_price("600000.XSHG", **kwargs).close.iloc[-1] == 888
    assert second._persistent_cache.stats["hits"] == 0


def test_cache_pipeline_version_change_rebuilds(local_provider, monkeypatch):
    kwargs = dict(security="600000.XSHG", end_date="2024-01-03", count=1, fq="post")
    cached_provider(local_provider).get_price(**kwargs)
    monkeypatch.setattr(MDHubFrameCache, "VERSION", MDHubFrameCache.VERSION + 1)
    fresh = cached_provider(local_provider)
    assert fresh.get_price(**kwargs).close.iloc[-1] == 118
    assert fresh._persistent_cache.stats["invalidations"] == 1


def test_concurrent_cache_builds_are_complete_and_reusable(local_provider):
    providers = [cached_provider(local_provider, ["600000.XSHG"]) for _ in range(2)]

    def read(provider):
        return provider.get_price("600000.XSHG", end_date="2024-01-03 09:39", count=1,
                                  frequency="5m", fields=["close"], fq="post")

    with ThreadPoolExecutor(max_workers=2) as executor:
        left, right = list(executor.map(read, providers))
    pd.testing.assert_frame_equal(left, right, check_exact=True)
    assert sum(p._persistent_cache.stats["writes"] for p in providers) == 2
    assert sum(p._persistent_cache.stats["hits"] for p in providers) == 2
    assert not list(providers[0]._persistent_cache.directory.rglob("*.tmp"))


def test_source_change_during_build_does_not_publish_cache(local_provider):
    provider = cached_provider(local_provider)
    original = pd.read_parquet

    def changed(path, *args, **kwargs):
        frame = original(path, *args, **kwargs)
        stat = Path(path).stat()
        os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000))
        return frame

    with patch("pandas.read_parquet", side_effect=changed), pytest.raises(RuntimeError, match="source changed"):
        provider.get_price("600000.XSHG", end_date="2024-01-03", count=1, fq="post")
    assert not list(provider._persistent_cache.directory.rglob("*.arrow"))


def test_empty_filtered_view_is_not_a_corrupt_source(local_provider):
    provider = cached_provider(local_provider, ["600999.XSHG"])
    result = provider.get_price("600999.XSHG", end_date="2024-01-03 09:39", count=1,
                                frequency="5m", fields=["close"], fq="post")
    assert result.empty
    assert provider.io_stats["universe_fallback_requests"] == 0
    warm = cached_provider(local_provider, ["600999.XSHG"])
    with patch("pandas.read_parquet", side_effect=AssertionError("empty view should reuse cache")):
        assert warm.get_price("600999.XSHG", end_date="2024-01-03 09:39", count=1,
                               frequency="5m", fields=["close"], fq="post").empty


def test_cache_write_failure_keeps_valid_source_results(local_provider):
    provider = cached_provider(local_provider)
    with patch.object(provider._persistent_cache, "_atomic_write", side_effect=PermissionError("read-only cache")):
        result = provider.get_price("600000.XSHG", end_date="2024-01-03", count=1, fq="post")
    assert result.close.iloc[-1] == 118
    assert provider._persistent_cache.stats["write_errors"] == 1
