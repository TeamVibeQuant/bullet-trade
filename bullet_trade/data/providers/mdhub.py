"""Offline reader for mdhub's date-partitioned, post-adjusted Parquet data.

No SDK fallback, network access, synthetic one-minute bars or forward filling.
Minute aliases prefer full 1m, then 1m_open30, 1m_open10 and completed 5m.
Explicit five-minute requests always use the native five-minute partitions.
"""

from collections import Counter, OrderedDict
from datetime import date, datetime, time
from pathlib import Path
import hashlib
import json
import os

import numpy as np
import pandas as pd

from .base import DataProvider
from .mdhub_cache import MDHubFrameCache


class LocalDataError(FileNotFoundError):
    """A required local partition, instrument or field is missing/invalid."""


class MDHubProvider(DataProvider):
    name = "mdhub"
    strict_data = True
    # Bar count and last completed minute (inclusive), highest priority first.
    MINUTE_WINDOWS = {"1m": (240, time(15)), "1m_open30": (30, time(10)), "1m_open10": (10, time(9, 40))}
    DEFAULT_FIELDS = ["open", "close", "high", "low", "volume", "money"]
    PRICE_FIELDS = {"open", "close", "high", "low", "avg", "pre_close",
                    "high_limit", "low_limit", "price"}

    def __init__(self, config=None):
        config = config or {}
        self.root = Path(config.get("data_dir") or os.environ.get(
            "MDHUB_DATA_DIR", "/home/shengli/code/mdhub/data")).expanduser().resolve()
        self._daily_cache = OrderedDict()
        self._minute_cache = OrderedDict()
        self._minute_sources_by_day = {}
        self._minute_reads = {name: set() for name in self.MINUTE_WINDOWS}
        index_root = self.root / "index_price/daily"
        self._index_codes = frozenset(p.name for p in index_root.iterdir() if p.is_dir()) if index_root.is_dir() else frozenset()
        self._index_tables = {}
        self._calendar = None
        self._candidate_codes = None
        self._candidate_hash = None
        self.io_stats = Counter()
        cache_dir = config.get("cache_dir")
        self._persistent_cache = MDHubFrameCache(cache_dir, self.root) if cache_dir else None
        self.configure_universe(config.get("candidate_codes"))
        self.auth()

    def configure_universe(self, codes):
        """I/O hint only. Explicit requests outside this set always use a full view."""
        self._candidate_codes = None if codes is None else frozenset(self._code(code) for code in codes)
        self._candidate_hash = None if codes is None else hashlib.sha256(
            json.dumps(sorted(self._candidate_codes)).encode()).hexdigest()
        self._minute_cache.clear()

    def add_candidate_codes(self, codes):
        if self._candidate_codes is not None:
            self.configure_universe(self._candidate_codes.union(codes))

    def cache_manifest(self):
        io_keys = ("source_reads", "source_rows", "minute_source_reads", "minute_source_rows",
                   "memory_hits", "universe_fallback_requests")
        disk_keys = ("hits", "misses", "writes", "invalidations", "corruptions", "write_errors",
                     "unavailable", "bytes_read", "bytes_written")
        return dict(candidate_count=None if self._candidate_codes is None else len(self._candidate_codes),
                    candidate_sha256=self._candidate_hash, universe_filter_enabled=self._candidate_codes is not None,
                    full_1m_dates=sorted(self._minute_reads["1m"]),
                    open30_dates=sorted(self._minute_reads["1m_open30"]),
                    open10_dates=sorted(self._minute_reads["1m_open10"]),
                    cache_dir=str(self._persistent_cache.directory) if self._persistent_cache else None,
                    io={key: self.io_stats[key] for key in io_keys},
                    persistent={key: self._persistent_cache.stats[key] for key in disk_keys} if self._persistent_cache else {})

    def auth(self, *args, **kwargs):
        calendar = self.root / "trading_calendar.txt"
        if not calendar.is_file():
            raise LocalDataError(f"mdhub trading calendar missing: {calendar}")
        if self._calendar is None:
            self._calendar = pd.DatetimeIndex(pd.to_datetime(
                calendar.read_text().splitlines())).sort_values().unique()
            self._calendar_datetimes = tuple(self._calendar.to_pydatetime())

    @staticmethod
    def _code(code):
        stem, _, suffix = str(code).partition(".")
        return stem + "." + {"SH": "XSHG", "SZ": "XSHE", "BJ": "XBJ"}.get(suffix, suffix)

    @staticmethod
    def _end(value):
        if value is None:
            raise ValueError("mdhub requires an explicit end_date")
        ts = pd.Timestamp(value)
        if isinstance(value, date) and not isinstance(value, datetime) or (
            isinstance(value, str) and len(value) == 10
        ):
            ts = ts.normalize() + pd.Timedelta(hours=15)
        return ts

    def _read(self, relative, minute=False, selection=None):
        cache = self._minute_cache if minute else self._daily_cache
        view = dict(columns="all", frequency=relative.parent.name if minute else "daily_or_metadata",
                    price_basis="untransformed_mdhub_source_post", sorted_by="code,time",
                    universe=self._candidate_hash if selection is not None else None)
        key = (str(relative), view["universe"])
        if key not in cache:
            path = self.root / relative
            if not path.is_file():
                raise LocalDataError(f"mdhub partition missing: {path}")
            build = lambda: self._read_source(relative, minute, selection)
            frame = self._persistent_cache.get(relative, view, build) if self._persistent_cache else build()
            cache[key] = frame
            if len(cache) > (2 if minute else 512):
                cache.popitem(last=False)
        else:
            self.io_stats["memory_hits"] += 1
        cache.move_to_end(key)
        return cache[key]

    def _read_source(self, relative, minute, selection):
        path = self.root / relative
        filters = [("code", "in", sorted(selection))] if selection is not None else None
        frame = pd.read_parquet(path, filters=filters)
        self.io_stats["source_reads"] += 1
        self.io_stats["source_rows"] += len(frame)
        if minute:
            self.io_stats["minute_source_reads"] += 1
            self.io_stats["minute_source_rows"] += len(frame)
        if relative.parts[0] in {"price", "index_price"}:
            required = {"time", "code", *self.DEFAULT_FIELDS}
            if relative.parts[0] == "price":
                required.update({"paused", "high_limit", "low_limit"})
                if not minute:
                    required.add("factor")
            missing = required - set(frame.columns)
            # A valid source partition can legitimately have no rows in this pool.
            source_empty = frame.empty and selection is None
            if frame.empty and selection is not None:
                import pyarrow.parquet as pq
                source_empty = pq.read_metadata(path).num_rows == 0
            if missing or source_empty:
                raise LocalDataError(f"mdhub invalid partition {path}; missing fields: {sorted(missing)}")
        if "time" in frame:
            frame["time"] = pd.to_datetime(frame["time"])
            if not (frame["time"].dt.normalize() == pd.Timestamp(path.stem)).all():
                raise LocalDataError(f"mdhub dates do not match partition: {path}")
            window = self.MINUTE_WINDOWS.get(relative.parent.name)
            if window:
                minutes, _ = window
                grid = pd.date_range(f"{path.stem} 09:31", periods=min(120, minutes), freq="min")
                if minutes == 240:
                    grid = grid.append(pd.date_range(f"{path.stem} 13:01", periods=120, freq="min"))
                if not frame["time"].isin(grid).all():
                    label = "full-day" if minutes == 240 else "opening"
                    raise LocalDataError(f"mdhub invalid {label} minute timestamps: {path}")
            if frame.duplicated(["code", "time"]).any():
                raise LocalDataError(f"mdhub duplicate code/time rows: {path}")
            frame = frame.sort_values(["code", "time"]).set_index("code", drop=False)
        return frame

    def _minute_sources(self, day):
        # Pin the choice on first access so a background backfill cannot switch
        # a trading day's price source between callbacks or history requests.
        stamp = day.strftime("%Y-%m-%d")
        if stamp not in self._minute_sources_by_day:
            self._minute_sources_by_day[stamp] = tuple(
                (name, minutes, last) for name, (minutes, last) in self.MINUTE_WINDOWS.items()
                if (self.root / "price" / name / f"{stamp}.parquet").is_file()
            )
        return self._minute_sources_by_day[stamp]

    def _day(self, day, code=None, frequency="daily", required_codes=None):
        minute = frequency != "daily"
        stamp = pd.Timestamp(day).strftime("%Y-%m-%d")
        if code in self._index_codes:
            if minute:
                raise NotImplementedError(f"mdhub has no intraday index bars for {code}")
            relative = Path("index_price/daily") / code / f"{stamp}.parquet"
        else:
            relative = Path("price") / frequency / f"{stamp}.parquet"
        selection = None
        requested = set(required_codes or ([code] if code else []))
        if minute and self._candidate_codes is not None and requested:
            if requested.issubset(self._candidate_codes):
                selection = self._candidate_codes
            else:
                # Whitelisted/initial holdings and any other pool-external symbol are
                # read from the complete source, never silently omitted by the hint.
                self.io_stats["universe_fallback_requests"] += 1
        frame = self._read(relative, minute=minute, selection=selection)
        if frequency in self._minute_reads:
            self._minute_reads[frequency].add(stamp)
        return frame

    def _calendar_bounds(self, start_date=None, end_date=None, count=None):
        if start_date is not None and count is not None:
            raise ValueError("start_date and count are mutually exclusive")
        left = 0 if start_date is None else int(self._calendar.searchsorted(pd.Timestamp(start_date).normalize()))
        right = len(self._calendar) if end_date is None else int(self._calendar.searchsorted(pd.Timestamp(end_date).normalize(), side="right"))
        if count is not None:
            if count <= 0:
                raise ValueError("count must be positive")
            left = max(left, right - count)
        return left, right

    def get_trade_days(self, start_date=None, end_date=None, count=None):
        left, right = self._calendar_bounds(start_date, end_date, count)
        return list(self._calendar_datetimes[left:right])

    def _asof_day(self, value):
        _, right = self._calendar_bounds(end_date=value)
        if not right:
            raise LocalDataError(f"mdhub calendar has no date at or before {value}")
        return self._calendar[right - 1]

    def get_all_securities(self, types="stock", date=None):
        day = self._asof_day(date).strftime("%Y-%m-%d")
        result = self._read(Path("all_securities") / f"{day}.parquet")
        kinds = [types] if isinstance(types, str) else list(types or [])
        if kinds:
            result = result[result["type"].isin(kinds)]
        return result.copy()

    def get_security_info(self, security, date=None):
        code = self._code(security)
        if code in self._index_codes:
            return {"type": "index", "display_name": code}
        securities = self.get_all_securities(date=date)
        if code not in securities.index:
            raise LocalDataError(f"mdhub security metadata missing: {code} at {date}")
        info = securities.loc[code].to_dict()
        for field in ("start_date", "end_date"):
            info[field] = pd.Timestamp(info[field]).date()
        return info

    def get_index_stocks(self, index_symbol, date=None):
        day = self._asof_day(date).strftime("%Y-%m-%d")
        path = self.root / "index_stocks" / self._code(index_symbol) / f"{day}.txt"
        if not path.is_file():
            raise LocalDataError(f"mdhub index constituents missing: {path}")
        return path.read_text().splitlines()

    def _adjust(self, frame, fq, reference):
        result = frame.copy()
        if "factor" not in result:
            result["factor"] = 1.0  # Index points are not adjusted.
        factors = pd.to_numeric(result["factor"], errors="coerce")
        if not (np.isfinite(factors) & (factors > 0)).all():
            raise LocalDataError("mdhub invalid adjustment factor")
        if fq == "post":
            return result
        if fq is None or fq == "none":
            divisor = factors
            result["factor"] = 1.0
        elif fq == "pre":
            refs = {}
            day = self._asof_day(reference)
            for code in result["code"].unique():
                if code in self._index_codes:
                    refs[code] = 1.0
                else:
                    daily = self._day(day)
                    if code not in daily.index:
                        raise LocalDataError(f"mdhub reference factor missing: {code} {day.date()}")
                    refs[code] = float(daily.loc[code, "factor"])
            divisor = result["code"].map(refs)
            if not (np.isfinite(divisor) & (divisor > 0)).all():
                raise LocalDataError("mdhub invalid reference adjustment factor")
            result["factor"] = factors / divisor
        else:
            raise ValueError(f"Unsupported adjustment: {fq}")
        for field in self.PRICE_FIELDS.intersection(result.columns):
            result[field] = result[field] / divisor
        # mdhub/JQ post-adjusted volume is inverse-adjusted; turnover is invariant.
        if "volume" in result:
            result["volume"] = result["volume"] * divisor
        return result

    def _index_history(self, code, days):
        """Assemble each requested index partition once; never fill missing dates."""
        cached = self._index_tables.get(code)
        missing = days if cached is None else days.difference(cached.index)
        additions = []
        for day in missing:
            frame = self._day(day, code)
            if len(frame) != 1 or code not in frame.index:
                raise LocalDataError(f"mdhub invalid index partition: {code} {day.date()}")
            additions.append(frame.reset_index(drop=True))
        if additions:
            extra = pd.concat(additions, ignore_index=True).set_index("time", drop=False)
            extra["factor"] = 1.0
            cached = extra if cached is None else pd.concat([cached, extra])
            self._index_tables[code] = cached = cached.sort_index()
        if cached is None:
            return pd.DataFrame()
        # Cache may contain later dates from prefetch, but only requested days escape.
        return cached.loc[days].reset_index(drop=True)

    @staticmethod
    def _select_codes(frame, codes):
        available = [code for code in codes if code in frame.index]
        return frame.loc[available].reset_index(drop=True)

    def _minute_history(self, day, codes, start, end, prefer_minute):
        def select(frequency):
            return self._select_codes(self._day(day, frequency=frequency, required_codes=codes), codes)

        if not prefer_minute:
            return select("5m")

        if end < day + pd.Timedelta(hours=9, minutes=31):
            return pd.DataFrame()
        frames = []
        covered = False
        for name, minutes, last_clock in self._minute_sources(day):
            last = pd.Timestamp.combine(day.date(), last_clock)
            if start is not None and start > last:
                continue
            bars = select(name)
            frames.append(bars)
            # Validated unique timestamps make a full window sufficient for
            # every shorter window, including on earlier days of a count query.
            if len(bars) == minutes * len(codes):
                covered = minutes == 240 or end.floor("min") <= last
                break
        if not covered:
            frames.append(select("5m"))
        if len(frames) == 1:
            return frames[0]
        return pd.concat(frames, ignore_index=True).drop_duplicates(["code", "time"], keep="first")

    def get_price(self, security, start_date=None, end_date=None, frequency="daily",
                  fields=None, skip_paused=False, fq="pre", count=None, panel=True,
                  fill_paused=True, pre_factor_ref_date=None, prefer_engine=False,
                  force_no_engine=False):
        if start_date is not None and count is not None:
            raise ValueError("start_date and count are mutually exclusive")
        if count is not None and count <= 0:
            raise ValueError("count must be positive")
        freq = frequency.lower()
        prefer_minute = freq in {"1m", "1min", "minute", "min"}
        minute = prefer_minute or freq in {"5m", "5min"}
        if not minute and freq not in {"daily", "day", "1d", "d"}:
            raise NotImplementedError(f"mdhub supports daily, 1m and completed 5m bars, not {frequency}")
        start = pd.Timestamp(start_date) if start_date is not None else None
        end = self._end(end_date)
        codes = list(dict.fromkeys([self._code(security)] if isinstance(security, str) else [self._code(c) for c in security]))
        fields = list(fields or self.DEFAULT_FIELDS)
        left, right = self._calendar_bounds(start_date, end)
        days = self._calendar[left:right]
        # Daily partitions contain all securities. Scan backwards for count queries,
        # stopping once EACH requested instrument has enough rows (including pauses).
        frames, totals = [], {c: 0 for c in codes}
        if codes and not minute and all(code in self._index_codes for code in codes):
            selected_days = days[-count:] if count is not None else days
            frames = [self._index_history(code, selected_days) for code in codes]
            days = days[:0]
        groups = {}
        for code in codes:
            key = code if code in self._index_codes else "stocks"
            groups.setdefault(key, []).append(code)
        for day in reversed(days) if count is not None else days:
            for group, members in groups.items():
                if minute and group == "stocks":
                    selected = self._minute_history(day, members, start, end, prefer_minute)
                else:
                    frame = self._day(day, members[0] if group != "stocks" else None, "5m" if minute else "daily")
                    selected = self._select_codes(frame, members)
                if selected.empty:
                    continue
                if group != "stocks":
                    selected["factor"] = 1.0
                if minute:
                    selected = selected[selected["time"] <= end]
                    if start is not None:
                        selected = selected[selected["time"] >= start]
                    if not selected.empty:
                        daily = self._day(day)
                        selected["factor"] = selected["code"].map(daily["factor"])
                if skip_paused and "paused" in selected:
                    selected = selected[selected["paused"] == 0]
                frames.append(selected)
                if len(members) == 1:
                    totals[members[0]] += len(selected)
                else:
                    for code, size in selected["code"].value_counts(sort=False).items():
                        totals[code] += size
            if count is not None and all(n >= count for n in totals.values()):
                break
        if not frames or all(f.empty for f in frames):
            result = pd.DataFrame(columns=["time", "code"] + fields)
        else:
            result = pd.concat(frames, ignore_index=True).sort_values(["time", "code"])
            if count is not None:
                result = result.tail(count) if len(codes) == 1 else result.groupby("code", sort=False).tail(count)
            result = self._adjust(result, fq, pre_factor_ref_date or end)
            if not fill_paused and "paused" in result:
                price_fields = list(self.PRICE_FIELDS.intersection(result.columns))
                result.loc[result["paused"] != 0, price_fields] = np.nan
            missing = set(fields) - set(result.columns)
            if missing:
                raise LocalDataError(f"mdhub missing fields {sorted(missing)} for {codes}")
            result = result[["time", "code"] + fields]
        if isinstance(security, str):
            return result.set_index("time")[fields]
        if not panel:
            return result.reset_index(drop=True)
        return result.pivot(index="time", columns="code", values=fields)

    def _last_bar(self, code, now, day, frequency):
        frame = self._day(day, code, frequency)
        if code not in frame.index:
            return None
        bars = frame.loc[[code]]
        offset = int(bars["time"].searchsorted(now, side="right"))
        return bars.iloc[offset - 1] if offset else None

    def _intraday_price(self, code, now, day, day_open):
        """Use only completed bars. Never substitute a future close for a missing bar."""
        clock = now.time()
        if time(9, 31) <= clock < time(15) and code not in self._index_codes:
            # The 11:30 close remains current until the first afternoon bar completes.
            if time(11, 30) <= clock < time(13, 1):
                now = day + pd.Timedelta(hours=11, minutes=30)
            minute = now.floor("min")
            latest = None
            for name, _, last_clock in self._minute_sources(day):
                if minute.time() > last_clock:
                    continue
                bar = self._last_bar(code, now, day, name)
                if bar is None:
                    continue
                if bar["time"] == minute:
                    return bar["close"]
                # A sparse partition must not hide a newer completed bar.
                if latest is None or bar["time"] > latest["time"]:
                    latest = bar
            if latest is not None and latest["time"] >= now.floor("5min"):
                return latest["close"]
        if clock < time(9, 35):
            return day_open
        bar = self._last_bar(code, now, day, "5m")
        if bar is None:
            raise LocalDataError(f"mdhub completed 5m quote missing: {code} {now}")
        return bar["close"]

    def get_backtest_current(self, security, current_dt, fq="post"):
        """Known quote at the clock time: previous close, open, completed bar or close."""
        code, now = self._code(security), pd.Timestamp(current_dt)
        day = self._asof_day(now)
        daily = self._day(day, code)
        if code not in daily.index:
            raise LocalDataError(f"mdhub daily quote missing: {code} {day.date()}")
        if fq == "post":
            return self._post_current(code, now, day, daily.loc[code])
        row = daily.loc[[code]].reset_index(drop=True)
        if time(9, 30) <= now.time() < time(15):
            row["close"] = self._intraday_price(code, now, day, row["open"].iloc[0])
        meta = self._adjust(row, fq, day).iloc[0]
        if now.time() < time(9, 30):
            previous = self.get_trade_days(end_date=day - pd.Timedelta(days=1), count=1)
            price = self.get_price(code, end_date=previous[0], count=1, fields=["close"],
                                   fq=fq, pre_factor_ref_date=day)["close"].iloc[-1]
        else:
            price = meta["close"]
        if not np.isfinite(price) or price <= 0:
            raise LocalDataError(f"mdhub invalid quote: {code} {now}")
        return dict(last_price=float(price), high_limit=float(meta.get("high_limit", 0)),
                    low_limit=float(meta.get("low_limit", 0)), paused=bool(meta.get("paused", False)))

    def _post_current(self, code, now, day, meta):
        """Native post quotes need a scalar lookup, not a history DataFrame pipeline."""
        factor = float(meta.get("factor", 1.0))
        if not np.isfinite(factor) or factor <= 0:
            raise LocalDataError(f"mdhub invalid adjustment factor: {code} {day.date()}")
        if now.time() < time(9, 30):
            previous = self._asof_day(day - pd.Timedelta(days=1))
            frame = self._day(previous, code)
            if code in frame.index:
                previous_factor = float(frame.loc[code].get("factor", 1.0))
                if not np.isfinite(previous_factor) or previous_factor <= 0:
                    raise LocalDataError(f"mdhub invalid adjustment factor: {code} {previous.date()}")
                price = frame.loc[code, "close"]
            else:
                price = self.get_price(code, end_date=previous, count=1, fields=["close"], fq="post")["close"].iloc[-1]
        elif now.time() < time(15):
            price = self._intraday_price(code, now, day, meta["open"])
        else:
            price = meta["close"]
        if not np.isfinite(price) or price <= 0:
            raise LocalDataError(f"mdhub invalid quote: {code} {now}")
        return dict(last_price=float(price), high_limit=float(meta.get("high_limit", 0)),
                    low_limit=float(meta.get("low_limit", 0)), paused=bool(meta.get("paused", False)))

    def get_split_dividend(self, security, start_date=None, end_date=None):
        # Post-adjusted accounting already includes corporate-action price adjustments.
        # Raw-price cash/share ledgers require an additional corporate-actions dataset.
        from ...core.settings import get_settings
        if get_settings().options.get("backtest_price_fq") != "post":
            raise NotImplementedError("mdhub backtests require backtest_price_fq='post'; no corporate-actions ledger is available")
        return []
