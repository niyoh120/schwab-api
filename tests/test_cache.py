"""DuckDB candle-cache behavior tests (A1, A3–A10 acceptance points).

All tests run offline: a fake schwabdev client synthesizes deterministic
candles keyed by (symbol, interval, extended) with datetimes derived from the
requested window, and the cache gets an injectable clock anchored to a frozen
"today" (2026-01-05, a Monday, NY) so closed-period logic is deterministic.

Note on windows: bare dates parse as midnight UTC (existing endpoint
convention), i.e. 19:00 the previous evening in January NY — several tests use
explicit NY-offset datetimes to pin day boundaries unambiguously.
"""

from __future__ import annotations

import datetime
import json
import os
import unittest.mock
from typing import Any

import duckdb
import pytest
from fastapi.testclient import TestClient
from schwab_fakes import make_config, make_row

import schwab_api.cache as cache_mod
from schwab_api.cache import (
    ESTIMATED_BYTES_PER_CANDLE_ROW,
    MINUTE_CHUNK_DAYS,
    CandleCache,
    candle_day,
    contiguous_runs,
    extended_key,
    fill_chunks,
)
from schwab_api.config import Config
from schwab_api.main import create_app
from schwab_api.store import TokenStore

_NY = datetime.timezone(datetime.timedelta(hours=-5))  # EST — fixed offset is fine for January
_TODAY = datetime.date(2026, 1, 5)  # Monday
_NOW = datetime.datetime.combine(_TODAY, datetime.time(12, 0), tzinfo=datetime.timezone.utc)


def ny_midnight(day: datetime.date) -> datetime.datetime:
    return datetime.datetime(day.year, day.month, day.day, tzinfo=_NY)


def epoch_ms(moment: datetime.datetime) -> int:
    return int(moment.timestamp() * 1000)


def synth_candles(
    symbol: str, interval: str, extended: Any, start: datetime.datetime, end: datetime.datetime
) -> list[dict]:
    """Deterministic candles: NY-day bars inside [start, end), price keyed by bar time.

    The price embeds interval/extended tags so cross-key contamination is detectable.
    """
    per_day = 1 if interval in ("1d", "1w", "1M") else 3  # minute bars: 09:30/10:00/10:30 NY
    tag = {"1d": 10.0, "1w": 20.0, "1M": 30.0}.get(interval, 0.0)
    ext_tag = {None: 0.0, True: 0.5, False: 0.25}[extended]
    out = []
    day = candle_day(epoch_ms(start))
    last_day = candle_day(epoch_ms(end) - 1)
    while day <= last_day:
        base = datetime.datetime.combine(day, datetime.time(9, 30), tzinfo=_NY)
        for i in range(per_day):
            moment = base + datetime.timedelta(minutes=30 * i)
            if moment < start or moment >= end:
                continue
            price = 100.0 + tag + ext_tag + moment.timestamp() / 1e9
            out.append(
                {
                    "open": round(price - 0.1, 8),
                    "high": round(price + 0.1, 8),
                    "low": round(price - 0.2, 8),
                    "close": round(price, 8),
                    "volume": 1000 + i,
                    "datetime": epoch_ms(moment),
                }
            )
        day += datetime.timedelta(days=1)
    return sorted(out, key=lambda c: c["datetime"])


class FakeResp:
    def __init__(self, payload: dict, status_code: int):
        self.payload = payload
        self.status_code = status_code
        self.headers = {"content-type": "application/json"}

    @property
    def content(self) -> bytes:
        return json.dumps(self.payload).encode()

    def json(self) -> dict:
        return json.loads(self.content)


class CacheFakeClient:
    """Records price_history calls; synthesizes candles from the requested window."""

    def __init__(self, status_code: int = 200):
        self.calls: list[tuple[str, dict]] = []
        self.status_code = status_code

    def price_history(self, **kwargs):
        self.calls.append(("price_history", kwargs))
        if self.status_code != 200:
            return FakeResp({"error": "upstream"}, self.status_code)
        interval = {
            ("minute", 1): "1m",
            ("minute", 5): "5m",
            ("daily", 1): "1d",
            ("weekly", 1): "1w",
            ("monthly", 1): "1M",
        }[(kwargs["frequencyType"], kwargs["frequency"])]
        start = kwargs["startDate"] or (_NOW - datetime.timedelta(days=365))
        end = kwargs["endDate"] or _NOW
        candles = synth_candles(kwargs["symbol"], interval, kwargs["needExtendedHoursData"], start, end)
        return FakeResp({"candles": candles, "symbol": kwargs["symbol"].upper(), "empty": not candles}, 200)


class StubManager:
    def __init__(self, fake):
        self._fake = fake

    def get(self):
        return self._fake

    def reset(self):
        pass


def cache_app(fake, cache_dir, max_mb=1024.0, api_key=None) -> TestClient:
    config = make_config(cache_dir=str(cache_dir), cache_max_mb=max_mb, api_key=api_key)
    store = TokenStore(str(cache_dir / "tokens.db"))
    store.write(make_row())
    app = create_app(config=config, store=store)
    app.state.clients = StubManager(fake)
    if app.state.candle_cache is not None:
        app.state.candle_cache.now = lambda: _NOW  # injectable clock: frozen "today"
    return TestClient(app)


def hist(client, **params):
    base = {"symbol": "AAPL", "interval": "1m", "start": "2025-12-30", "end": "2026-01-02"}
    return client.get("/api/v1/equity/price/historical", params={**base, **params})


def data_calls(fake):
    return [kwargs for _, kwargs in fake.calls]


# ---- config (A1) ----------------------------------------------------------------


def test_cache_dir_defaults_to_cwd_relative_cache_resolved_absolute():
    config = Config.from_env({"SCHWAB_APP_KEY": "k", "SCHWAB_APP_SECRET": "s"})
    assert os.path.isabs(config.cache_dir)
    assert config.cache_dir == os.path.abspath("cache")


def test_cache_dir_expands_tilde():
    config = Config.from_env({"SCHWAB_APP_KEY": "k", "SCHWAB_APP_SECRET": "s", "SCHWAB_CACHE_DIR": "~/my-cache"})
    assert config.cache_dir == os.path.abspath(os.path.expanduser("~/my-cache"))


def test_cache_max_mb_defaults_to_1024_and_zero_is_valid():
    assert Config.from_env({"SCHWAB_APP_KEY": "k", "SCHWAB_APP_SECRET": "s"}).cache_max_mb == 1024
    assert (
        Config.from_env({"SCHWAB_APP_KEY": "k", "SCHWAB_APP_SECRET": "s", "SCHWAB_CACHE_MAX_MB": "0"}).cache_max_mb == 0
    )


@pytest.mark.parametrize("raw", ["-1", "abc", "nan", "inf", "-inf", "1e400"])
def test_cache_max_mb_rejects_invalid_values(raw):
    with pytest.raises(ValueError):
        Config.from_env({"SCHWAB_APP_KEY": "k", "SCHWAB_APP_SECRET": "s", "SCHWAB_CACHE_MAX_MB": raw})


# ---- helpers: runs / chunking / keys (A6, A7 basis) ------------------------------


def test_contiguous_runs_and_minute_chunking():
    days = [datetime.date(2026, 1, d) for d in (2, 5, 6, 7, 12, 13, 26)]
    assert contiguous_runs(days) == [
        [datetime.date(2026, 1, 2)],
        [datetime.date(2026, 1, d) for d in (5, 6, 7)],
        [datetime.date(2026, 1, 12), datetime.date(2026, 1, 13)],
        [datetime.date(2026, 1, 26)],
    ]
    long_run = [datetime.date(2026, 1, 1) + datetime.timedelta(days=i) for i in range(MINUTE_CHUNK_DAYS + 15)]
    chunks = fill_chunks("1m", contiguous_runs(long_run))
    assert [len(c) for c in chunks] == [MINUTE_CHUNK_DAYS, 15]
    # daily/weekly/monthly fills are never chunked
    assert fill_chunks("1d", [long_run]) == [long_run]


def test_extended_key_distinguishes_none_true_false():
    assert len({extended_key(None), extended_key(True), extended_key(False)}) == 3


# ---- bypass paths (A2/A3/A4) ------------------------------------------------------


def test_missing_start_is_exact_bypass(tmp_path):
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path) as client:
        response = client.get("/api/v1/equity/price/historical", params={"symbol": "AAPL", "interval": "1d"})
        assert response.status_code == 200
        assert "X-Cache" not in response.headers  # byte-for-byte today's passthrough
        assert len(data_calls(fake)) == 1
        expected = synth_candles("AAPL", "1d", None, _NOW - datetime.timedelta(days=365), _NOW)
        assert response.json()["candles"] == expected


def test_today_only_range_bypasses(tmp_path):
    # NY day of 2026-01-05T00:00-05:00 is today -> nothing fully closed in range
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path) as client:
        response = hist(client, start="2026-01-05T00:00:00-05:00")
        assert response.headers["X-Cache"] == "BYPASS"
        assert len(data_calls(fake)) == 1
        cache = client.app.state.candle_cache
        assert cache.all_covered_days() == set()


def test_future_start_bypasses(tmp_path):
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path) as client:
        response = hist(client, start="2026-01-06")
        assert response.headers["X-Cache"] == "BYPASS"
        assert client.app.state.candle_cache.all_covered_days() == set()


def test_weekly_current_week_bypasses_but_prior_week_caches(tmp_path):
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path) as client:
        # 1w: current week (started Mon 2026-01-05 NY) is open -> BYPASS
        assert hist(client, interval="1w", start="2026-01-06").headers["X-Cache"] == "BYPASS"
        # week of Dec 29..Jan 2 is fully closed -> cacheable
        assert hist(client, interval="1w", start="2025-12-29", end="2026-01-02").headers["X-Cache"] == "MISS"
        assert client.app.state.candle_cache.all_covered_days("AAPL") == {
            datetime.date(2025, 12, d) for d in (28, 29, 30, 31)
        } | {datetime.date(2026, 1, 1)}


def test_monthly_current_month_bypasses_but_prior_month_caches(tmp_path):
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path) as client:
        # 1M: current month (Jan 2026) is open -> BYPASS
        assert hist(client, interval="1M", start="2026-01-06").headers["X-Cache"] == "BYPASS"
        assert hist(client, interval="1M", start="2025-12-01", end="2025-12-31").headers["X-Cache"] == "MISS"
        # NY days of Dec 1..Dec 31 00:00 UTC span Nov 30 .. Dec 30
        assert client.app.state.candle_cache.all_covered_days("AAPL") == {
            datetime.date(2025, 11, 30),
            *(datetime.date(2025, 12, d) for d in range(1, 31)),
        }


def test_tail_days_never_cached_and_refetched_live(tmp_path):
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path) as client:
        assert hist(client).headers["X-Cache"] == "MISS"
        cache = client.app.state.candle_cache
        assert all(day < _TODAY for day in cache.all_covered_days("AAPL"))  # A4: nothing on/after today


# ---- HIT / MISS / PARTIAL (A3, A5, A12) --------------------------------------------


def test_first_miss_then_zero_upstream_hit(tmp_path):
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path) as client:
        first = hist(client)
        assert first.status_code == 200
        assert first.headers["X-Cache"] == "MISS"
        fills = data_calls(fake)
        assert len(fills) == 2  # split-reference 1d + fill
        assert fills[0]["frequencyType"] == "daily"  # split reference establishment

        fake.calls.clear()
        second = hist(client)
        assert second.headers["X-Cache"] == "HIT"
        assert data_calls(fake) == []  # zero data calls on the same NY day
        assert second.json() == first.json()  # identical Schwab-shaped payload
        body = second.json()
        assert set(body) == {"candles", "symbol", "empty"}
        assert body["symbol"] == "AAPL" and body["empty"] is False
        dts = [c["datetime"] for c in body["candles"]]
        assert dts == sorted(dts) and len(dts) == len(set(dts))
        assert all(set(c) == {"open", "high", "low", "close", "volume", "datetime"} for c in body["candles"])


def test_new_ny_day_triggers_single_split_validation_call(tmp_path):
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path) as client:
        assert hist(client).headers["X-Cache"] == "MISS"
        fake.calls.clear()
        # advance the injected clock to the next NY day
        client.app.state.candle_cache.now = lambda: _NOW + datetime.timedelta(days=1)
        assert hist(client).headers["X-Cache"] == "HIT"
        calls = data_calls(fake)
        assert len(calls) == 1 and calls[0]["frequencyType"] == "daily"  # only the ref validation
        # further requests the same NY day validate no more
        fake.calls.clear()
        assert hist(client).headers["X-Cache"] == "HIT"
        assert data_calls(fake) == []


def test_partial_only_fetches_missing_days(tmp_path):
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path) as client:
        assert hist(client).headers["X-Cache"] == "MISS"  # covers NY days Dec 29..Jan 1
        fake.calls.clear()
        # widen to Dec 28..Jan 4 (NY days of bare dates): only missing days fill
        partial = hist(client, start="2025-12-29", end="2026-01-05")
        assert partial.headers["X-Cache"] == "PARTIAL"
        calls = data_calls(fake)
        assert len(calls) == 2  # two runs: [Dec 28], [Jan 2..Jan 4]; no live tail (end < cutoff epoch)
        assert calls[0]["startDate"] == ny_midnight(datetime.date(2025, 12, 28))
        assert calls[0]["endDate"] == ny_midnight(datetime.date(2025, 12, 29))
        assert calls[1]["startDate"] == ny_midnight(datetime.date(2026, 1, 2))
        assert calls[1]["endDate"] == ny_midnight(datetime.date(2026, 1, 5))
        # merged response covers the whole requested range, ascending
        dts = [c["datetime"] for c in partial.json()["candles"]]
        assert dts == sorted(dts)
        assert min(dts) >= epoch_ms(datetime.datetime(2025, 12, 29, tzinfo=datetime.timezone.utc))
        assert max(dts) <= epoch_ms(datetime.datetime(2026, 1, 5, tzinfo=datetime.timezone.utc))


def test_response_filtered_to_requested_window(tmp_path):
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path) as client:
        assert hist(client).headers["X-Cache"] == "MISS"
        # narrower window: cached candles outside [start, end] are filtered out
        narrow = hist(client, start="2025-12-30", end="2025-12-31")
        assert narrow.headers["X-Cache"] == "HIT"
        dts = [c["datetime"] for c in narrow.json()["candles"]]
        assert all(
            epoch_ms(datetime.datetime(2025, 12, 30, tzinfo=datetime.timezone.utc))
            <= dt
            <= epoch_ms(datetime.datetime(2025, 12, 31, tzinfo=datetime.timezone.utc))
            for dt in dts
        )


# ---- granularity (A6) ----------------------------------------------------------------


def test_interval_extended_and_symbol_case_do_not_share_cache(tmp_path):
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path) as client:
        assert hist(client, interval="5m", extended="true").headers["X-Cache"] == "MISS"
        # same days, different extended -> MISS again (distinct cache key)
        assert hist(client, interval="5m", extended="false").headers["X-Cache"] == "MISS"
        assert hist(client, interval="5m").headers["X-Cache"] == "MISS"
        # same key -> HIT; symbol case-insensitive shares cache
        assert hist(client, interval="5m", extended="true").headers["X-Cache"] == "HIT"
        assert hist(client, symbol="aapl", interval="5m", extended="true").headers["X-Cache"] == "HIT"
        # extended flag forwarded to Schwab unchanged on each original fill
        fills = [k for k in data_calls(fake) if k["frequencyType"] == "minute"]
        assert {k["needExtendedHoursData"] for k in fills} == {True, False, None}
        cache = client.app.state.candle_cache
        assert cache.count_candles("aapl") == cache.count_candles("AAPL") > 0


# ---- zero-candle days (A5) -------------------------------------------------------------


def test_zero_candle_days_marked_covered_not_refetched(tmp_path):
    holiday = datetime.date(2026, 1, 1)

    class HolidayClient(CacheFakeClient):
        """Drops Jan 1 (New Year) candles, as Schwab would for a market holiday."""

        def price_history(self, **kwargs):
            resp = super().price_history(**kwargs)
            candles = [
                c
                for c in resp.payload["candles"]
                if datetime.datetime.fromtimestamp(c["datetime"] / 1000, tz=_NY).date() != holiday
            ]
            resp.payload = {**resp.payload, "candles": candles, "empty": not candles}
            return resp

    fake = HolidayClient()
    with cache_app(fake, tmp_path) as client:
        assert hist(client).headers["X-Cache"] == "MISS"
        days = client.app.state.candle_cache.all_covered_days("AAPL")
        assert holiday in days  # zero-candle day recorded as covered
        fake.calls.clear()
        assert hist(client).headers["X-Cache"] == "HIT"
        assert data_calls(fake) == []  # holiday not refetched


# ---- upstream failure (A8) ----------------------------------------------------------------


def test_non_200_during_fill_stores_nothing_and_passes_through(tmp_path):
    class FlakyClient(CacheFakeClient):
        def price_history(self, **kwargs):
            if kwargs["frequencyType"] == "minute":
                return FakeResp({"error": "rate limited"}, 429)
            return super().price_history(**kwargs)

    fake = FlakyClient()
    with cache_app(fake, tmp_path) as client:
        response = hist(client)
        assert response.status_code == 429
        assert json.loads(response.content) == {"error": "rate limited"}
        assert response.headers["X-Cache"] == "BYPASS"
        cache = client.app.state.candle_cache
        assert cache.all_covered_days() == set() and cache.count_candles() == 0


def test_upstream_exception_maps_502(tmp_path):
    from requests.exceptions import ConnectTimeout

    class BoomClient(CacheFakeClient):
        def price_history(self, **kwargs):
            if kwargs["frequencyType"] != "daily":
                raise ConnectTimeout("boom")
            return super().price_history(**kwargs)

    fake = BoomClient()
    with cache_app(fake, tmp_path) as client:
        response = hist(client)
        assert response.status_code == 502
        assert "schwab api request failed" in response.json()["detail"]
        assert client.app.state.candle_cache.all_covered_days() == set()


# ---- split detection (A10) -------------------------------------------------------------------


def test_split_mismatch_purges_whole_symbol_and_refetches(tmp_path):
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path) as client:
        assert hist(client).headers["X-Cache"] == "MISS"
        cache = client.app.state.candle_cache
        candles_before = cache.count_candles()
        assert candles_before > 0
        # advance one NY day; upstream now serves a 2:1 split (halved OHLC)
        client.app.state.candle_cache.now = lambda: _NOW + datetime.timedelta(days=1)

        class SplitClient(CacheFakeClient):
            def price_history(self, **kwargs):
                resp = super().price_history(**kwargs)
                resp.payload = {
                    **resp.payload,
                    "candles": [
                        {**c, "close": round(c["close"] / 2, 8), "open": round(c["open"] / 2, 8)}
                        for c in resp.payload["candles"]
                    ],
                }
                return resp

        split_fake = SplitClient()
        client.app.state.clients = StubManager(split_fake)
        response = hist(client)
        assert response.status_code == 200
        calls = data_calls(split_fake)
        assert calls[0]["frequencyType"] == "daily"  # validation of the old reference
        assert calls[1]["frequencyType"] == "daily"  # re-establish reference after purge
        assert calls[2]["frequencyType"] == "minute"  # rebuild fill of the whole requested range
        assert calls[2]["startDate"] == ny_midnight(datetime.date(2025, 12, 29))
        assert calls[2]["endDate"] == ny_midnight(datetime.date(2026, 1, 2))
        # refilled with the new (halved) prices: same row count, new values
        assert cache.count_candles() == candles_before
        expected = synth_candles(
            "AAPL", "1m", None, ny_midnight(datetime.date(2025, 12, 30)), ny_midnight(datetime.date(2026, 1, 3))
        )
        assert response.json()["candles"][0]["close"] == pytest.approx(expected[0]["close"] / 2)


def test_split_match_only_updates_validation_day(tmp_path):
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path) as client:
        assert hist(client).headers["X-Cache"] == "MISS"
        cache = client.app.state.candle_cache
        ref = cache.get_reference("AAPL")
        assert ref is not None
        candles_before = cache.count_candles()
        assert candles_before > 0
        client.app.state.candle_cache.now = lambda: _NOW + datetime.timedelta(days=1)
        assert hist(client).headers["X-Cache"] == "HIT"
        assert cache.get_reference("AAPL").validated_on == _TODAY + datetime.timedelta(days=1)
        assert cache.get_reference("AAPL").ref_day == ref.ref_day
        assert cache.get_reference("AAPL").ref_close == ref.ref_close  # untouched on match
        assert cache.count_candles() == candles_before  # nothing purged (captured before request)


def test_split_reference_absent_daily_response_bypasses(tmp_path):
    class EmptyDailyClient(CacheFakeClient):
        def price_history(self, **kwargs):
            resp = super().price_history(**kwargs)
            if kwargs["frequencyType"] == "daily":
                resp.payload = {"candles": [], "symbol": kwargs["symbol"].upper(), "empty": True}
            return resp

    fake = EmptyDailyClient()
    with cache_app(fake, tmp_path) as client:
        response = hist(client)
        assert response.headers["X-Cache"] == "BYPASS"
        assert client.app.state.candle_cache.all_covered_days() == set()


# ---- eviction (A9) ----------------------------------------------------------------------------


def test_lru_eviction_under_tiny_limit(tmp_path, monkeypatch):
    """Tiny limit forces eviction of least-recently-accessed coverage rows."""
    monkeypatch.setattr(cache_mod, "EVICTION_BATCH_ROWS", 4)
    cache = CandleCache(str(tmp_path / "cache"), max_mb=0.003, now_fn=lambda: _NOW)  # 3072B -> target 19 rows
    ext_true, ext_false, ext_any = extended_key(True), extended_key(False), extended_key(None)
    days = [
        datetime.date(2025, 12, 29),
        datetime.date(2025, 12, 30),
        datetime.date(2025, 12, 31),
        datetime.date(2026, 1, 1),
    ]
    candles = [(epoch_ms(ny_midnight(day)) + i * 60_000, 1.0, 2.0, 0.5, 1.5, 100 + i) for day in days for i in range(3)]
    for ext in (ext_true, ext_false, ext_any):
        cache.store_fill("AAPL", "5m", ext, days, candles, _NOW)
    assert cache.count_candles() == 36
    # age everything, then touch only the extended=true rows: they must survive
    now2 = _NOW + datetime.timedelta(days=1)
    cache.covered_days("AAPL", "5m", ext_true, days[0], days[-1], touch=now2)
    evicted = cache.enforce_limit()
    assert evicted > 0
    target_rows = int(0.003 * 1024 * 1024 * 0.9 // ESTIMATED_BYTES_PER_CANDLE_ROW)
    assert cache.count_candles() <= target_rows
    remaining = cache.all_covered_days("AAPL")
    assert remaining and remaining <= set(days)
    # survivors are the touched (recently accessed) days; their candles remain readable
    for day in remaining:
        start = epoch_ms(ny_midnight(day))
        assert cache.read_candles("AAPL", "5m", ext_true, start, start + 86_400_000 - 1)
    cache.close()


def test_eviction_is_key_scoped_not_day_scoped(tmp_path, monkeypatch):
    """F1 regression: evicting one symbol's rows must not delete other symbols' days.

    10 symbols x 4 shared calendar days, each symbol filled at a distinct
    timestamp so LRU order is deterministic; only AAPL is re-served (touched).
    Under the old day-scoped DELETE (WHERE day IN ...), other symbols lost
    partial day coverage; key-scoped eviction removes whole tuples only.
    """
    monkeypatch.setattr(cache_mod, "EVICTION_BATCH_ROWS", 4)
    cache = CandleCache(str(tmp_path / "cache"), max_mb=0.003, now_fn=lambda: _NOW)  # target 19 rows of 120
    ext = extended_key(None)
    days = [
        datetime.date(2025, 12, 29),
        datetime.date(2025, 12, 30),
        datetime.date(2025, 12, 31),
        datetime.date(2026, 1, 1),
    ]
    candles = [(epoch_ms(ny_midnight(day)) + i * 60_000, 1.0, 2.0, 0.5, 1.5, 100 + i) for day in days for i in range(3)]
    symbols = ["AAPL", "MSFT", "GOOG", "AMZN", "TSLA", "META", "NVDA", "AMD", "INTC", "NFLX"]
    for i, symbol in enumerate(symbols):
        cache.store_fill(symbol, "5m", ext, days, candles, _NOW + datetime.timedelta(seconds=i))
    assert cache.count_candles() == 10 * 12
    # serve only AAPL: its rows become the most recently accessed
    now2 = _NOW + datetime.timedelta(seconds=60)
    cache.covered_days("AAPL", "5m", ext, days[0], days[-1], touch=now2)
    evicted = cache.enforce_limit()
    assert evicted > 0
    target_rows = int(0.003 * 1024 * 1024 * 0.9 // ESTIMATED_BYTES_PER_CANDLE_ROW)
    assert cache.count_candles() <= target_rows
    # the just-served symbol survives completely...
    assert cache.all_covered_days("AAPL") == set(days)
    # ...and every other symbol either keeps ALL its days or was fully evicted —
    # a partial day subset would mean day-scoped deletion (the F1 bug)
    for symbol in symbols[1:]:
        remaining_days = cache.all_covered_days(symbol)
        assert remaining_days in (set(days), set()), f"{symbol}: partial eviction {remaining_days}"
    cache.close()


def test_oversized_single_fill_is_never_evicted_immediately(tmp_path, monkeypatch):
    """F3 regression: one fill larger than the whole cap stays; eviction refuses the loop."""
    monkeypatch.setattr(cache_mod, "EVICTION_BATCH_ROWS", 4)
    cache = CandleCache(str(tmp_path / "cache"), max_mb=0.000001, now_fn=lambda: _NOW)  # ~1MB -> target 6 rows
    ext = extended_key(None)
    days = [datetime.date(2025, 12, 29) + datetime.timedelta(days=i) for i in range(3)]
    candles = [(epoch_ms(ny_midnight(day)) + i * 60_000, 1.0, 2.0, 0.5, 1.5, 100 + i) for day in days for i in range(5)]
    cache.store_fill("AAPL", "5m", ext, days, candles, _NOW)
    assert cache.count_candles() == 15
    cache.enforce_limit(keep_after=_NOW)  # must terminate without dropping the fresh batch
    assert cache.all_covered_days("AAPL") == set(days)
    assert cache.count_candles() == 15
    cache.close()


# ---- purge endpoint (A11) -----------------------------------------------------------------------


def test_purge_endpoint_empty_symbol_rejected_422(tmp_path):
    """symbol= (empty) must not fall through to purge-everything (F5 guard)."""
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path) as client:
        assert hist(client).headers["X-Cache"] == "MISS"
        cache = client.app.state.candle_cache
        days_before = len(cache.all_covered_days())
        assert days_before > 0
        response = client.delete("/api/v1/cache", params={"symbol": ""})
        assert response.status_code == 422
        assert len(cache.all_covered_days()) == days_before  # nothing purged
        # omitted symbol still purges everything
        assert client.delete("/api/v1/cache").json()["deleted_days"] == days_before


def test_purge_endpoint_symbol_and_all(tmp_path):
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path) as client:
        assert hist(client).headers["X-Cache"] == "MISS"
        assert hist(client, symbol="MSFT").headers["X-Cache"] == "MISS"
        cache = client.app.state.candle_cache
        aapl_days = len(cache.all_covered_days("AAPL"))
        msft_days = len(cache.all_covered_days("MSFT"))
        assert aapl_days > 0 and msft_days > 0
        r = client.delete("/api/v1/cache", params={"symbol": "aapl"})  # case-insensitive
        assert r.status_code == 200
        assert r.json() == {"deleted_days": aapl_days, "caching_enabled": True}
        assert cache.all_covered_days("AAPL") == set()
        assert len(cache.all_covered_days("MSFT")) == msft_days
        r = client.delete("/api/v1/cache")
        assert r.json()["deleted_days"] == msft_days
        assert cache.all_covered_days() == set()
        assert cache.count_candles() == 0


def test_purge_endpoint_respects_api_key(tmp_path):
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path, api_key="sekrit") as client:
        assert client.delete("/api/v1/cache").status_code == 401
        assert client.delete("/api/v1/cache", headers={"X-API-Key": "sekrit"}).status_code == 200


def test_purge_endpoint_when_cache_disabled(tmp_path):
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path, max_mb=0) as client:
        r = client.delete("/api/v1/cache")
        assert r.status_code == 200
        assert r.json() == {"deleted_days": 0, "caching_enabled": False}


# ---- cache disabled == today's behavior (A2) -------------------------------------------------------


def test_cache_disabled_passthrough_no_duckdb_file(tmp_path):
    fake = CacheFakeClient()
    with cache_app(fake, tmp_path, max_mb=0) as client:
        response = hist(client)
    assert response.status_code == 200
    assert "X-Cache" not in response.headers  # byte-for-byte today's passthrough
    assert len(data_calls(fake)) == 1
    assert not (tmp_path / "candles.duckdb").exists()


# ---- app wiring (A13) ------------------------------------------------------------------------------


def test_cache_wired_at_startup_and_closed_on_shutdown(tmp_path):
    fake = CacheFakeClient()
    client = cache_app(fake, tmp_path)
    cache = client.app.state.candle_cache
    assert isinstance(cache, CandleCache)
    with client:
        pass  # lifespan runs; shutdown closes the DuckDB connection
    with pytest.raises(duckdb.Error):
        cache.count_candles()  # connection closed


def test_cache_open_failure_disables_cache(tmp_path, caplog):
    fake = CacheFakeClient()
    with unittest.mock.patch("schwab_api.main.CandleCache", side_effect=RuntimeError("disk on fire")):
        with caplog.at_level("ERROR", logger="schwab_api.main"):
            client = cache_app(fake, tmp_path)
    assert client.app.state.candle_cache is None
    assert "disk on fire" in caplog.text  # error logged, service degrades gracefully
    with client:
        response = hist(client)
        assert response.status_code == 200
        assert "X-Cache" not in response.headers  # exact passthrough, no cache headers
        assert len(data_calls(fake)) == 1


def test_default_app_uses_configured_cache_dir(tmp_path):
    fake = CacheFakeClient()
    config = make_config(cache_dir=str(tmp_path / "cache"), cache_max_mb=64)
    store = TokenStore(str(tmp_path / "tokens.db"))
    store.write(make_row())
    app = create_app(config=config, store=store)
    app.state.clients = StubManager(fake)
    app.state.candle_cache.now = lambda: _NOW
    with TestClient(app) as client:
        assert hist(client).headers["X-Cache"] == "MISS"
    assert (tmp_path / "cache" / "candles.duckdb").exists()
