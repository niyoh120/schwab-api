"""Local DuckDB cache for ``GET /api/v1/equity/price/historical``.

Design summary (user-approved; details in README):

- Granularity: (symbol uppercased, interval, extended exactly as passed —
  None/True/False are distinct keys —, America/New_York calendar day of the
  candle datetime).
- Only fully closed periods are cached: minute/daily bars of days strictly
  before today (NY), weekly bars of weeks ended before the current week,
  monthly bars of months before the current month. The open tail is fetched
  live on every request and never stored.
- Storage: one ``candles.duckdb`` file with a coverage row per cached
  (symbol, interval, extended, day) — including zero-candle days — plus the
  candle rows and a per-symbol split reference (daily close). Schwab price
  history is split-adjusted (not dividend-adjusted) and a split rewrites the
  symbol's whole history, so the reference is re-validated at most once per NY
  day before cached data is served; a mismatch purges everything of that
  symbol and the cache rebuilds from scratch.
- Size bound: estimated as candle rows x ``ESTIMATED_BYTES_PER_CANDLE_ROW``;
  above the configured limit the least-recently-accessed coverage days (with
  their candles) are evicted until <= 90% of the limit.
- Concurrency: a single DuckDB connection guarded by a ``threading.Lock``; the
  lock is never held across Schwab calls; inserts are idempotent (ON CONFLICT).
"""

from __future__ import annotations

import datetime
import logging
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterator
from zoneinfo import ZoneInfo

import duckdb
import requests
from fastapi import HTTPException, Response
from fastapi.responses import JSONResponse

logger = logging.getLogger(__name__)

_NY = ZoneInfo("America/New_York")

#: Intervals whose candles are minute bars — fill windows are chunked for these.
MINUTE_INTERVALS = frozenset({"1m", "5m", "10m", "15m", "30m"})
#: Max calendar days per Schwab fill call for minute intervals: Schwab caps one
#: response at 40,000 candles (~33 trading days with extended hours), so 20
#: calendar days of 1-minute bars (~19k candles) stay safely below the cap.
MINUTE_CHUNK_DAYS = 20
#: Fixed per-row byte estimate for size accounting: 5 OHLC/volume numeric
#: columns (40B) + epoch-ms bigint (8B) + symbol/interval/extended strings and
#: the day date (~40B) plus DuckDB tuple/row-group overhead (~56B). Deliberately
#: rounded high so the configured MB cap errs toward early eviction.
ESTIMATED_BYTES_PER_CANDLE_ROW = 144
#: Evict until the estimated size is at or below this share of the limit.
EVICTION_TARGET_RATIO = 0.9
#: How many least-recently-accessed coverage rows to evict per loop step.
EVICTION_BATCH_ROWS = 200
#: Calendar-day window fetched when (re-)establishing a symbol's split reference.
REFERENCE_WINDOW_DAYS = 10
#: Relative tolerance for the daily-close split check (splits move closes far
#: more than this; ordinary same-day refreshes move it by 0).
CLOSE_RELATIVE_TOLERANCE = 1e-6

#: (epoch_ms, open, high, low, close, volume)
Candle = tuple[int, float, float, float, float, int]

_SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS coverage (
        symbol VARCHAR NOT NULL,
        interval VARCHAR NOT NULL,
        extended VARCHAR NOT NULL,
        day DATE NOT NULL,
        fetched_at TIMESTAMPTZ NOT NULL,
        last_access TIMESTAMPTZ NOT NULL,
        PRIMARY KEY (symbol, interval, extended, day)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS candles (
        symbol VARCHAR NOT NULL,
        interval VARCHAR NOT NULL,
        extended VARCHAR NOT NULL,
        day DATE NOT NULL,
        datetime BIGINT NOT NULL,
        open DOUBLE NOT NULL,
        high DOUBLE NOT NULL,
        low DOUBLE NOT NULL,
        close DOUBLE NOT NULL,
        volume BIGINT NOT NULL,
        PRIMARY KEY (symbol, interval, extended, datetime)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS split_reference (
        symbol VARCHAR NOT NULL PRIMARY KEY,
        ref_day DATE NOT NULL,
        ref_close DOUBLE NOT NULL,
        validated_on DATE NOT NULL
    )
    """,
)

_COVERAGE_SELECT = "SELECT day FROM coverage WHERE symbol = ? AND interval = ? AND extended = ? AND day BETWEEN ? AND ?"
_COVERAGE_TOUCH = (
    "UPDATE coverage SET last_access = ? WHERE symbol = ? AND interval = ? AND extended = ? AND day BETWEEN ? AND ?"
)
_COVERAGE_UPSERT = (
    "INSERT INTO coverage (symbol, interval, extended, day, fetched_at, last_access) VALUES (?, ?, ?, ?, ?, ?) "
    "ON CONFLICT DO UPDATE SET last_access = excluded.last_access"
)
_CANDLE_UPSERT = (
    "INSERT INTO candles (symbol, interval, extended, day, datetime, open, high, low, close, volume) "
    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
    "ON CONFLICT DO UPDATE SET open = excluded.open, high = excluded.high, low = excluded.low, "
    "close = excluded.close, volume = excluded.volume"
)
_CANDLES_SELECT = (
    "SELECT datetime, open, high, low, close, volume FROM candles "
    "WHERE symbol = ? AND interval = ? AND extended = ? AND datetime BETWEEN ? AND ? ORDER BY datetime"
)


@dataclass(frozen=True)
class SplitReference:
    """Per-symbol daily-close anchor used to detect split rewrites of history."""

    symbol: str
    ref_day: datetime.date
    ref_close: float
    validated_on: datetime.date


# ---- calendar helpers (America/New_York is the market's day boundary) --------


def ny_midnight(day: datetime.date) -> datetime.datetime:
    """Midnight (00:00 America/New_York) of ``day`` as an aware datetime."""
    return datetime.datetime(day.year, day.month, day.day, tzinfo=_NY)


def ny_day(moment: datetime.datetime) -> datetime.date:
    """America/New_York calendar date of an aware moment."""
    return moment.astimezone(_NY).date()


def epoch_ms(moment: datetime.datetime) -> int:
    return int(moment.timestamp() * 1000)


def ms_to_datetime(value_ms: int) -> datetime.datetime:
    return datetime.datetime.fromtimestamp(value_ms / 1000, tz=datetime.timezone.utc)


def candle_day(value_ms: int) -> datetime.date:
    """NY calendar day of a candle datetime (epoch ms)."""
    return ny_day(ms_to_datetime(value_ms))


def cache_cutoff(interval: str, today_ny: datetime.date) -> datetime.datetime:
    """NY midnight starting the first NOT fully closed period for ``interval``.

    Cacheable days are strictly before this moment's NY date: minute/daily bars
    of days before today; weekly bars of weeks ended before the current week
    (strictly before this week's Monday); monthly bars of months before the
    current month (strictly before the 1st).
    """
    if interval == "1w":
        first_open_day = today_ny - datetime.timedelta(days=today_ny.weekday())
    elif interval == "1M":
        first_open_day = today_ny.replace(day=1)
    else:
        first_open_day = today_ny
    return ny_midnight(first_open_day)


def extended_key(extended: bool | None) -> str:
    """Stable storage key for the extended flag; None/True/False are distinct."""
    if extended is None:
        return "any"
    return "true" if extended else "false"


def day_range(start: datetime.date, end: datetime.date) -> Iterator[datetime.date]:
    day = start
    while day <= end:
        yield day
        day += datetime.timedelta(days=1)


def contiguous_runs(days: list[datetime.date]) -> list[list[datetime.date]]:
    """Group sorted days into contiguous calendar-day runs (fill unit)."""
    runs: list[list[datetime.date]] = []
    for day in days:
        if runs and day == runs[-1][-1] + datetime.timedelta(days=1):
            runs[-1].append(day)
        else:
            runs.append([day])
    return runs


def fill_chunks(interval: str, runs: list[list[datetime.date]]) -> list[list[datetime.date]]:
    """Map runs to Schwab fill calls; minute intervals chunk runs to <= 20 days."""
    chunks: list[list[datetime.date]] = []
    for run in runs:
        if interval not in MINUTE_INTERVALS or len(run) <= MINUTE_CHUNK_DAYS:
            chunks.append(run)
            continue
        for i in range(0, len(run), MINUTE_CHUNK_DAYS):
            chunks.append(run[i : i + MINUTE_CHUNK_DAYS])
    return chunks


# ---- storage -----------------------------------------------------------------


class CandleCache:
    """DuckDB-backed candle cache; all access serialized through one lock."""

    def __init__(
        self,
        cache_dir: str,
        max_mb: float,
        now_fn: Callable[[], datetime.datetime] | None = None,
    ) -> None:
        self._dir = Path(cache_dir)
        self._dir.mkdir(parents=True, exist_ok=True)
        self._max_bytes = max_mb * 1024 * 1024
        self._now_fn = now_fn or (lambda: datetime.datetime.now(datetime.timezone.utc))
        self._lock = threading.Lock()
        self._conn = duckdb.connect(str(self._dir / "candles.duckdb"))
        for statement in _SCHEMA_STATEMENTS:
            self._conn.execute(statement)

    @property
    def enabled(self) -> bool:
        return self._max_bytes > 0

    def now(self) -> datetime.datetime:
        return self._now_fn()

    def close(self) -> None:
        self._conn.close()

    # ---- coverage / candles ------------------------------------------------

    def covered_days(
        self,
        symbol: str,
        interval: str,
        extended: str,
        start: datetime.date,
        end: datetime.date,
        touch: datetime.datetime | None = None,
    ) -> set[datetime.date]:
        """Covered days intersecting [start, end]; bumps last_access when ``touch`` given."""
        with self._lock:
            rows = self._conn.execute(_COVERAGE_SELECT, [symbol, interval, extended, start, end]).fetchall()
            if touch is not None:
                self._conn.execute(_COVERAGE_TOUCH, [touch, symbol, interval, extended, start, end])
        return {row[0] for row in rows}

    def read_candles(self, symbol: str, interval: str, extended: str, start_ms: int, end_ms: int) -> list[Candle]:
        with self._lock:
            return self._conn.execute(_CANDLES_SELECT, [symbol, interval, extended, start_ms, end_ms]).fetchall()

    def store_fill(
        self,
        symbol: str,
        interval: str,
        extended: str,
        days: list[datetime.date],
        candles: list[Candle],
        now: datetime.datetime,
    ) -> None:
        """Mark ``days`` covered (zero-candle days included) and upsert ``candles``.

        Idempotent under concurrent duplicate fills: coverage keeps the original
        fetched_at, candles refresh their values via ON CONFLICT.
        """
        with self._lock:
            self._conn.executemany(
                _COVERAGE_UPSERT,
                [(symbol, interval, extended, day, now, now) for day in days],
            )
            if candles:
                self._conn.executemany(
                    _CANDLE_UPSERT,
                    [
                        (symbol, interval, extended, candle_day(c[0]), c[0], c[1], c[2], c[3], c[4], c[5])
                        for c in candles
                    ],
                )

    # ---- size bound ----------------------------------------------------------

    def enforce_limit(self, keep_after: datetime.datetime | None = None) -> int:
        """LRU-evict coverage rows (with candles) until <= target; returns rows evicted.

        Selection is by full primary key (symbol, interval, extended, day), so
        eviction of one key never touches other keys sharing the same calendar
        days. ``keep_after`` (the in-flight store_fill timestamp, passed by
        ``serve_historical``) protects rows written by the current batch: a
        single fill larger than the whole cap must not be nuked immediately,
        even though the limit cannot be reached — the loop then stops with a
        warning instead.
        """
        if not self.enabled:
            return 0
        target_rows = int(self._max_bytes * EVICTION_TARGET_RATIO // ESTIMATED_BYTES_PER_CANDLE_ROW)
        evicted = 0
        with self._lock:
            while True:
                (total,) = self._conn.execute("SELECT count(*) FROM candles").fetchone()
                if total <= target_rows:
                    break
                # LIMIT-bound CTAS (parameters allowed); the keep_after filter
                # excludes the just-inserted batch when one is in flight.
                cutoff = keep_after or datetime.datetime.max.replace(tzinfo=datetime.timezone.utc)
                self._conn.execute(
                    "CREATE OR REPLACE TEMP TABLE evict_keys AS "
                    "SELECT symbol, interval, extended, day FROM coverage "
                    "WHERE last_access < ? ORDER BY last_access, day LIMIT ?",
                    [cutoff, EVICTION_BATCH_ROWS],
                )
                (selected,) = self._conn.execute("SELECT count(*) FROM evict_keys").fetchone()
                if selected == 0:
                    # Only the in-flight batch remains; the limit is unreachable.
                    logger.warning(
                        "candle cache above size target (%d rows > %d) but the only "
                        "coverage left is the in-flight fill; leaving it in place",
                        total,
                        target_rows,
                    )
                    break
                self._conn.execute(
                    "DELETE FROM candles WHERE (symbol, interval, extended, day) IN "
                    "(SELECT symbol, interval, extended, day FROM evict_keys)"
                )
                self._conn.execute(
                    "DELETE FROM coverage WHERE (symbol, interval, extended, day) IN "
                    "(SELECT symbol, interval, extended, day FROM evict_keys)"
                )
                evicted += selected
        if evicted:
            logger.info("candle cache LRU-evicted %d coverage rows (estimated size above limit)", evicted)
        return evicted

    # ---- purge -----------------------------------------------------------------

    def purge(self, symbol: str | None = None) -> int:
        """Delete one symbol (all intervals/extended) or everything; returns coverage days removed."""
        with self._lock:
            if symbol:
                sym = symbol.upper()
                (count,) = self._conn.execute("SELECT count(*) FROM coverage WHERE symbol = ?", [sym]).fetchone()
                self._conn.execute("DELETE FROM candles WHERE symbol = ?", [sym])
                self._conn.execute("DELETE FROM coverage WHERE symbol = ?", [sym])
            else:
                (count,) = self._conn.execute("SELECT count(*) FROM coverage").fetchone()
                self._conn.execute("DELETE FROM candles")
                self._conn.execute("DELETE FROM coverage")
        return count

    # ---- split reference ---------------------------------------------------------

    def get_reference(self, symbol: str) -> SplitReference | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT symbol, ref_day, ref_close, validated_on FROM split_reference WHERE symbol = ?", [symbol]
            ).fetchone()
        if row is None:
            return None
        return SplitReference(symbol=row[0], ref_day=row[1], ref_close=row[2], validated_on=row[3])

    def set_reference(self, symbol: str, ref_day: datetime.date, ref_close: float, validated_on: datetime.date) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO split_reference (symbol, ref_day, ref_close, validated_on) VALUES (?, ?, ?, ?) "
                "ON CONFLICT DO UPDATE SET ref_day = excluded.ref_day, ref_close = excluded.ref_close, "
                "validated_on = excluded.validated_on",
                [symbol, ref_day, ref_close, validated_on],
            )

    def mark_reference_validated(self, symbol: str, validated_on: datetime.date) -> None:
        with self._lock:
            self._conn.execute("UPDATE split_reference SET validated_on = ? WHERE symbol = ?", [validated_on, symbol])

    # ---- introspection (tests / ops) -----------------------------------------

    def count_candles(self, symbol: str | None = None) -> int:
        with self._lock:
            if symbol:
                (count,) = self._conn.execute(
                    "SELECT count(*) FROM candles WHERE symbol = ?", [symbol.upper()]
                ).fetchone()
            else:
                (count,) = self._conn.execute("SELECT count(*) FROM candles").fetchone()
        return count

    def all_covered_days(self, symbol: str | None = None) -> set[datetime.date]:
        with self._lock:
            if symbol:
                rows = self._conn.execute("SELECT day FROM coverage WHERE symbol = ?", [symbol.upper()]).fetchall()
            else:
                rows = self._conn.execute("SELECT day FROM coverage").fetchall()
        return {row[0] for row in rows}


# ---- Schwab call plumbing (mirrors api._proxy error mapping exactly) ----------


def _checked(fetch: Callable[[], requests.Response]) -> requests.Response:
    """Run a schwabdev call, mapping errors exactly like ``api._proxy``."""
    try:
        return fetch()
    except (TypeError, ValueError) as e:
        raise HTTPException(status_code=422, detail=str(e)) from e
    except requests.RequestException as e:
        raise HTTPException(status_code=502, detail=f"schwab api request failed: {e}") from e


def _passthrough(response: requests.Response, cache_header: str | None = None) -> Response:
    return Response(
        content=response.content,
        status_code=response.status_code,
        media_type=response.headers.get("content-type", "application/json"),
        headers={"X-Cache": cache_header} if cache_header else None,
    )


def _parse_candles(response: requests.Response) -> list[Candle]:
    payload = response.json()
    return [
        (
            int(c["datetime"]),
            float(c["open"]),
            float(c["high"]),
            float(c["low"]),
            float(c["close"]),
            int(c.get("volume") or 0),
        )
        for c in payload.get("candles") or []
    ]


def _candle_json(candle: Candle) -> dict:
    value_ms, open_, high, low, close, volume = candle
    return {"open": open_, "high": high, "low": low, "close": close, "volume": volume, "datetime": value_ms}


def _close_matches(actual: float, reference: float) -> bool:
    tolerance = CLOSE_RELATIVE_TOLERANCE * max(abs(actual), abs(reference), 1.0)
    return abs(actual - reference) <= tolerance


# ---- request orchestration -----------------------------------------------------


def _ensure_split_reference(
    cache: CandleCache,
    fetch_daily: Callable[[datetime.datetime, datetime.datetime], requests.Response],
    symbol: str,
    today: datetime.date,
) -> bool:
    """Validate (or establish) the symbol's daily-close split reference.

    Returns True to proceed with the cached path; False when the validation
    fetch failed, in which case the caller must bypass (plain live passthrough).
    A close mismatch purges every cached row of the symbol and rebuilds the
    reference from the most recent fully closed trading day.
    """
    ref = cache.get_reference(symbol)
    if ref is not None:
        if ref.validated_on == today:
            return True
        day_start = ny_midnight(ref.ref_day)
        day_end = ny_midnight(ref.ref_day + datetime.timedelta(days=1))
        response = _checked(lambda: fetch_daily(day_start, day_end))
        if response.status_code != 200:
            return False
        candles = _parse_candles(response)
        actual = next((c for c in reversed(candles) if candle_day(c[0]) == ref.ref_day), None)
        if actual is None:
            return False
        if _close_matches(actual[4], ref.ref_close):
            cache.mark_reference_validated(symbol, today)
            return True
        logger.info(
            "split detected for %s: ref_day %s close %s != %s; purging symbol cache",
            symbol,
            ref.ref_day,
            actual[4],
            ref.ref_close,
        )
        cache.purge(symbol)
    # (Re-)establish from the most recent fully closed trading day: a 1d window
    # over ~REFERENCE_WINDOW_DAYS days ending "yesterday" (NY), take the latest.
    end = ny_midnight(cache_cutoff("1d", today))
    start = ny_midnight(end.date() - datetime.timedelta(days=REFERENCE_WINDOW_DAYS))
    response = _checked(lambda: fetch_daily(start, end))
    if response.status_code != 200:
        return False
    candles = _parse_candles(response)
    if not candles:
        return False
    latest = max(candles, key=lambda c: c[0])
    cache.set_reference(symbol, candle_day(latest[0]), latest[4], today)
    return True


def serve_historical(
    cache: CandleCache,
    fetch: Callable[[datetime.datetime, datetime.datetime], requests.Response],
    fetch_daily: Callable[[datetime.datetime, datetime.datetime], requests.Response],
    symbol: str,
    interval: str,
    extended: bool | None,
    start_dt: datetime.datetime,
    end_dt: datetime.datetime | None,
) -> Response:
    """Cache-aware handler for the historical endpoint.

    Merges cached + freshly filled + live-tail candles into Schwab's JSON shape
    and attaches ``X-Cache``: HIT (fully served from cache), PARTIAL (cached
    days + freshly fetched missing days), MISS (nothing was cached yet), or
    BYPASS (nothing cacheable / split validation failed / upstream error
    passthrough). Raises HTTPException (same mapping as ``api._proxy``) when
    Schwab fails mid-path.
    """
    now = cache.now()
    sym = symbol.upper()
    ext = extended_key(extended)
    today = ny_day(now)
    cutoff = cache_cutoff(interval, today)
    start_ms = epoch_ms(start_dt)
    end_ms = epoch_ms(end_dt) if end_dt else epoch_ms(now)

    # Cacheable window: NY days of the request that are fully closed periods.
    win_start = ny_day(start_dt)
    win_end = ny_day(cutoff) - datetime.timedelta(days=1)
    if end_dt is not None:
        win_end = min(win_end, ny_day(end_dt))
    if win_start > win_end:
        # Nothing fully closed in range (today/future only, or the open part of
        # the current week/month): live passthrough, nothing stored.
        return _passthrough(_checked(lambda: fetch(start_dt, end_dt or now)), "BYPASS")

    # Split gate first: a purge here empties this symbol's cache before serving.
    if not _ensure_split_reference(cache, fetch_daily, sym, today):
        # Validation fetch failed: plain live passthrough, store nothing.
        return _passthrough(_checked(lambda: fetch(start_dt, end_dt or now)), "BYPASS")

    # Read the DB coverage FIRST, under no assumptions about header state.
    covered = cache.covered_days(sym, interval, ext, win_start, win_end, touch=now)
    wanted = set(day_range(win_start, win_end))
    missing = sorted(wanted - covered)
    if not missing:
        header = "HIT"
    elif covered:
        header = "PARTIAL"
    else:
        header = "MISS"

    # Live tail: [max(start, cutoff), end] fetched fresh every request, never stored.
    live_candles: list[Candle] = []
    tail_from_ms = max(start_ms, epoch_ms(cutoff))
    if tail_from_ms <= end_ms:
        response = _checked(lambda: fetch(ms_to_datetime(tail_from_ms), end_dt or now))
        if response.status_code != 200:
            return _passthrough(response, "BYPASS")
        live_candles = _parse_candles(response)

    # Fill missing cacheable days; buffer across chunks and store only if every
    # chunk succeeded, so a Schwab failure never stores a partial fill.
    filled: list[Candle] = []
    fill_days: set[datetime.date] = set()
    for chunk in fill_chunks(interval, contiguous_runs(missing)):
        chunk_start = ny_midnight(chunk[0])
        chunk_end = ny_midnight(chunk[-1] + datetime.timedelta(days=1))
        response = _checked(lambda: fetch(chunk_start, chunk_end))
        if response.status_code != 200:
            return _passthrough(response, "BYPASS")
        chunk_days = set(chunk)
        filled.extend(c for c in _parse_candles(response) if candle_day(c[0]) in chunk_days)
        fill_days.update(chunk_days)
    if fill_days:
        cache.store_fill(sym, interval, ext, sorted(fill_days), filled, now)
        # keep_after=now protects the rows just written from immediate eviction
        cache.enforce_limit(keep_after=now)

    cached_rows = cache.read_candles(sym, interval, ext, start_ms, end_ms)
    merged: dict[int, Candle] = {}
    for row in [*cached_rows, *filled, *live_candles]:
        if start_ms <= row[0] <= end_ms:
            merged.setdefault(row[0], row)
    candles = [_candle_json(merged[value_ms]) for value_ms in sorted(merged)]
    payload = {"candles": candles, "symbol": sym, "empty": not candles}
    return JSONResponse(payload, headers={"X-Cache": header})
