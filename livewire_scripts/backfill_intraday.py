"""Full historical intraday backfill orchestrator (1m, 1h, and 5m).

For each ticker:
1. Compute IB request chunks via compute_intraday_chunks
2. Fetch each chunk via IBClient.get_historical_data
3. Convert IB bars → row dicts with tz-aware UTC bar_timestamp
4. Validate via validate_intraday_bar (rejection logged, not fatal)
5. Merge into IntradayBronzeClient
6. On success, mark ticker as completed in the per-timeframe cursor

Per spec § 11. The first script in this repo that actually pulls intraday
bars from IB — daily_update + intraday_update only classify, and
fetch_ib_historical.py is daily-only.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:  # pragma: no cover
    sys.path.insert(0, str(PROJECT_ROOT))

import pyarrow as pa
import pyarrow.parquet as pq
from rich.console import Console

from clients import constants
from clients.ingestion_common import load_preset
from clients.ingestion_common import make_contract as _make_contract
from clients.intraday_bronze_client import (
    INTRADAY_IB_BAR_SIZE,
    INTRADAY_TIMEFRAMES,
    IntradayBronzeClient,
)
from clients.quality_detector import run_detection
from livewire_scripts.daily_update import validate_intraday_bar
from livewire_scripts.fetch_ib_historical import INTRADAY_CHUNK_STEP, compute_intraday_chunks
from livewire_scripts.paths import cursor_dir, data_lake_dir, log_dir

log = logging.getLogger("backfill_intraday")
console = Console()

_CURSOR_DIR: Path | None = None

# IB error codes that mean "skip ticker, do not retry"
_NO_DATA_ERRORS = {162, 200}

_DEFAULT_YEARS = {"1m": 5, "1h": 5, "5m": 5, "30m": 5}
_ET = ZoneInfo("America/New_York")
_UTC = UTC


@dataclass
class TickerOutcome:
    ticker: str
    chunks_fetched: int = 0
    bars_inserted: int = 0
    rejected: int = 0
    skipped_reason: str | None = None
    errors: list[str] = field(default_factory=list)


def _cursor_path(timeframe: str, name: str) -> Path:
    return (_CURSOR_DIR or cursor_dir()) / f"cursor_intraday_{timeframe}_{name}.json"


def load_cursor(timeframe: str, name: str) -> set[str]:
    """Return the set of completed tickers for this (timeframe, name) cursor."""
    path = _cursor_path(timeframe, name)
    if not path.exists():
        return set()
    try:
        data = json.loads(path.read_text())
    except (json.JSONDecodeError, OSError):
        return set()
    return set(data.get("completed", []))


def save_cursor(timeframe: str, name: str, completed: set[str]) -> None:
    path = _cursor_path(timeframe, name)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "timeframe": timeframe,
        "completed": sorted(completed),
        "updated_at": datetime.now(_UTC).isoformat(),
    }
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, indent=2))
    tmp.replace(path)


class _BarRow:
    """Adapter that exposes a row dict as an object with `bar_timestamp`.

    `validate_intraday_bar` uses ``getattr(bar, 'bar_timestamp')``, so we
    wrap each row dict in a thin proxy before validation.
    """

    __slots__ = ("bar_timestamp",)

    def __init__(self, ts: datetime) -> None:
        self.bar_timestamp = ts


def ib_bar_to_row(bar: Any, symbol_id: int) -> dict[str, Any]:
    """Convert one IB BarData (intraday, formatDate=1) to a bronze row dict.

    IB returns naive datetime in Gateway local time with formatDate=1; we
    attach America/New_York and convert to UTC. Caller validates afterwards.
    """
    raw = bar.date
    if isinstance(raw, datetime):
        if raw.tzinfo is None:
            ts_utc = raw.replace(tzinfo=_ET).astimezone(_UTC)
        else:
            ts_utc = raw.astimezone(_UTC)
    else:
        # Date-only — promote to midnight ET (intraday bars should never hit
        # this path in practice; defensive)
        ts_utc = datetime(raw.year, raw.month, raw.day, tzinfo=_ET).astimezone(_UTC)
    return {
        "bar_timestamp": ts_utc,
        "symbol_id": symbol_id,
        "open": float(bar.open),
        "high": float(bar.high),
        "low": float(bar.low),
        "close": float(bar.close),
        "volume": int(bar.volume),
    }


def should_skip_existing(bronze: IntradayBronzeClient, ticker: str, years: int) -> bool:
    """Return True if the bronze parquet already covers ``today - years``."""
    rows = bronze.read_symbol_rows(ticker)
    if not rows:
        return False
    earliest = min(row["bar_timestamp"] for row in rows)
    threshold = datetime.now(_UTC) - timedelta(days=365 * years)
    return earliest <= threshold


def backfill_ticker(
    ticker: str,
    timeframe: str,
    years: int,
    ib: Any,
    bronze: IntradayBronzeClient,
    asset_class: str = "equity",
    lookback_days: int | None = None,
) -> TickerOutcome:
    """Fetch and merge all chunks for one ticker. Returns the outcome."""
    outcome = TickerOutcome(ticker=ticker)
    # Catch-up is append-only: it cannot correct an in-progress bar tomorrow.
    run_day = datetime.now(_UTC).date()
    contract = _make_contract(ticker, asset_class)
    bar_size = INTRADAY_IB_BAR_SIZE[timeframe]
    chunks = (
        compute_intraday_chunks_for_days(timeframe, lookback_days)
        if lookback_days is not None
        else compute_intraday_chunks(timeframe, years)
    )
    symbol_id = bronze.get_symbol_id(ticker)

    all_rows: list[dict[str, Any]] = []
    for duration, end_dt in chunks:
        try:
            bars = ib.get_historical_data(
                contract,
                duration=duration,
                bar_size=bar_size,
                what_to_show="TRADES",
                end_date=end_dt,
            )
        except Exception as exc:
            code = getattr(exc, "code", None) or getattr(exc, "errorCode", None)
            if code in _NO_DATA_ERRORS:
                outcome.skipped_reason = f"IB error {code}"
                return outcome
            outcome.errors.append(f"{end_dt}: {exc}")
            continue

        outcome.chunks_fetched += 1
        if not bars:
            continue

        for bar in bars:
            row = ib_bar_to_row(bar, symbol_id)
            if row["bar_timestamp"].date() >= run_day:
                outcome.rejected += 1
                continue
            issues = validate_intraday_bar(
                _BarRow(row["bar_timestamp"]),
                ticker,
                timeframe,
                require_rth=asset_class != "volatility",
            )
            if issues:
                outcome.rejected += 1
                for issue in issues:
                    log.debug("rejected %s", issue)
                continue
            all_rows.append(row)

    if all_rows:
        parquet_path = bronze.bronze_dir / f"symbol={ticker}" / f"{timeframe}.parquet"
        run_detection(
            ticker=ticker,
            asset_class=asset_class,
            timeframe=timeframe,
            bars=all_rows,
            parquet_path=parquet_path,
            errors_during_fetch=[{"code": 0, "count": 1, "message": e} for e in (outcome.errors or [])],
        )
        outcome.bars_inserted = bronze.merge_ticker_rows(
            ticker,
            all_rows,
            overwrite_existing=lookback_days is None,
        )
    return outcome


def catchup_lookback_days(path: Path, floor_days: int, now: datetime) -> int:
    """Days back to the newest stored bar, never fewer than *floor_days*.

    A fixed 7-day window healed only outages shorter than itself: the Gateway was
    down 2026-08-24..09-01, the first run back reached 08-27, and 08-21..26 stayed
    missing in all 13 volatility 5m series. Capped by `intraday_catchup_max_days`
    so a retired index does not walk its whole history every night.
    """
    try:
        stamps = pq.read_table(path, columns=["bar_timestamp"]).column("bar_timestamp").to_pylist()
    except (OSError, pa.ArrowInvalid):
        # Absent or unreadable: the floor window, exactly as before.
        return floor_days
    newest = max(stamps, default=None)
    if newest is None:
        return floor_days
    cap = int(constants.declared("intraday_catchup_max_days"))
    return max(floor_days, min((now - newest).days + 1, cap))


def compute_intraday_chunks_for_days(timeframe: str, days_back: int) -> list[tuple[str, str]]:
    """Generate IB chunks for a recent-day intraday catch-up."""
    if days_back < 1:
        raise ValueError("days_back must be >= 1")
    if timeframe not in INTRADAY_CHUNK_STEP:
        raise ValueError(f"unsupported intraday timeframe: {timeframe!r}")
    chunks = compute_intraday_chunks(timeframe, 1)
    # The newest chunk spans one request; each older one reaches one step further back.
    span = timedelta(days={"1m": 1, "5m": 7, "30m": 30, "1h": 30}[timeframe])
    beyond = max(timedelta(0), timedelta(days=days_back) - span)
    return chunks[: 1 - (-beyond // INTRADAY_CHUNK_STEP[timeframe])]


def plan_chunks(
    timeframe: str,
    years: int,
    tickers: Sequence[str],
    *,
    lookback_days: int | None = None,
) -> list[str]:
    """Return human-readable lines describing the planned IB requests."""
    chunks = (
        compute_intraday_chunks_for_days(timeframe, lookback_days)
        if lookback_days is not None
        else compute_intraday_chunks(timeframe, years)
    )
    return [f"{ticker}: {len(chunks)} chunks of {INTRADAY_IB_BAR_SIZE[timeframe]}" for ticker in tickers]


def _resolve_tickers(args: argparse.Namespace) -> tuple[str, list[str]]:
    if args.preset:
        cursor_name, tickers, _ = load_preset(args.preset)
        return cursor_name, tickers
    if args.tickers:
        return "custom", list(args.tickers)
    raise SystemExit("Must specify --tickers or --preset")


def main() -> None:
    parser = argparse.ArgumentParser(description="Full historical intraday backfill")
    parser.add_argument(
        "--timeframe",
        choices=list(INTRADAY_TIMEFRAMES),
        required=True,
        help="Intraday timeframe (1m, 1h, or 5m)",
    )
    parser.add_argument(
        "--source",
        choices=["ib"],
        default="ib",
        help="Intraday source (IB only; equity Massive ingestion uses flatfile-ingest)",
    )
    parser.add_argument(
        "--asset-class",
        choices=["equity", "volatility", "futures", "cmdty", "fx"],
        default="equity",
        help="Asset class to fetch (default: equity). Non-equity intraday uses IB.",
    )
    grp = parser.add_mutually_exclusive_group()
    grp.add_argument("--tickers", nargs="+", help="Explicit ticker list")
    grp.add_argument("--preset", type=str, help="Preset JSON path")
    parser.add_argument(
        "--years",
        type=int,
        default=None,
        help="Years of history (default: 2 for 1h, 1 for 5m)",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=None,
        help="Recent calendar days to fetch instead of a full-year backfill",
    )
    parser.add_argument(
        "--from-latest",
        action="store_true",
        help="With --days: reach back to each ticker's newest stored bar when that is older",
    )
    parser.add_argument("--dry-run", action="store_true", help="Print plan only")
    parser.add_argument(
        "--skip-existing",
        action="store_true",
        help="Skip tickers whose bronze covers the requested depth",
    )
    parser.add_argument(
        "--existing-only",
        action="store_true",
        help="Only process tickers that already have parquet for this timeframe",
    )
    parser.add_argument(
        "--max-tickers",
        type=int,
        default=None,
        help="Cap the number of tickers processed this run",
    )
    parser.add_argument("--host", default=os.getenv("MDW_IB_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.getenv("MDW_IB_PORT", "4001")))
    args = parser.parse_args()

    years = args.years if args.years is not None else _DEFAULT_YEARS[args.timeframe]
    if args.days is not None and args.days < 1:
        raise SystemExit("--days must be >= 1")
    if args.from_latest and args.days is None:
        raise SystemExit("--from-latest needs --days")
    cursor_name, tickers = _resolve_tickers(args)

    # Cursor is only meaningful for preset runs (resumable bulk backfills).
    # When --tickers is passed explicitly, the operator knows what they want;
    # always refetch and skip cursor bookkeeping.
    use_cursor = bool(args.preset)
    completed: set[str] = load_cursor(args.timeframe, cursor_name) if use_cursor else set()

    pending = [t for t in tickers if t not in completed]
    if args.max_tickers is not None:
        pending = pending[: args.max_tickers]

    bronze_dir = data_lake_dir() / "bronze" / f"asset_class={args.asset_class}"
    bronze = IntradayBronzeClient(bronze_dir=bronze_dir, timeframe=args.timeframe)
    if args.existing_only:
        existing_symbols = bronze.get_existing_symbols()
        pending = [ticker for ticker in pending if ticker in existing_symbols]

    console.print(
        f"\n[bold]Backfill intraday[/bold]  tf={args.timeframe}  years={years}  "
        f"days={args.days if args.days is not None else 'full'}  "
        f"source={args.source}  asset_class={args.asset_class}  "
        f"tickers={len(tickers)}  pending={len(pending)}  "
        "max_concurrent=1  "
        f"cursor={cursor_name if use_cursor else 'disabled'}"
    )

    if args.dry_run:
        for line in plan_chunks(
            args.timeframe,
            years,
            pending,
            lookback_days=args.days,
        ):
            console.print(f"  {line}")
        return

    if not pending:
        console.print("[green]All tickers already completed for this cursor.[/green]")
        return

    resolved_log_dir = log_dir()
    resolved_log_dir.mkdir(parents=True, exist_ok=True)
    log_path = resolved_log_dir / f"backfill_intraday_{args.timeframe}_{date.today():%Y-%m-%d}.log"
    log_handler = logging.FileHandler(log_path)
    log_handler.setLevel(logging.INFO)
    log.addHandler(log_handler)
    log.setLevel(logging.INFO)

    t0 = time.monotonic()
    total_inserted = 0
    total_rejected = 0
    skipped: list[str] = []
    failed: list[str] = []

    def record_outcome(ticker: str, outcome: TickerOutcome) -> None:
        nonlocal total_inserted, total_rejected
        if outcome.skipped_reason:
            console.print(f"  [yellow]{ticker}: {outcome.skipped_reason}[/yellow]")
            skipped.append(ticker)
            if use_cursor:
                completed.add(ticker)  # don't retry "no data" tickers
                save_cursor(args.timeframe, cursor_name, completed)
            return

        total_inserted += outcome.bars_inserted
        total_rejected += outcome.rejected
        log.info(
            "%s: chunks=%d inserted=%d rejected=%d errors=%d",
            ticker,
            outcome.chunks_fetched,
            outcome.bars_inserted,
            outcome.rejected,
            len(outcome.errors),
        )
        if outcome.errors:
            failed.append(ticker)
            console.print(f"  [red]{ticker}[/red]: provider errors={len(outcome.errors)}; not marking cursor complete")
            return
        console.print(f"  [green]{ticker}[/green]: +{outcome.bars_inserted} bars ({outcome.rejected} rejected)")
        if use_cursor:
            completed.add(ticker)
            save_cursor(args.timeframe, cursor_name, completed)

    from clients.ib_client import IBClient  # noqa: PLC0415

    provider_context = IBClient()
    with provider_context as provider:
        provider.connect(host=args.host, port=args.port)
        for ticker in pending:
            if args.skip_existing and should_skip_existing(bronze, ticker, years):
                console.print(f"  [dim]{ticker}: bronze already covers {years}y — skip[/dim]")
                if use_cursor:
                    completed.add(ticker)
                    save_cursor(args.timeframe, cursor_name, completed)
                continue

            lookback_days = args.days
            if args.from_latest:
                floor_days = int(args.days)
                path = bronze.bronze_dir / f"symbol={ticker}" / f"{args.timeframe}.parquet"
                lookback_days = catchup_lookback_days(path, floor_days, datetime.now(_UTC))
                if lookback_days > floor_days:
                    console.print(f"  {ticker}: newest bar is older than --days; reaching back {lookback_days} days")
            outcome = backfill_ticker(
                ticker,
                args.timeframe,
                years,
                provider,
                bronze,
                asset_class=args.asset_class,
                lookback_days=lookback_days,
            )
            record_outcome(ticker, outcome)

    elapsed = time.monotonic() - t0
    console.print(
        f"\n[bold]Done.[/bold] inserted={total_inserted} rejected={total_rejected} "
        f"skipped={len(skipped)} failed={len(failed)} elapsed={elapsed:.1f}s"
    )
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
