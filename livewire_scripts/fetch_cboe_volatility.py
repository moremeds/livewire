#!/usr/bin/env python3
"""Fetch CBOE volatility index historical data directly from CBOE's API.

Primary daily sync source for all CBOE volatility indices. Also used for
historical backfill of indices not available via IB (e.g., VXHYG, VXSMH).
Writes to bronze parquet in the standard warehouse format.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
from datetime import date, datetime
from io import StringIO
from pathlib import Path
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
from rich.console import Console

from clients.constants import declared
from clients.http_retry import get_with_retry
from clients.trading_calendar import is_trading_day

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:  # pragma: no cover
    sys.path.insert(0, str(_PROJECT_ROOT))

from clients.bronze_client import PARQUET_FILENAME
from clients.parquet_io import publish_parquet, symbol_lock
from livewire_scripts.paths import warehouse_dir

console = Console()

CBOE_HISTORICAL_URL = "https://cdn.cboe.com/api/global/delayed_quotes/charts/historical/_{symbol}.json"
CBOE_DAILY_PRICE_CSV_URL = "https://cdn.cboe.com/api/global/us_indices/daily_prices/{symbol}_History.csv"

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_PRESET = SCRIPT_DIR.parent / "presets" / "volatility.json"
ASSET_CLASS = "volatility"


def _symbol_id(symbol: str) -> int:
    """Generate a stable numeric ID from symbol string."""
    h = hashlib.sha256(symbol.encode()).hexdigest()
    return int(h[:14], 16)


def _get_cboe(url: str) -> httpx.Response:
    return get_with_retry(
        lambda: httpx.get(url, timeout=30, follow_redirects=True),
        attempts=declared("cboe_retry_attempts"),
        backoff_s=declared("cboe_retry_backoff_s"),
    )


def fetch_cboe_historical(symbol: str) -> list[dict[str, Any]]:
    """Fetch historical OHLCV data from CBOE's public API.

    A 5xx or a timeout is retried by `clients.http_retry`; other HTTP errors
    are raised immediately. An HTTP status alone does not establish retirement.
    """
    url = CBOE_HISTORICAL_URL.format(symbol=symbol)
    console.print(f"  Fetching {symbol} from {url}")

    data = _get_cboe(url).json()
    if not isinstance(data, dict) or not isinstance(data.get("data"), list):
        raise ValueError(f"{symbol}: chart response has no bar list")
    bars = data["data"]
    console.print(f"  {symbol}: received {len(bars)} bars")
    return bars


def fetch_cboe_official_csv_backup(symbol: str) -> list[dict[str, Any]]:
    """Fetch official OHLC, or the legacy SPX/RUT close-only representation."""
    symbol = symbol.upper()
    url = CBOE_DAILY_PRICE_CSV_URL.format(symbol=symbol)
    console.print(f"  Fetching {symbol} official CSV backup from {url}")
    reader = csv.DictReader(StringIO(_get_cboe(url).text.removeprefix(chr(0xFEFF))), strict=True)
    ohlc = reader.fieldnames == ["DATE", "OPEN", "HIGH", "LOW", "CLOSE"]
    if not ohlc and not (symbol in {"SPX", "RUT"} and reader.fieldnames == ["DATE", symbol]):
        raise ValueError(f"{symbol}: no supported OHLC in official CSV: {reader.fieldnames}")

    rows = []
    for raw in reader:
        if None in raw:
            raise ValueError(f"{symbol}: extra CSV fields at line {reader.line_num}")
        trade_date = datetime.strptime(raw["DATE"], "%m/%d/%Y").date()
        if ohlc:
            # A historical field may be blank (LTV, 2025-04-09). Keep it
            # invalid until the locked merge determines whether we need it.
            open_value, high_value, low_value, close_value = (raw[k] or "nan" for k in ("OPEN", "HIGH", "LOW", "CLOSE"))
        else:
            # An SPX/RUT cash close belongs to an equity session. The SPX
            # file can repeat Friday's close with a Sunday date.
            if not is_trading_day(trade_date):
                continue
            close_value = raw[symbol]
            open_value = high_value = low_value = close_value

        rows.append(
            {
                "date": trade_date.isoformat(),
                "open": open_value,
                "high": high_value,
                "low": low_value,
                "close": close_value,
                "volume": "0.0",
            }
        )

    console.print(f"  {symbol}: received {len(rows)} official CSV backup rows")
    return rows


def append_official_backup_bars(
    symbol: str,
    bars: list[dict[str, Any]],
    backup_bars: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Append official CSV backup rows that are newer than the primary JSON feed."""
    if not backup_bars:
        return bars

    latest_primary = max((bar["date"] for bar in bars), default="")
    additions = [bar for bar in backup_bars if bar["date"] > latest_primary]
    if not additions:
        console.print(f"  {symbol}: official CSV backup has no newer rows")
        return bars

    console.print(
        f"  {symbol}: appending {len(additions)} official CSV backup rows "
        f"({additions[0]['date']} -> {additions[-1]['date']})"
    )
    return [*bars, *additions]


def bars_to_table(symbol: str, bars: list[dict[str, Any]]) -> pa.Table:
    """Convert CBOE JSON bars to PyArrow table matching bronze schema.

    Note: asset_class and symbol are NOT included in the parquet file;
    they're encoded in the hive partition path (asset_class=X/symbol=Y/).
    """
    if not bars:
        return None

    symbol_id = _symbol_id(symbol)

    records = []
    for bar in bars:
        records.append(
            {
                "trade_date": date.fromisoformat(bar["date"]),
                "symbol_id": symbol_id,
                "open": float(bar["open"]),
                "high": float(bar["high"]),
                "low": float(bar["low"]),
                "close": float(bar["close"]),
                "adj_close": float(bar["close"]),  # No adjustment for indices
                "volume": int(float(bar["volume"])),
            }
        )

    schema = pa.schema(
        [
            ("trade_date", pa.date32()),
            ("symbol_id", pa.int64()),
            ("open", pa.float64()),
            ("high", pa.float64()),
            ("low", pa.float64()),
            ("close", pa.float64()),
            ("adj_close", pa.float64()),
            ("volume", pa.int64()),
        ]
    )

    return pa.Table.from_pylist(records, schema=schema)


def write_bronze_parquet(
    table: pa.Table,
    symbol: str,
    warehouse_dir: Path,
    *,
    append_only: bool = False,
) -> Path:
    """Write table to bronze parquet, merging with existing data."""
    bronze_dir = warehouse_dir / "data-lake" / "bronze" / f"asset_class={ASSET_CLASS}" / f"symbol={symbol}"
    bronze_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = bronze_dir / PARQUET_FILENAME

    with symbol_lock(parquet_path):
        # Merge with existing data if present
        new_rows = table
        if parquet_path.exists():
            existing = pq.ParquetFile(parquet_path).read()

            # Normalize existing schema to match expected columns (handles schema drift)
            expected_columns = table.column_names
            extra_cols = set(existing.column_names) - set(expected_columns)
            if extra_cols:
                existing = existing.select(expected_columns)

            dates = existing["trade_date"]
            if append_only and existing.num_rows:
                new_dates_mask = pa.compute.greater(table["trade_date"], pa.compute.max(dates))
            else:
                new_dates_mask = pa.compute.invert(pa.compute.is_in(table["trade_date"], value_set=dates))
            new_rows = table.filter(new_dates_mask)

            if new_rows.num_rows > 0:
                table = pa.concat_tables([existing, new_rows])
                console.print(f"  {symbol}: merged {new_rows.num_rows} new rows with {existing.num_rows} existing")
            elif extra_cols:
                # Rewrite to fix stale schema even without new data
                table = existing
                console.print(f"  {symbol}: rewriting to fix schema ({', '.join(sorted(extra_cols))} dropped)")
            else:
                console.print(f"  {symbol}: no new rows to add")
                return parquet_path

        for column in ("open", "high", "low", "close"):
            invalid = pa.compute.invert(pa.compute.fill_null(pa.compute.is_finite(new_rows[column]), False))
            if pa.compute.any(invalid).as_py():
                bad_date = new_rows["trade_date"].filter(invalid)[0].as_py()
                raise ValueError(f"{symbol} {bad_date}: no finite {column}; not publishing")

        # Sort by date
        indices = pa.compute.sort_indices(table, sort_keys=[("trade_date", "ascending")])
        table = table.take(indices)
        publish_parquet(parquet_path, table, sort_column="trade_date")

    console.print(f"  {symbol}: wrote {table.num_rows} rows to {parquet_path}")
    return parquet_path


def load_preset(preset_path: Path) -> list[str]:
    """Load ticker symbols from a preset JSON file."""
    with preset_path.open() as f:
        data = json.load(f)
    return data.get("tickers", [])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--symbols",
        nargs="+",
        help="CBOE volatility index symbols to fetch",
    )
    group.add_argument(
        "--preset",
        type=Path,
        help=f"Path to preset JSON file (default: {DEFAULT_PRESET})",
    )
    parser.add_argument(
        "--warehouse",
        type=Path,
        default=warehouse_dir(),
        help=f"Warehouse directory (default: {warehouse_dir()})",
    )
    args = parser.parse_args()

    # Determine symbols to fetch
    if args.symbols:
        symbols = args.symbols
    elif args.preset:
        symbols = load_preset(args.preset)
    elif DEFAULT_PRESET.exists():
        symbols = load_preset(DEFAULT_PRESET)
    else:
        symbols = ["VIX", "VVIX"]  # Minimal fallback

    console.print(f"\n[bold]Fetching CBOE volatility indices: {symbols}[/bold]\n")

    unfetched: list[str] = []
    for symbol in symbols:
        try:
            try:
                bars = fetch_cboe_historical(symbol)
            except httpx.HTTPStatusError as exc:
                console.print(f"  [yellow]{symbol}: CBOE HTTP {exc.response.status_code} - {exc}[/yellow]")
                bars = []
            except (httpx.HTTPError, ValueError) as exc:
                console.print(f"  [yellow]{symbol}: chart unavailable - {exc}[/yellow]")
                bars = []
            try:
                backup_bars = fetch_cboe_official_csv_backup(symbol)
            except Exception as backup_exc:
                console.print(f"  [yellow]{symbol}: official CSV backup skipped - {backup_exc}[/yellow]")
                backup_bars = []
            csv_only = not bars
            bars = append_official_backup_bars(symbol, bars, backup_bars)
            if not bars:
                unfetched.append(symbol)
                console.print(f"  [red]{symbol}: no data returned from CBOE JSON or official CSV[/red]")
                continue

            table = bars_to_table(symbol, bars)
            write_bronze_parquet(table, symbol, args.warehouse, append_only=csv_only)

            # Show date range
            dates = [date.fromisoformat(b["date"]) for b in bars]
            console.print(f"  {symbol}: {min(dates)} → {max(dates)}\n")

        except Exception as e:
            unfetched.append(symbol)
            console.print(f"  [red]{symbol}: error - {e}[/red]")

    if unfetched:
        # Without this the phase exited 0 however much was missing, so a total
        # CBOE outage was indistinguishable from a clean night
        # (pm:2026-09-16-cboe-could-not-fail).
        console.print(f"[bold red]Unfetched after retries: {', '.join(unfetched)}[/bold red]")
        return 1

    console.print("[bold green]Done.[/bold green]")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
