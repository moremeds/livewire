# Livewire runbook

Operator commands moved out of CLAUDE.md on 2026-09-02. Rules live in CLAUDE.md; incident history in docs/postmortems/.

---

## 1. Environment

Two Python environments, and they are not interchangeable:

- **dev / test** goes through `uv` — `uv sync --dev`, `uv run pytest`. This matches CI.
- **launchd runtime** is the venv at `~/market-warehouse/.venv/`. Every
  `source …/bin/activate` + `python …` example in this runbook runs against it.

```bash
source ~/market-warehouse/.venv/bin/activate
```

Python version: 3.13. Test deps installed in `~/market-warehouse/.venv/`:
`pytest`, `pytest-cov`, `responses`.

### Credential / `.env` locations

`scripts/livewire_ops.py run-daily-job` loads, in order: `~/.secrets`, the repo
`.env`, and `~/market-warehouse/.env`.

A release artifact carries **no `.env`** (gitignored, so `git archive` omits it),
so credentials must live in `~/market-warehouse/.env`, which
`livewire_scripts/scheduled_env.py` loads. `release promote` warns when that file
is absent.

`livewire_quality.py` loads the scheduled env for `health`, `watchdog` and
`coverage`; `livewire_ops.py` loads it for `run-daily-job`,
`run-intraday-catchup-job` and `digest`, so a manual run from a bare shell
still resolves the right warehouse paths and SMTP credentials.

### Path resolution (`livewire_scripts/paths.py`)

| Variable            | Default                 | Meaning                   |
| ------------------- | ----------------------- | ------------------------- |
| `MDW_WAREHOUSE_DIR` | `~/market-warehouse`    | Warehouse root            |
| `MDW_DATA_LAKE`     | `<warehouse>/data-lake` | Canonical data-lake root  |
| `MDW_SILVER_DIR`    | `<data-lake>/silver`    | Silver publish root       |
| `MDW_LOG_DIR`       | `<warehouse>/logs`      | Operational log directory |

### IB connection

| Variable      | Default     | Meaning                         |
| ------------- | ----------- | ------------------------------- |
| `MDW_IB_HOST` | `127.0.0.1` | IB Gateway host (also `--host`) |
| `MDW_IB_PORT` | `4001`      | IB Gateway port (also `--port`) |

### Reliability foundation

| Variable                            | Default                                       | Meaning                                                                                            |
| ----------------------------------- | --------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| `MDW_TELEMETRY_PATH`                | `~/market-warehouse/logs/telemetry.jsonl`     | Telemetry JSONL append path; set to `none` to disable telemetry                                    |
| `MDW_QUALITY_AUDIT_PATH`            | `~/market-warehouse/logs/quality_audit.jsonl` | Central quality-flag audit JSONL append path                                                       |
| `MDW_ORCHESTRATOR_TIMEOUT_SECONDS`  | `300`                                         | Per-ticker hard timeout for `livewire_ingest.py robust`                                            |
| `MDW_ORCHESTRATOR_MAX_ATTEMPTS`     | `3`                                           | Per-ticker retry budget for `livewire_ingest.py robust`                                            |
| `MDW_ORCHESTRATOR_COOLDOWN_SECONDS` | `60`                                          | Sleep between orchestrator retry attempts                                                          |
| `MDW_LOG_LEVEL`                     | `INFO`                                        | Logger root level for reliability tooling                                                          |
| `MDW_LOG_DIR`                       | `~/market-warehouse/logs/`                    | Runtime log directory                                                                              |
| `MDW_SOURCE_EVIDENCE`               | `on`                                          | Set to `off`/`0`/`false`/`no` to stop `corporate-actions` collecting exact provider response bytes |

#### Lake I/O lock

One `fcntl.flock` at `<warehouse>/locks/lake-io.lock`. Held for the length of any
lane that touches the lake, in `run_daily_update_job.run_with_retries`,
`._run_scheduled_lane` and `sync_runner.run_phase`. Released between lanes. Not
taken by `status`, the digest, the watchdog, or any ledger read — those are
internal-disk only.

```bash
# who is holding it right now (mini)
lsof ~/market-warehouse/locks/lake-io.lock

# what each lane waited for it, this run (only lanes that acquired it)
python scripts/livewire_ops.py ledger query "select scope as lane, round(value) as waited_s \
  from measurements where name = 'lake_lock_wait_s' and measured_at >= current_date order by value desc"

# any lane that never got it
python scripts/livewire_ops.py ledger query "select lane, outcome, blocker from lane_results \
  where blocker = 'lake_lock' and date(started) = current_date"
```

Deleting the lock file while a lane holds it does **not** release the lock (flock
is on the open file description) and the next lane will create a new one, giving
you two lock domains and no serialization. There is no operator action that
"clears" it: flock is released with the fd, SIGKILL included.

### Massive S3 flat files

| Variable                          | Default      | Meaning                                                                            |
| --------------------------------- | ------------ | ---------------------------------------------------------------------------------- |
| `MASSIVE_S3_ACCESS_KEY`           | — (required) | Massive S3 access key for equity intraday                                          |
| `MASSIVE_S3_SECRET_KEY`           | — (required) | Massive S3 secret key for equity intraday                                          |
| `MDW_FLATFILE_LOOKBACK_DAYS`      | `7`          | Direct `flatfile-ingest catch-up` lookback                                         |
| `MDW_FLATFILE_BUCKETS`            | `256`        | Raw ticker buckets per trading day                                                 |
| `MDW_FLATFILE_STORAGE_MULTIPLIER` | `8`          | Capacity-planning multiplier for a full build                                      |
| `MDW_FLATFILE_DAILY_WORKERS`      | `4`          | Process-pool size for the `flatfile-ingest-daily` publish phase (also `--workers`) |
| `MDW_FLATFILE_DAILY_BUCKETS`      | `32`         | Ticker buckets per day for `flatfile-ingest-daily` (also `--buckets`)              |

### Orchestrator budgets

| Variable                           | Default      | Meaning                                                     |
| ---------------------------------- | ------------ | ----------------------------------------------------------- |
| `MDW_SYNC_PHASE_TIMEOUT_SECONDS`   | `21600` (6h) | Hard per-phase budget in `daily-backfill`                   |
| `MDW_DAILY_BACKFILL_INTRADAY_DAYS` | `7`          | Whole-market flat-file catch-up window in `daily-backfill`  |
| `MDW_DAILY_BACKFILL_DAY_AGGS_DAYS` | `7`          | `flatfile-ingest-daily catch-up` window in `daily-backfill` |

### Declared constants (`clients/constants.py`)

| Variable            | Default                    | Meaning                                                                                                                                                                                                             |
| ------------------- | -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `LW_DECLARED_<KEY>` | see `clients/constants.py` | Overrides any declared constant for one run. `<KEY>` is the `DECLARED` key upper-cased with `/` and `-` as `_` — e.g. `LW_DECLARED_FAILURE_RATE_TOLERANCE=0.10`, `LW_DECLARED_LANE_BUDGET_S_CORPORATE_ACTIONS=7200` |

Every key is emitted to the ledger as `measurements(source='declared')` at run
start; `status` WARNs when a lane's 14-day p95 `source='measured'` elapsed time
drifts more than 2× from its declared budget.

`lake_lock_wait_s` (global, 2340s) is the expected wait for the lake-io lock;
`lake_lock_poll_s/daily` (1s) and `lake_lock_poll_s/intraday` (60s) are how often
each job looks for it. `status` grades the declared wait against the 14-day p95
of `measurements(name='lake_lock_wait_s')`, one row per lane that acquired the
lock, and reads UNKNOWN until those rows exist. A lane that gave up at its
budget emits no measurement — its `lane_results` row (`outcome='blocked'`,
`blocker='lake_lock'`) is the record, and `status`'s `Lanes blocked` grades it.

### DuckDB catalog

| Variable          | Default                               | Meaning                                                                    |
| ----------------- | ------------------------------------- | -------------------------------------------------------------------------- |
| `MDW_DUCKDB_PATH` | `~/market-warehouse/analytics.duckdb` | Catalog database holding the coverage table. Views need no database at all |

### Provider API keys

| Variable          | Used by                                                             |
| ----------------- | ------------------------------------------------------------------- |
| `MASSIVE_API_KEY` | `MassiveClient` (daily REST equity, splits/dividends, break triage) |
| `FRED_API_KEY`    | `livewire_ingest.py fred-rates`                                     |
| `EIA_API_KEY`     | `livewire_ingest.py eia`                                            |

---

## 2. IB Gateway — facts needed before running anything

IB Gateway + IBC run on the Mac mini, which is the host these sessions run on.
This repo does not install, configure, or restart the Gateway.

- **Connect to `127.0.0.1:4001`, never the LAN IP.** The LAN address is TCP-open
  so `nc -z` succeeds against it, but `TrustedTwsApiClientIPs` is empty and the
  API connection silently times out after ~4 minutes. The code default is already
  correct — do not override it.
- **Gateway version**: pinned to **10.50**, installed at
  `~/Applications/IB Gateway 10.50` on macmini. 10.46 was incompatible and its
  bundle is kept alongside as `IB Gateway 10.46.disabled`; 10.45 is no longer on
  the machine. Observed on macmini 2026-09-07: pid 36703 is the 10.50 bundle's
  JRE, sitting at the login screen with no listener on 4001 — a running Gateway
  process is not a logged-in one.
- **Trading mode**: live. **2FA** is approved manually in IBKR Mobile on every
  fresh login; livewire cannot bypass this.
- **Do NOT** write order-management workflows, restart/manage the Gateway from
  this repo, or auto-retry on connection failure.

Check availability before assuming IB is up:

```bash
nc -z 127.0.0.1 "${MDW_IB_PORT:-4001}"
```

### Preflight and exit 86

IB-backed ingest commands run a preflight before connecting. If the Gateway is
unreachable they report status and exit cleanly rather than burning a 4-min IB
timeout, with `GATEWAY_DOWN_EXIT_CODE` = **86** (distinct from `1` and from
argparse's `2`). The lane is **skipped, not retried**; it logs
`=== Skipped <scope> ===` and the run is DEGRADED, not failed.

`daily --source massive` and `historical --backfill --source massive` are
explicit non-IB equity paths and bypass IB preflight.

Other IB gotchas:

- Empty IB head timestamps fall back to `IB_EARLIEST_DATE` — intentional, not an error.
- IB error `326` (client ID in use) is handled by auto-retry in `IBClient.connect()`.
  Don't manually reassign client IDs.
- IB returns no data on weekends/holidays — harmless no-ops.
- CBOE volatility uses CBOE's public API, not IB. Stale VIX/SPX is a `cboe-vol`
  question, not an IB-connectivity one.

---

## 3. Daily ingestion

### `daily` — lightweight scheduled daily run (~2,500 tickers)

```bash
source ~/market-warehouse/.venv/bin/activate
python scripts/livewire_ingest.py daily                                  # Normal daily run
python scripts/livewire_ingest.py daily --dry-run                        # Report gaps without fetching
python scripts/livewire_ingest.py daily --force                          # Run on non-trading day
python scripts/livewire_ingest.py daily --target-date 2026-03-11        # Recover through a fixed trading date
python scripts/livewire_ingest.py daily --preset presets/sp500.json      # Limit to preset tickers
python scripts/livewire_ingest.py daily --asset-class equity --source massive  # Explicit Massive equity daily path
python scripts/livewire_ingest.py daily --host 127.0.0.1 --port 7497 --max-concurrent 4   # Custom IB config
python scripts/livewire_ingest.py daily --batch-size 25                  # Custom batch size
python scripts/livewire_ingest.py daily --asset-class volatility          # Daily update for volatility indices
python scripts/livewire_ingest.py daily --asset-class futures             # Daily update for futures contracts
```

Logs to `~/market-warehouse/logs/daily_update_YYYY-MM-DD.log`.

### `historical` — seed / backfill

```bash
source ~/market-warehouse/.venv/bin/activate
python scripts/livewire_ingest.py historical                                  # Mag 7 default
python scripts/livewire_ingest.py historical --tickers AAPL NVDA              # Custom tickers
python scripts/livewire_ingest.py historical --preset presets/sp500.json      # From preset with cursor resume
python scripts/livewire_ingest.py historical --years 0 --skip-existing        # Inception, skip existing
python scripts/livewire_ingest.py historical --preset presets/sp500.json --backfill --source auto  # Backfill older equity data; auto keeps deep history on IB
python scripts/livewire_ingest.py historical --preset presets/volatility.json --asset-class volatility  # CBOE vol indices (IB backfill)
python scripts/livewire_ingest.py historical --preset presets/futures-index.json --asset-class futures  # CME/CBOT index futures
python scripts/livewire_ingest.py historical --preset presets/futures-energy.json --asset-class futures  # NYMEX energy futures
python scripts/livewire_ingest.py historical --host 192.168.1.50 --port 4001 --tickers AAPL            # Remote IB Gateway
```

`BZ` is retired from new futures ingestion: daily directory discovery skips
stored BZ contracts and historical/daily BZ requests fail before IB access.
Stored BZ parquet remains readable. `COIL` is maintained as its own IPE series;
the two roots are never merged, relabeled, or treated as continuous history.

**Backfill mode** (`--backfill`) fetches only missing older data for tickers
already in bronze parquet:

- Queries each ticker's oldest existing `trade_date` from parquet
- Fetches the inception → oldest_date gap. For equity, `--source auto` keeps this
  deep older-history path on IB. `--source massive` is explicit and does not
  complete the cursor if the returned range does not reach the requested start.
- Merges older rows into the canonical parquet snapshot
- Uses separate cursor JSON: `cursor_backfill_{name}.json`
- Skips tickers not in bronze parquet (use normal fetch first)

### Orchestrated runners

```bash
python scripts/livewire_ingest.py backfill-all   # Full warehouse build (Python orchestrator)
python scripts/livewire_ingest.py daily-backfill # Lightweight daily catch-up (Python orchestrator)
```

- `backfill-all` (`livewire_scripts/backfill_runner.py`) is the default warehouse
  build: equity daily seed/backfill for `sp500`, `ndx100`, `r2k` (older-history
  daily phase IB-backed through `--source auto`), then FRED Treasury rates, then
  one maximum-entitled-history full-market Massive flat-file equity-intraday build
  in parallel with the CBOE/IB volatility lane, finishing with a DuckDB coverage
  refresh.
- `daily-backfill` (`livewire_scripts/sync_runner.py`) is the routine catch-up
  runner: Massive for recent equity daily gaps, one whole-market flat-file
  catch-up over `MDW_DAILY_BACKFILL_INTRADAY_DAYS` (7), the full-universe
  `flatfile-ingest-daily catch-up` day_aggs lane
  (`MDW_DAILY_BACKFILL_DAY_AGGS_DAYS`, 7) before the intraday flatfile phase, then
  side lanes (FRED rates, CBOE daily volatility, IB volatility intraday), and the
  DuckDB coverage refresh last. Prints one `SUMMARY_JSON` line at the end.

### `robust` — per-ticker IB orchestrator for bulk runs

Use it instead of direct `historical` loops for any IB bulk run larger than
roughly five tickers.

```bash
python scripts/livewire_ingest.py robust --preset presets/sp500.json --mode seed
python scripts/livewire_ingest.py robust --preset presets/sp500.json --mode backfill
python scripts/livewire_ingest.py robust --tickers AAPL MSFT --mode seed --timeout 300 --max-attempts 3 --cooldown 60
```

### Output paths

Per-ticker bronze Parquet at
`data-lake/bronze/asset_class=equity/symbol=<ticker>/{1d,1m,5m,30m,1h}.parquet`;
volatility/index bronze under
`data-lake/bronze/asset_class=volatility/symbol=<ticker>/`; futures under
`asset_class=futures/symbol=ES_202506/1d.parquet`; FRED rates under
`asset_class=rates/symbol=<series>/1d.parquet`.

Delisted symbols that should no longer participate in future syncs or backfills
are archived outside the canonical sync path under
`data-lake/bronze-delisted/asset_class=equity/symbol=<ticker>/1d.parquet`.

### Futures preset format

Futures presets use a `contracts` array instead of `tickers`:

```json
{
  "name": "futures-index",
  "asset_class": "futures",
  "contracts": [
    { "root": "ES", "exchange": "CME", "expiry": "202506" },
    { "root": "NQ", "exchange": "CME", "expiry": "202506" }
  ]
}
```

`load_preset()` flattens these into composite tickers (`ES_202506`) and returns an
exchange map for contract construction.

---

## 4. Non-equity lanes

### CBOE volatility indices

Fetched from CBOE's public API
(`cdn.cboe.com/api/global/delayed_quotes/charts/historical/`), not IB. This is the
authoritative source for VIX, VVIX, VXHYG, VXSMH and all other CBOE volatility
indices. For `VIX` and `SPX`, `cboe-vol` also appends newer rows from CBOE's
official daily-price CSV backup when the chart JSON lags.

```bash
python scripts/livewire_ingest.py cboe-vol      # CBOE vol indices (daily sync, preferred)
```

### FRED Treasury yields

Uses `FRED_API_KEY`. Default series `DGS3`, `DGS5`, `DGS10`, `DGS30`; writes
`trade_date`, `symbol_id`, `tenor_years`, `yield_pct`, `source` to
`data-lake/bronze/asset_class=rates/symbol=<series>/1d.parquet`.

```bash
python scripts/livewire_ingest.py fred-rates    # DGS3/DGS5/DGS10/DGS30
```

A 5xx or a read timeout is retried `fred_retry_attempts` times with an
`fred_retry_backoff_s` linear backoff (`clients/constants.py`, overridable for
one run with `LW_DECLARED_FRED_RETRY_ATTEMPTS` / `LW_DECLARED_FRED_RETRY_BACKOFF_S`);
a 4xx is raised on the first attempt. One series failing does not skip the
others, and the command exits 1 if any series is still unfetched — so a
nonzero exit can still mean some series were written.

### EIA energy (petroleum, natural gas, nuclear, electricity, and every EIA bulk family)

Uses `EIA_API_KEY`. One command, two channels, both declared in `livewire_scripts/fetch_eia.py`:

**API datasets** (`DATASETS`, ids like `petroleum/stocks/1w`, `electricity/region/1h`):

| product | datasets | frequency | file |
|---|---|---|---|
| `petroleum` | `spot_price` · `retail_price` · `weekly_supply` (full WPSR) · `stocks` · `refiner_production` · `blender_production` · `imports_by_country` · `heating_oil_propane` | daily / weekly | `year=<YYYY>/1d\|1w.parquet`, keyed `period, series` |
| `natural_gas` | `spot_price` (Henry Hub `RNGWHHD`) · `storage` | daily / weekly | `year=<YYYY>/…`, keyed `period, series` |
| `nuclear` | `outages_us` · `outages_facility` · `outages_generator` | daily | `year=<YYYY>/1d.parquet` |
| `electricity` | `region` · `fuel_type` · `sub_ba` · `interchange` | daily + hourly (UTC) | `month=<YYYY-MM>/1d.parquet` + `1h.parquet` |

**Bulk families** (`BULK_FAMILIES`; `https://www.eia.gov/opendata/bulk/<code>.zip`), every
series at monthly (`1mo`), quarterly (`1q`), annual (`1y`) and PET's 4-week (`4w`)
frequency, as `product=<p>/dataset=<code>/year=<YYYY>/<tf>.parquet` keyed `period, series`
(`period` = the period's first day) plus `series.parquet` (name, units, geography, …):
`PET`, `PET_IMPORTS` → petroleum · `NG` → natural_gas · `ELEC` → electricity · `COAL` ·
`TOTAL` → total_energy · `SEDS` → state_energy · `INTL` → international · `EMISS` → emissions
(discontinued upstream) · `STEO` → steo, kept whole per release as `vintage=<YYYY-MM-DD>/`
(a forecast is rewritten by every release). PET/NG daily and weekly stay on the API.
A value EIA publishes as a marker (`NA`, `W`, `--`, `ie`, …) is stored null with the marker
in `value_flag`. `EBA` is the hourly grid monitor: mapped onto the four hourly API datasets.
AEO/IEO (long-range outlooks) are not imported.

Measured on the mini, 2026-09-23: ELEC (60M points) 164 s, 2.0 GB peak; PET + PET_IMPORTS
+ COAL + SEDS + INTL + STEO 76 s; NG + TOTAL + EMISS 20 s.

```bash
python scripts/livewire_ingest.py eia                                   # scheduled (sync_runner phase 2b): API lookback, then the bulk families that are due
python scripts/livewire_ingest.py eia --dataset petroleum natural_gas nuclear --start 1980-01-01   # API backfill; each dataset clamps to its first period
python scripts/livewire_ingest.py eia --dataset electricity/region/1d --start 2024-03-01 --end 2024-03-31   # rerun one failed window
python scripts/livewire_ingest.py eia --bulk PET ELEC                   # import these families now, due or not
python scripts/livewire_ingest.py eia --bulk EBA                        # hourly electricity history (691 MB)
```

A bulk family is **due** when its manifest (`https://api.eia.gov/bulk/manifest.txt`)
`last_updated` moved and its last import is at least `eia_bulk_refresh_days` old
(`eia_eba_refresh_days` for EBA). The last import is the newest ledger row
`evidence(kind='eia_bulk', subject=<code>)`, whose payload names the zip
(`raw/eia/bulk/<code>/<last_updated>.zip` — `raw/eia` is a symlink onto the lake volume,
like `raw/massive`) and the rows published. A family with any failed partition writes
no evidence row, so it stays due. The first EBA import also fetches from the API every
facet value the bulk file lacks (on 2026-09-23: BA `SWPW`, fuel types `BAT`/`SNB`/`PS`,
several sub-BAs); afterwards the daily lookback keeps them.

**Bulk vs API.** Every upsert counts the stored values it replaces with a different
value as `eia_values_revised` (scope `<dataset>:<window>`). That one measurement answers
both open questions: whether EIA revises history older than the lookback (a bulk
re-import changing old rows), and how far the two channels disagree (an API fetch over
bulk-imported rows). `source` says which channel wrote a row: `eia_bulk` or `eia`.

**Status.** `EIA freshness`: each API dataset's newest `eia_staleness_days` against its
declared `max_lag_days` (provisional, from one observation plus EIA's release days);
none measured in 4 days is UNKNOWN. `EIA bulk imports`: `eia_bulk_behind_days` (0 when
current with the manifest, else the age of the last import) against twice the refresh
interval.

EIA's published limit is < ~9,000 requests/hour and < 5/s; requests are spaced
`eia_min_request_interval_s` apart, and a 429 (a temporary key suspension) is
retried like a 5xx (`eia_retry_attempts`, `eia_retry_backoff_s`). A failed
window is filed as `eia_fetch_failed`, scope `<dataset id>:<YYYY-MM>:<status>` or
`bulk/<code>:<status>`, and the command exits 1; the rest still publishes. `eia.gov` is
unreachable from the MacBook's network — run it on the mini.

### FX and DXY

`scripts/livewire_ingest.py fx` is the only writer of `asset_class=fx`. It is not
an IB lane. Source per (symbol, timeframe) — never mixed within one file:

|                | Daily            | 1m / 5m / 30m          | 1h        |
| -------------- | ---------------- | ---------------------- | --------- |
| Currency pairs | Yahoo `<PAIR>=X` | **Massive** `C:<PAIR>` | **Yahoo** |
| `DXY`          | Yahoo `DX-Y.NYB` | Yahoo                  | Yahoo     |

```bash
python scripts/livewire_ingest.py fx                       # seed maximum depth (~2h)
python scripts/livewire_ingest.py fx --days 7              # nightly catch-up
python scripts/livewire_ingest.py fx --tickers DXY EURUSD --timeframes 1d 1h
```

- `--days` bounds only Massive. Yahoo's chart API takes discrete `range=` values,
  so Yahoo-sourced series always fetch their full window regardless.
- History is **accumulated**: never replace an intraday fx file — a replace throws
  away everything that has already rolled out of the provider's window.

### IB midpoint spot: `fx_ib` and `cmdty` (1d + 1m)

The IB spot universe is `presets/fx-ib.json` (every registered pair IB IDEALPRO
serves) plus `presets/cmdty-metals.json` (XAUUSD, XAGUSD). All bars are IB
`MIDPOINT`; the bar dated D is the IB FX/metals day closing **17:00 New York** on D.
`asset_class=fx` (Yahoo/Massive) is a different series and is never written by IB.

| Timeframe | Writer | Runs |
| --- | --- | --- |
| 1d | `daily --asset-class fx_ib` / `cmdty` | `com.livewire.ib-evening` ~17:20 NY; 05:00Z daily-update is the catch-up |
| 1m | `ib-1m` (UTC bar start) | `com.livewire.ib-evening`, after the 1d lanes |

```bash
# 1d seed from IB's head (default --years 10 stops short; XAUUSD's IB head is 2010-06-08).
# --reset: a cursor left by an earlier seed silently skips the symbols it lists.
python scripts/livewire_ingest.py historical --preset presets/fx-ib.json --asset-class fx_ib --years 0 --reset
python scripts/livewire_ingest.py historical --preset presets/cmdty-metals.json --asset-class cmdty --years 0 --reset
# 1m: nightly catch-up / history from signal-lab's IB archive / IB history seed (paced, hours)
python scripts/livewire_ingest.py ib-1m
python scripts/livewire_ingest.py ib-1m --archive ~/signal-lab-data/ib-1m --symbols EURUSD XAUUSD
python scripts/livewire_ingest.py ib-1m --symbols AUDUSD --since 2010-06-08
```

- Only completed sessions are stored: nothing at or after the most recent 17:00 NY.
- `--archive` reads only files listed in the archive's `MANIFEST.csv` whose sha256
  matches; `.partial` years are refused. Existing bars are never overwritten.
- Holes over 6 days are printed and filed as `ib_1m_holes`; `status` grades
  `last_session` scope `ib_1m` ("IB 1m behind").
- A nightly run (no `--since`) stores nothing for a symbol whose new bars leave a hole
  after its stored tail (an IB timeout answers `[]`); the symbol fails and the next run
  refetches. The run has a `run_budget_s/ib-1m` wall clock: a Gateway that loses IBKR
  can hang `qualifyContracts` forever, and launchd never restarts a running job.
- A request asks only for the missing sessions (`ib_request_timeout_s/1m` 600 s; ib_async
  answers a timed-out request with `[]`). A newest chunk with no bars fails the symbol:
  read as "up to date", a total outage was exit 0.
- launchd has no TimeZone key and the mini is HKT (no DST): the ib-evening plist
  fires at 05:20 and 06:20 HKT so one run lands at 17:20 NY all year.

### Index option chains: `futu-options` (Futu OpenD)

SPX, VIX, NDX and RUT chains from a logged-in Futu OpenD (`LW_FUTU_HOST`/`LW_FUTU_PORT`,
default `127.0.0.1:11111`) into
`bronze/asset_class=option/underlying=<U>/date=<D>/{contracts,snap_<HHMM>}.parquet`.
Plan: `docs/plans/2026-10-16-futu-market-data-uplift-plan.md` (W1).

```bash
python scripts/livewire_ingest.py futu-options                       # whatever the NY clock says is due
python scripts/livewire_ingest.py futu-options --underlying SPX VIX  # capture now, due or not
```

- Cadence: SPX/VIX every 10 min 09:40 → close + 10 min; NDX/RUT on :00/:30; all four at
  the official slot, close − 15 min. `com.livewire.futu-options` fires at :00/:10/…/:50
  and :45; a tick with nothing due exits 0 and writes no run row. A tick after the
  official slot and before the end of the close minute (16:00:59 on a full day) also takes
  any official capture still missing. Each official capture checks that deadline again right before its
  first quote request (after any lock wait and discovery); one that gets there later is not taken (`futu_official_past_close`, exit 1, `status` BAD).
- `contracts.parquet` is the expected set: discovered at the first tick, and the 15:30 tick
  adds strikes listed since (`futu_contracts_added_intraday`). A snapshot file is written
  once and never rewritten; a rerun of a slot grades the stored file again. Any expected
  contract missing (`futu_min_capture_ratio/option` 1.0), or no row with a bid or an ask,
  fails the underlying and the run exits 1. A code OpenD rejects by name is stored as a
  `refused = true` row, printed, and left out of the ratio; the official capture's
  refusals make `status` WARN. A rejected batch is halved until each bad code stands alone;
  a batch of three or more in which no code is served stops the underlying instead. An AM-settled option (SPX/NDX/RUT monthlies, VIX) is not
  expected on its own expiry day: it stopped trading the session before. A failed 15:30
  re-discovery captures the held set (`futu_discovery_failed`). One underlying's error
  never costs the others.
- Exit 86 (DEGRADED): OpenD unreachable, no session within `futu_connect_timeout_s`, the
  quote session lost mid-run, or `us_option_qot_right` below LV1.
- The index itself has no Futu quote; each row carries its ETF's bid/ask/last as a proxy
  (`proxy_code`: SPY for SPX, QQQ for NDX, IWM for RUT, none for VIX). Vendor IV/greeks are
  advisory (0.0 = not modelled). `oi_asof` is the previous session.
- `status` "Futu option snapshots" grades the latest New York session whose close + 30 min
  has passed, so the next morning's watchdog and digest see it. BAD: an official capture
  missing or short. It reads `futu_official_*` measurements only, so a late tick's regular
  slot in the same run cannot stand in for the official one. WARN: the official capture's quote lag above `futu_max_quote_lag_s/option`
  (a delayed feed reads ~900 s), refused codes in it, or the latest run not OK. UNKNOWN: no lag measured, or no run on this host
  in 7 days (not deployed here). A missed official slot cannot be refilled after the close.

### Equity 1m before the Massive floor: `futu-1m-history` (Futu OpenD)

Massive flat files reach back a rolling 5 years; Futu serves regular-session 1m for a rolling
~8 years (2,928 days), raw prices, live securities only. This prepends the Futu bars dated
before a symbol's first Massive session to its equity `1m` file, plus the `5m`/`30m`/`1h`
bars aggregated from them. It never rewrites a bar the file already holds.

```bash
# release venv (it carries futu-api); dry run grades every symbol and writes nothing
~/market-warehouse/current/.venv/bin/python scripts/livewire_ingest.py futu-1m-history --preset presets/btc-equities.json
~/market-warehouse/current/.venv/bin/python scripts/livewire_ingest.py futu-1m-history --tickers MSTR MARA --apply
```

- A symbol is refused (measurement `futu_1m_prepend_refused`, scope `<ticker>:<reason>`) when
  Futu's closes on the Massive file's first ~90 days miss Massive's by more than 1 cent on
  over 2% of bars, the overlap is under 20 sessions, Futu's pre-floor daily returns disagree
  with bronze 1d, Massive has no ticker-change history for it, or the symbol also lives in
  `bronze-delisted`. The 1d gate runs only on days bronze 1d holds before the floor;
  `futu_1m_pre_floor_return_pairs` = 0 means it could not run (GME, CAN).
- Only days on or after the date the current ticker took effect (Massive
  `/vX/reference/tickers/<T>/events`, needs `MASSIVE_API_KEY`) are prepended: Futu is keyed by
  security and serves a renamed security's predecessor (BTBT was DNJR until 2020-10-15). A
  ticker whose oldest Massive event is a name change is trimmed too (MARA 2021-03-01).
- Only a file that starts on or before the oldest complete raw Massive partition is extended.
  A later start is the ticker's own listing or rename (DJT, XXI, NAKA, ABTC, CIFR); Futu is
  keyed by security and would hand it the predecessor's history, which bronze keeps under
  the old ticker.
- Prepended days are regular session only: pre-floor bars have no pre/post-market minutes,
  and their 15:59 bar holds the closing auction (Futu folds it into its last bar), which a
  Massive day keeps in its 16:00 bar.
- A `flatfile-ingest backfill` rebuild keeps every bar older than its first day in scope, so
  a prepend survives a whole-market republish.
- The Futu floor rolls forward one day per day; a day not pulled is gone from Futu.
- Back up the four files per symbol into `repairs/` before `--apply`.

### IB intraday backfill (non-equity only)

Equity intraday uses `flatfile-ingest`. This command is IB-only.

```bash
source ~/market-warehouse/.venv/bin/activate
python scripts/livewire_ingest.py intraday-backfill --timeframe 1m --asset-class futures --source ib --preset presets/futures-index.json
python scripts/livewire_ingest.py intraday-backfill --timeframe 5m --asset-class volatility --source ib --preset presets/volatility-intraday.json
```

- Per-timeframe cursor: `~/market-warehouse/cursors/cursor_intraday_{1m,5m,30m,1h}_{preset}.json`. Resumes after interrupt.
- IB error 162/200 ("HMDS no data" / ambiguous contract) marks the ticker complete and moves on.
- Default depth: 5 years for 1m, 2 years for 1h, 1 year for 5m (matches `INTRADAY_MAX_DEPTH`).
- `--days N` fetches only a recent calendar-day window, for daily catch-up jobs.
- `--from-latest` (with `--days`) widens that window per ticker back to its newest stored bar, capped at `intraday_catchup_max_days` (120). The volatility intraday catch-up passes it, so a Gateway outage longer than the window heals on the first run back.
- A hole between stored bars (an interior gap) is not healed by `--from-latest` and not reported by the gap scan (G2 is off): refill it with `--days N` reaching past it. Rows merge; existing bars win.
- `--skip-existing` consults `min(bar_timestamp)` in the existing per-ticker parquet and skips if it already covers the requested depth.
- Logs to `~/market-warehouse/logs/backfill_intraday_{1m,5m,30m,1h}_YYYY-MM-DD.log`.

### Asset-class contract selection

- `--asset-class volatility` uses `Index('SYMBOL', 'CBOE')` contracts instead of
  `Stock('SYMBOL', 'SMART')` and writes to `data-lake/bronze/asset_class=volatility/`.
- `--asset-class futures` uses `Future(root, expiry, exchange)` contracts with
  composite tickers (`ES_202506`), writes to `data-lake/bronze/asset_class=futures/`,
  and uses the futures parquet schema.
- The scheduled `daily --asset-class futures` lane resolves `presets/futures-rolling.json`
  against IB ContractDetails on each run. It tracks all listed energy delivery
  months through the current month plus 15 months, and the first two live delivery contracts for metals,
  agriculture, index (ES/NQ/RTY/YM) and treasury (ZN/ZB/ZF) roots. Missing selected contracts are full-history seeded through the
  robust IB runner before the daily scan. The subsequent scan still visits all
  existing non-retired futures directories; BZ is excluded while its parquet
  remains stored. The dated
  `futures-active.json` is a reproducible seed snapshot, not the rolling rule.
  The coverage report resolves this same live list for its futures denominator.
  If IB is unavailable, futures coverage is `UNKNOWN`; equity coverage and
  recovery continue, and the rolling-resolution failure is recorded in the log.

---

## 5. Massive flat files

### `flatfile-ingest` — equity intraday (the only equity-intraday path)

```bash
source ~/market-warehouse/.venv/bin/activate
python scripts/livewire_ingest.py flatfile-ingest discover
python scripts/livewire_ingest.py flatfile-ingest backfill
python scripts/livewire_ingest.py flatfile-ingest catch-up --days 7
python scripts/livewire_ingest.py flatfile-ingest repair --dates 2026-06-05
```

Requires `MASSIVE_S3_ACCESS_KEY` and `MASSIVE_S3_SECRET_KEY`. `backfill` discovers
the provider-entitled range and refuses to download unless projected storage
leaves the configured reserve. Modes operate on every symbol in each selected
whole-market file; **ticker and preset filters are unsupported**.

- Raw partitions: `data-lake/raw/massive/us_stocks_sip/minute_aggs_v1/date=YYYY-MM-DD/`
- Resume state: `~/market-warehouse/cursors/`

### `flatfile-ingest-daily` — full-universe equity daily (~20K tickers)

Reads Massive's `day_aggs_v1` whole-market daily flat files and writes per-ticker
`1d.parquet` bronze via `BronzeClient` — no intraday derivation.

```bash
source ~/market-warehouse/.venv/bin/activate
python scripts/livewire_ingest.py flatfile-ingest-daily discover
python scripts/livewire_ingest.py flatfile-ingest-daily backfill --workers 4
python scripts/livewire_ingest.py flatfile-ingest-daily catch-up --days 14
python scripts/livewire_ingest.py flatfile-ingest-daily repair --dates 2026-06-11
```

Requires `MASSIVE_S3_ACCESS_KEY` and `MASSIVE_S3_SECRET_KEY`.

- Raw partitions: `data-lake/raw/massive/us_stocks_sip/day_aggs_v1/date=YYYY-MM-DD/`
- Durable cursor: `~/market-warehouse/cursors/`
- Publish phase uses a process pool by default (`--workers`, env
  `MDW_FLATFILE_DAILY_WORKERS`, default 4) with 32 ticker buckets per day
  (`--buckets`, env `MDW_FLATFILE_DAILY_BUCKETS`).

Both commands can run side-by-side — separate raw paths and separate cursors.

**Caveats that change how you run these:**

- The flat-file **GET floor is a rolling 5 years**; LIST advertises a 2003 start
  that is not fetchable. `backfill` is therefore not a deep-history tool — it
  re-fetches inside the rolling window only.
- **Never delete raw partitions to reclaim space.** Anything older than the
  current floor cannot be re-downloaded.
- Massive's S3 `global_forex/` prefix lists back to 2010 but GETs 403 — the
  flat-file entitlement covers `us_stocks_sip` only.

---

## 6. Corporate actions + Silver

### Corporate actions

Artifacts live at
`data-lake/bronze/asset_class=corporate_action/symbol=<encoded_symbol>/events.parquet`.

```bash
python scripts/livewire_ingest.py corporate-actions --tickers NVDA AAPL SPY       # Targeted Massive split/dividend reconciliation
python scripts/livewire_ingest.py corporate-actions --full-reconcile              # Whole equity-bronze universe; may infer cancellations
python scripts/livewire_ingest.py corporate-actions --workers 4 --resume --full-reconcile  # Resume incomplete whole-universe reconciliation
python scripts/livewire_ingest.py corporate-actions --dry-run                     # Compare without publishing
```

Targeted runs never infer disappearance by default; full reconciliations may
append cancellation revisions.

#### Convert foreign-currency dividends to the equity currency

`corporate-actions convert-dividend-currency` finds active dividends whose
currency differs from the equity's (security_master, else USD) and supersedes
them with `provider="eod_fx"` rows converted at the FX bronze `1d` close on the
ex-date (previous session on an FX holiday; no bar within 5 sessions → skipped
with `no_fx_bar`, never estimated). Currencies in `USD_PEGGED` (currently BMD
at 1.0) convert at the peg with no FX lookup — `method=peg`, `fx_date=ex_date`,
`source_hash=None`. Dry-run by default; `--apply` requires
`--output-dir` and writes `dividend_fx_conversion_applied.json` — the audit
trail the grok repair produced by hand. Every run emits `runs`
(`job='dividend-fx'`), `dividend_currency_mismatch` (remaining), and
`dividend_fx_converted`/`dividend_fx_skipped` measurements; apply also commits
each FX bar to the evidence CAS and writes one `evidence` row per ref.

The nightly `corporate-actions` lane runs this itself, with `--apply` and
`<lake>/repairs/dividend_fx/` as the output dir, at the end of **every** resume
cycle — a resumed tail and this night's own pass each convert their own
dividends, under `<lane run id>-dividend-fx` and then `-dividend-fx-2`. It can
never change the lane's exit code. The command below is for a targeted repair.

Its scope is **not** the whole store: a dividend's currency does not change, so
the lane converts only the tickers whose fetch this cycle carried a cash
dividend in a currency other than that equity's own (a USD dividend on a
BMD-denominated equity counts), plus whatever the previous conversion left in
`<lake>/repairs/dividend_fx/pending.json` (`ex_date_pending` / `no_fx_bar`).
That union is every symbol that can need a conversion tonight, which is why it
still measures `scope='all'`. It self-heals: each nightly fetch returns a
symbol's full dividend history, so every symbol with a foreign-currency
dividend is re-marked every night — `pending.json` only bridges a symbol whose
own fetch failed the same night, and a lost mark is repaired by the next successful fetch of that symbol (not necessarily the next night: consecutive fetch failures or a resumed cycle that skips it delay that).
Running this command with no `--tickers` is the one full pass over the CA
store — the bootstrap and audit path.

Measurement scope follows the ticker scope: a pass with neither `--tickers` nor
`--preset` files `scope='all'` and is what `status` grades; either flag files
`scope='subset'`, so a one-symbol repair cannot erase the night's whole-scope
WARN by being the newest row of the day.

A dividend whose ex-date has not closed yet is skipped as `ex_date_pending` and
is **not** counted in `dividend_currency_mismatch` — the next run converts it at
the real ex-date close; `no_fx_bar` is counted, being a genuine leftover. The
`status` check grades the newest whole-scope row of the day among
`dividend_currency_mismatch` and `dividend_fx_error`: a conversion that raised
files the error row (the lane swallows the exception) and reads UNKNOWN, and a
later successful pass supersedes it. On top of that, today's `corporate-actions`
lane must have finished (`lane_results.outcome='done'`) — a SIGKILL at the lane
budget emits nothing at all, so no row can speak for it.

```bash
python scripts/livewire_ingest.py corporate-actions convert-dividend-currency                       # dry-run, all CA-store symbols
python scripts/livewire_ingest.py corporate-actions convert-dividend-currency --tickers ACR         # dry-run, one symbol
python scripts/livewire_ingest.py corporate-actions convert-dividend-currency --apply --output-dir ~/market-warehouse/grok_index/gaps/
```

`corporate-actions cancel-reviewed-splits [--apply]` cancels each Massive "split" listed in
`REVIEWED_NOT_SPLITS` (`livewire_scripts/sync_corporate_actions.py`, each entry with its
evidence; today XLF 2016-09-19, the XLRE spin-off). Dry-run by default; both modes file a
`reviewed-split-cancel` run and a `reviewed_split_cancelled` measurement. The cancel row is
provider `review`, so a reconcile of the same payload keeps it; a restated payload re-inserts
and needs a new review.

```bash
python scripts/livewire_ingest.py corporate-actions cancel-reviewed-splits            # dry-run
python scripts/livewire_ingest.py corporate-actions cancel-reviewed-splits --apply
```

`--resume` is what the nightly lane passes, every night. It continues the
per-symbol cursor for this exact scope (lake root, ticker set, `--full-reconcile`,
`--dry-run`); a cursor from a different scope, a finished pass, or an unreadable
file starts a fresh pass and says so on stderr rather than failing. When a resumed
tail finishes and there is budget left, the same invocation opens a new cursor and
does a full pass, so a night that catches up still reconciles the whole universe.
`cycles` in the JSON summary says how many passes ran. Progress is heartbeat to
`measurements(scope='corporate-actions', name='progress'|'progress_total')` every
500 symbols, so a lane killed at its budget still records how far it got —
`livewire_ops.py status` renders it as `Corporate-action progress`.

#### Restore yahoo splits the cancellation-inference bug wrongly cancelled

`corporate-actions restore-yahoo-splits` finds every yahoo-provider split whose
current head is `cancelled` (the shape left by the 2026-07-19/07-26
full-reconcile bug — pm:2026-07-19-cancellation-inference-provider-scoped) and,
per candidate, checks Yahoo still lists the split (within 3 days / 2% of the
row) and, for an ex-date on/after the IB floor (1993-01-29), confirms the
price step against IB (`--ib-verify`, required with `--apply`); below the
floor Yahoo's listing alone is accepted. Dry-run by default: grades every
candidate and writes nothing. `--apply` revives each restorable candidate
through the store's fixed revival path, with an evidence envelope
(`kind="yahoo-split-restoration"`) committed to the CAS that
`shepherd-actions export` later proves — the row's `evidenceGrade` in the v2
receipt is `ib_verified` or `yahoo_only`. If IB is unreachable every IB-window
candidate is left cancelled and the command exits 86; pre-floor candidates
still restore and the run's own measurements/`runs` row are still emitted.

```bash
python scripts/livewire_ingest.py corporate-actions restore-yahoo-splits                                   # dry-run, every cancelled yahoo split head
python scripts/livewire_ingest.py corporate-actions restore-yahoo-splits --tickers AMC                     # dry-run, one symbol
python scripts/livewire_ingest.py corporate-actions restore-yahoo-splits --tickers AMC --apply --ib-verify --output-dir ~/market-warehouse/repairs/yahoo_splits/
```

#### Why was corporate-actions slow last night?

```bash
uv run python scripts/livewire_ops.py ledger query "select name, value, unit from measurements where scope = 'corporate-actions' and run_id = '<run_id>' order by name"
```

Read them together; no single one of them answers the question.

- `provider_wait_s` large → the lane is asleep, not working: throttled or
  retrying. More `--workers` will not help.
- `provider_throttled` large → the provider is pushing back. More workers make
  it worse; the lane needs preemptive pacing (`min_interval_seconds`) like fx
  has. The 5 req/min figure elsewhere in this repo is **fx-scoped**; this
  lane's ceiling has never been measured.
- `provider_errors` large → attempts that never got a response. Each costs a
  full request timeout plus a backoff and is invisible in response counts.
- `provider_latency_p95_ms` high with the three above near zero → the endpoint
  itself is slow. This is the only case where more `--workers` is the lever.

`provider_latency_p95_ms` is socket time per attempt only; it does not include
`provider_wait_s`, by construction — the sleeps happen outside the measured
window. Join on `run_id` to `lane_results.elapsed_s` for the lane's wall-clock.

### Silver rebuild

Silver artifacts publish beneath `MDW_SILVER_DIR` (default `data-lake/silver`).
Immutable revision manifests are written before `current.json`, the final
cross-file commit record.

```bash
python scripts/livewire_store.py rebuild-silver --tickers NVDA AAPL SPY   # Targeted adjusted daily/factor rebuild
python scripts/livewire_store.py rebuild-silver --full --dry-run          # Full comparison without publishing
python scripts/livewire_store.py rebuild-silver --full --dry-run --failure-output /tmp/rev3-dry.json
```

Progress is heartbeat to `measurements(scope='silver', name='progress'|'progress_total')`
every 500 symbols and once more at the end, exactly as corporate-actions does, so a
`--full` walk killed at its lane budget still records how far it got —
`livewire_ops.py status` renders it as `Silver progress`.

Trim controls:

- `--continuity-threshold` (default `6.0`) — the blind window scan over the
  adjusted series.
- `--continuity-allowlist <ISO_DATE>…` — exempt evidence-backed dates (global by
  date, not per-symbol).
- `--allow-window-regression` — overrides the withhold-on-regression gate.
  **Required exactly once, for the rev-3 bootstrap.**
- `--failure-output <path>` — writes the failure manifest that `resolve-yahoo-basis`
  consumes.

Quarantined symbols have their artifact **moved** to
`<silver>/evicted/<revision>/…`, not merely dropped from the manifest.

### Break triage

Classifies each break the audit recorded against Massive as a second source.

| Signal                                                  | Verdict          | Effect                                             |
| ------------------------------------------------------- | ---------------- | -------------------------------------------------- |
| Our jump present in Massive's **raw** series            | `real_move`      | keep — never trimmed                               |
| Our jump absent from Massive's raw series               | `bad_data`       | trim                                               |
| Massive's **adjusted÷raw** factor steps across the date | `missing_action` | trim (the record is what's missing, not the price) |
| Provider cannot answer                                  | `inconclusive`   | trim                                               |

```bash
python scripts/livewire_quality.py triage-breaks \
    --audit-manifest <.../audit.json> --output <lake>/repairs/triage/current.json --resume
```

- The verdict manifest is durable and **default-loaded** from
  `<data-lake-root>/repairs/triage/current.json`. The nightly job passes no flags.
  **Never delete the verdict store to "force a re-triage"** — a verdict obtained
  today may be unobtainable next year.
- `/v2/aggs` is entitled for a rolling ~5 years only; every older break is
  `inconclusive`. A large `inconclusive` count is the expected shape.
- Transient provider failures abort the run and are never checkpointed; `--resume`
  re-asks them.

### Price-basis command set

`scripts/livewire_quality.py calibrate-daily-basis` ·
`scripts/livewire_store.py migrate-price-basis` ·
`scripts/livewire_quality.py audit-split-basis` ·
`scripts/livewire_quality.py resolve-split-basis` ·
`scripts/livewire_store.py repair-split-basis` ·
`scripts/livewire_quality.py audit-legacy-basis` ·
`scripts/livewire_quality.py triage-breaks` ·
`scripts/livewire_store.py repair-legacy-basis` ·
`scripts/livewire_store.py rollback-legacy-basis`

Audit manifests record their resolved data-lake root; repair and rollback reject a
different active root before mutation, and reject a manifest with no root recorded
rather than failing open.

### Legacy-basis full repair → rev-3 (operator-reviewed, resumable)

Run the phases in order and **review the `mixed` count before touching IB**.

```bash
# Run these FROM THE REPO ROOT: --presets-dir defaults to a cwd-relative Path("presets"),
# so --priority-only elsewhere used to silently repair zero symbols and exit 0. It now errors.

# 1. Offline audit → manifest (read-only; never mutates bronze). REVIEW counts{clean,mixed,error}.
python scripts/livewire_quality.py audit-legacy-basis --full \
    --output <lake>/repairs/silver-legacy-basis/<stamp>/audit.json

# 2a. FIRST BATCH ONLY — sp500 + ndx100 + r2k members (defer the ~10.6K tail).
#     IB re-derivation is 2FA-gated and never auto-retries a connection failure.
#     --dry-run first: fetch, classify and self-check with no bronze write (status "would-repair").
python scripts/livewire_store.py repair-legacy-basis \
    --audit-manifest <.../audit.json> --output-dir <.../repair-batch1> --priority-only --dry-run
python scripts/livewire_store.py repair-legacy-basis \
    --audit-manifest <.../audit.json> --output-dir <.../repair-batch1> --priority-only --resume
# --symbols XLF rescales the rows before an IB_DISTRIBUTION_FACTORS ex-date (clients/price_basis.py)
# by the one factor fresh IB agrees on (fails closed under 99%); nothing from the ex-date on changes.
# An audit item {"klass": "chunk", "chunks": [{"start", "end", "factor"}]} rescales only rows in [start, end), when
# fresh IB measures that factor against 20 rows each side (1%) and both sides agree; otherwise `ambiguous`. Every run files a `repair-legacy-basis` ledger run and
# `legacy_basis_<status>` measurements.
# Every mutated parquet is copied verbatim to <output-dir>/backup/ FIRST; the sidecar
# records backup_sha256. To undo the batch (or one symbol):
python scripts/livewire_store.py rollback-legacy-basis --output-dir <.../repair-batch1> [--tickers NVDA]

# 2b. STOP GATE — quantify the tail BEFORE committing to it.
python -c "import json; from livewire_scripts.repair_legacy_basis import summarize_progress; \
print(json.dumps(summarize_progress(json.load(open('<.../audit.json>')), \
json.load(open('<.../repair-batch1>/summary.json')), \
cursor=json.load(open('<.../repair-batch1>/cursor.json'))), indent=2))"
# tail_mixed_exact appears only when the batch ran to completion; an aborted batch
# reports tail_mixed_lower_bound instead. Decide with tail_estimated_unrepairable:
#   small tail, low ambiguous rate  → run the full tail now (drop --priority-only, keep --resume,
#                                     reuse --output-dir so the cursor skips done symbols)
#   large tail / high ambiguous rate → schedule a dedicated 2FA-gated IB batch run first
python scripts/livewire_store.py repair-legacy-basis \
    --audit-manifest <.../audit.json> --output-dir <.../repair-batch1> --resume   # tail (no --priority-only)

# 3. Triage what repair cannot fix, so real market moves are not trimmed as corruption.
python scripts/livewire_quality.py triage-breaks \
    --audit-manifest <.../audit.json> --output <lake>/repairs/triage/current.json --resume

# 4. Review the trim BEFORE publishing: window_regressions is every symbol that would
#    lose published history. On the rev-3 bootstrap this is expected and large.
python scripts/livewire_store.py rebuild-silver --full --dry-run --failure-output /tmp/rev3-dry.json

# 5. Freeze the three writers, single rev-3 publish, restore writers EVEN IF rebuild fails.
WRITERS="com.livewire.daily-update com.livewire.intraday-catchup com.livewire.daily-update-watchdog"
for L in $WRITERS; do launchctl unload ~/Library/LaunchAgents/$L.plist; done
# --allow-window-regression is required EXACTLY ONCE, here: rev-2 published untrimmed
# history, so every intentional trim reads as a regression on this first run only.
python scripts/livewire_store.py rebuild-silver --full --allow-window-regression; RC=$?
for L in $WRITERS; do launchctl load ~/Library/LaunchAgents/$L.plist; done   # restore regardless of RC

# 6. After Apex adopts rev-3, smoke-test NVDA/AMZN/GOOGL/AGL (formerly corrupt) + INTC (fail-closed control).
#    Production runs APEX_LIVEWIRE_PRICE_MODE=raw, so it serves BRONZE — a production
#    smoke test proves nothing about the adjusted path. Use an adjusted-mode canary.
```

### Unknown-basis reconstruction (`resolve-yahoo-basis`)

Flips `unknown → raw` for the unknown-basis population so split-affected symbols
can stage in Silver. **Dry-run is the default.** `--apply` **requires
`--ib-verify`** — no publish without IB confirmation. IB unreachable **aborts** the
run; `--resume` re-asks.

```bash
# dry-run: Yahoo true-raw reconstruct + self-gate the split-affected unknown-basis failures
python scripts/livewire_store.py resolve-yahoo-basis \
    --failure-manifest <.../rev-dry.json> \
    --output <lake>/repairs/unknown-basis/<stamp>/manifest.json

# apply: publish only IB-anchor-verified reconstructions (2FA-gated)
python scripts/livewire_store.py resolve-yahoo-basis \
    --failure-manifest <.../rev-dry.json> --output <.../manifest.json> \
    --apply --output-dir <.../batch1> --allow-rewrite --ib-verify --priority-order --resume
```

Every non-`published` verdict (`ib_mismatch`, `ib_insufficient_overlap`,
`high_mismatch`, `split_mismatch`, `stage_fail`) leaves bronze **untouched** and
lands in the review queue. Writes go through the same verbatim-backup +
`rollback-legacy-basis` path as the other basis repairs.

Rollout is batched and 2FA-gated: batch-1 = the split-affected unknown-basis
failures from `rebuild-silver --full --dry-run --failure-output`, then a STOP GATE
on the published-vs-review ratio before the ~12K tail. Full design:
`docs/superpowers/specs/2026-07-19-unknown-basis-ib-verified-reconstruction-design.md`
(plan archived; see git history).

### Rollback

```bash
python scripts/livewire_store.py rollback-legacy-basis --output-dir <.../batch1>              # Undo a repair batch from its backups
python scripts/livewire_store.py rollback-legacy-basis --output-dir <.../batch1> --tickers NVDA
```

---

## 7. Quality & observability

### Coverage (own launchd job, 15:05 UTC / 23:05 HKT)

For each tracked timeframe (`1d`, `1m`, `1h`, `5m`, `30m`) it counts how many
symbols in the active bronze universe for that timeframe have bars current as-of
the target trading day, using parquet footer statistics. A symbol counts as
present if it is current OR absent from the day's raw traded set (no-trade is not
missing). Writes a one-line summary to
`~/market-warehouse/logs/coverage_YYYY-MM-DD.log`.

**The job waits for facts, not the clock.** Before scanning it blocks until (a) no
`daily-update`/`intraday-catchup` run started today is still open in the ledger
and (b) `session_due_at(target)` has passed — one `coverage waiting on …` line
per 5-minute poll, capped at 6h (`LW_COVERAGE_MAX_WAIT_S` overrides, seconds).
On give-up it emits one `coverage_skipped` measurement with the reason as scope,
prints `coverage skipped: <reason>`, and exits 0 — status reads it UNKNOWN.
`--no-wait` bypasses the gate for manual runs.

```bash
python scripts/livewire_quality.py coverage                                # Today's coverage + auto-recovery (waits)
python scripts/livewire_quality.py coverage --no-recover                   # Report only
python scripts/livewire_quality.py coverage --no-wait                      # Manual run — skip the upstream/session gate
python scripts/livewire_quality.py coverage --target-date 2026-04-06       # Specific trading day
python scripts/livewire_quality.py coverage --threshold 0.99               # Stricter threshold
python scripts/livewire_quality.py coverage --force                        # Run on a non-trading day
LW_COVERAGE_MAX_WAIT_S=0 python scripts/livewire_quality.py coverage       # Gate gives up immediately (diagnosis)
```

Gap-engine artifacts written by the same command:

```bash
python scripts/livewire_quality.py coverage --target-date 2026-08-28
# writes <data-lake>/repairs/tier_a_<date>.json and decisions_<date>.json,
# plus the `scan:` line in <log_dir>/coverage_<date>.log
```

- Below the declared `coverage_alert_threshold` (default `0.95`) it triggers a targeted
  backfill subprocess and re-checks. 1d recovery uses Massive daily REST; intraday
  recovery republishes the whole target-day flat file with
  `flatfile-ingest repair --dates <date>`.
- **Safety cap (default 100):** if more than N symbols are missing for any single
  timeframe, auto-recovery aborts and records `coverage_recovery_deferred`;
  deferred on two consecutive scans grades BAD in `status`.
- Coverage never sends email. Residual gaps are `coverage_still_missing`
  measurements, which the digest renders and the watchdog pages when BAD.

Gap classes actually emitted: `G3` (nothing on disk for the series), `G1` (missing
the newest sessions), `G14` (the instrument left the tape). `G2` (interior) and
`G13` (head) are named in the taxonomy and **not** emitted.

Tier follows the repair **source**, not gap severity:

| Asset class    | Source  | Tier                         | Floor               |
| -------------- | ------- | ---------------------------- | ------------------- |
| equity         | Massive | A inside the window, B below | rolling             |
| fx             | Yahoo   | A                            | none (deep history) |
| volatility     | CBOE    | A                            | none                |
| rates          | FRED    | A                            | none                |
| futures, cmdty, fx_ib | **IB** | **always B**         | n/a                 |

The unresolved ledger lives at `<data-lake>/repairs/unresolved.json`, keyed on
`(symbol, asset_class, timeframe, session)`.

### Status — one graded view

```bash
python scripts/livewire_ops.py status
```

Grades nine cheap signals and prints a fix command for anything not OK. It reads
only what the nightly jobs already produced — it never scans parquet. Exit code is
always 0. `Verdict` is ordered `OK < UNKNOWN < WARN < BAD`.

### Ledger

```bash
uv run python scripts/livewire_ops.py ledger query "select lane, outcome, elapsed_s from lane_results order by started desc limit 20"
uv run python scripts/livewire_ops.py ledger query "select scope, date '1970-01-01' + cast(value as int) as last_session from measurements where name = 'last_session'"
uv run python scripts/livewire_ops.py ledger emit --table evidence --json '{"evidence_hash":"…","kind":"request","subject":"silver:TSLA","payload_json":"{}","source_url":null,"fetched_at":"2026-09-02T06:00:00+00:00","proposer":"human","run_id":"manual-1"}'
# LW_LEDGER_ROOT overrides the root (default <lake>/ledger); LW_RUN_ID names the run.
```

**Writing the SQL.** It reaches DuckDB unchanged. `ledger query --help` prints
these two rules; both are worth knowing before the first typo:

- SQL string literals are single-quoted, so wrap the whole query in double
  quotes: `ledger query "select * from runs where job = 'daily-update'"`.
- DuckDB reserves more words than you expect. `first`, `last`, `end`, `filter`
  and `order` are parse errors as a bare column alias — write `min(started) as
"first"`, or rename it. A bad query now exits 2 with one line and a hint
  instead of a traceback.

**Which runs are in flight.** A run writes an entry row and, later, a terminal
row with the same `run_id`, so `where ended is null` returns every entry row
ever written. Group instead:

```bash
uv run python scripts/livewire_ops.py ledger query \
  "select job, run_id, min(started) as since from runs group by job, run_id having max(ended) is null"
```

**`verdict = 'ABANDONED'`** means a run never wrote its own terminal row — a
SIGKILL, a power loss, an operator's Ctrl-C — and the next start of that job on
that host closed it. It is not a failure and does not page; `status` grades it
WARN. If the process was in fact still alive, its own terminal row lands later
and wins, because every reader takes the latest `ended`.

### Weekly quality summary

Pure parser over the seven daily coverage logs from the previous ISO week.
Self-skips on non-Sunday, so the entrypoint can call it unconditionally every day.

```bash
python scripts/livewire_quality.py weekly            # Sunday: write the report; other days: noop
python scripts/livewire_quality.py weekly --force    # Render anyway
python scripts/livewire_quality.py weekly --week 2026-14
```

Output: `~/market-warehouse/logs/quality_weekly_YYYY-WW.md`.

### Health check (intraday) — not scheduled

Interior gap detection for intraday parquet, with optional suspected-halt
annotation. Default behaviour is **report-only**. An unfiltered run appends its
summary to `~/market-warehouse/logs/interior_gaps_YYYY-MM-DD.log`; a
`--symbol`-scoped run writes no log. When `--symbol`, `--since` and `--timeframe`
are all set, the command implicitly repairs that narrow window by shelling out to
`intraday-backfill` (there is no `--repair` flag — full scope means repair).

```bash
python scripts/livewire_quality.py health --intraday --timeframe 5m                       # Scan all symbols (~3115s)
python scripts/livewire_quality.py health --intraday --timeframe 5m --symbol AAPL         # Scan one symbol
python scripts/livewire_quality.py health --intraday --timeframe 5m --symbol AAPL --since 2026-04-01  # Repair window
```

### Telemetry / quality report

```bash
python scripts/livewire_quality.py report --view summary --since 24h
python scripts/livewire_quality.py report --view flap --since 24h --source ib
python scripts/livewire_quality.py report --view quality --since 24h --severity critical
```

Views are `summary`, `flap`, `quality`; `--source` accepts `all`, `ib`, `uw`, or
`massive`. Quality flags are emitted beside parquet as `<parquet>.meta.json`;
sidecar and audit JSONL schemas are in
`docs/superpowers/specs/2026-05-17-mdw-reliability-foundation-design.md`.

### Nightly digest

```bash
python scripts/livewire_ops.py digest --email                          # unconditional send (the scheduled 15:45Z job)
python scripts/livewire_ops.py digest --run-date YYYY-MM-DD --email    # a specific day
python scripts/livewire_ops.py digest --body-out /tmp/digest.txt       # render only; no send, no ledger row
```

Runs from its own launchd job at 15:45 UTC / 23:45 HKT, after coverage's start.
The send path first waits up to 4h for today's coverage fact
(`coverage_scan_ok` or `coverage_skipped` row dated today); on timeout it mails
anyway with `COVERAGE DID NOT FINISH TODAY` as the body's first line. It is
unconditional — no dedup — and renders today's ledger state: coverage as of the
latest scan, what changed since yesterday's digest, every `notify` row sent in
the last 24h, and the full `status` surface. `--body-out` renders without
waiting. `livewire_quality.py digest` is a compatibility alias and does **not**
load the scheduled env — use the `livewire_ops.py` form for sends.

### Watchdog

```bash
python scripts/livewire_quality.py watchdog
```

Runs at 10:30 and 12:00 UTC daily and pages only when a ledger-backed status
check is BAD. Both passes run before coverage's 15:05Z gate; an upstream job
still open past 17:30Z turns "Coverage ran today" BAD on the next status read.

### Notices

```bash
python scripts/livewire_ops.py notify --kind page --subject "PAGE ..." --body-file /tmp/body.txt [--force]
```

The only email surface. `notify.send` dedupes pages by fingerprint for 24h and
records every outcome — success, failure, skip — as an `executions` row. The
SMTP transport is `livewire_node/send_mail.mjs`, pointed at Resend
(`smtp.resend.com:465`, user `resend`, password = API key). From is
`Livewire <livewire@rsiarc.com>`. Credentials live in `~/market-warehouse/.env` on the
mini — a release carries no `.env`. `rsiarc.com` must be verified in the
Resend dashboard before the first send.

| Variable                         | Default      | Meaning                                                               |
| -------------------------------- | ------------ | --------------------------------------------------------------------- |
| `MDW_ALERT_EMAIL_FROM`           | — (required) | Sender; production `Livewire <livewire@rsiarc.com>`                   |
| `MDW_ALERT_EMAIL_TO`             | — (required) | Recipient address                                                     |
| `MDW_ALERT_EMAIL_CC`             | unset        | Cc address                                                            |
| `MDW_ALERT_EMAIL_BCC`            | unset        | Bcc address                                                           |
| `MDW_ALERT_EMAIL_REPLY_TO`       | unset        | Reply-To address                                                      |
| `MDW_ALERT_EMAIL_SUBJECT_PREFIX` | `[Livewire]` | Subject prefix                                                        |
| `MDW_ALERT_SMTP_URL`             | unset        | Full `smtps://resend:<API_KEY>@smtp.resend.com:465` URL               |
| `MDW_ALERT_SMTP_HOST`            | unset        | SMTP host; production `smtp.resend.com`                               |
| `MDW_ALERT_SMTP_PORT`            | unset        | SMTP port; production `465`                                           |
| `MDW_ALERT_SMTP_SECURE`          | `false`      | TLS from connect; production `true` (SMTPS 465)                       |
| `MDW_ALERT_SMTP_USER`            | unset        | SMTP auth user; production `resend`                                   |
| `MDW_ALERT_SMTP_PASS`            | unset        | SMTP auth password; production = Resend API key                       |
| `MDW_ALERT_TRANSPORT`            | unset        | `stream` prints the mail to stdout instead of sending (tests)         |
| `MDW_NODE_BIN`                   | resolved     | node binary; falls back to `which node` then `/opt/homebrew/bin/node` |

### Daily-run outcome categories

Per-ticker outcomes emitted by `daily`, in the `SUMMARY_JSON` line (schema in
`livewire_scripts/daily_outcomes.py`):

| Outcome    | Meaning                                                       |
| ---------- | ------------------------------------------------------------- |
| `updated`  | Bars fetched and merged                                       |
| `no_trade` | No bars returned — the instrument didn't trade, not a failure |
| `partial`  | Target day filled, older gaps remain                          |
| `error`    | Exception / HTTP failure                                      |

Exit code is threshold-based (`resolve_exit_code`): a run fails only on systemic
failure — `error` count over `max(50, 5% of processed)`, or zero updates with any
error. `no_trade`/`partial` never fail a run.

### `robust` outcome categories

| Category  | Meaning                                                                                         |
| --------- | ----------------------------------------------------------------------------------------------- |
| `ok`      | Child exited cleanly and bronze exists; row delta is included when known.                       |
| `ok-noop` | Backfill exited cleanly with no row delta, treated as "no older history".                       |
| `skip`    | Seed skipped because bronze already exists, or backfill skipped because no seed parquet exists. |
| `fail`    | Child exited non-zero, exhausted retries, or exited zero without producing seed bronze.         |
| `timeout` | All attempts hit the hard timeout.                                                              |

### IB BarData → Bronze mapping (equity)

| IB BarData field   | Bronze column | Transform                                                      |
| ------------------ | ------------- | -------------------------------------------------------------- |
| `bar.date`         | `trade_date`  | `str(bar.date)`                                                |
| (from ticker)      | `symbol_id`   | Read existing parquet ID or derive stable ID                   |
| `bar.open`         | `open`        | Already float                                                  |
| `bar.high`         | `high`        | Already float                                                  |
| `bar.low`          | `low`         | Already float                                                  |
| `bar.close`        | `close`       | Already float                                                  |
| `bar.close`        | `adj_close`   | Same value                                                     |
| `bar.volume`       | `volume`      | `int(bar.volume)`                                              |
| provider           | `source`      | Row-level `ib`, `massive`, `nasdaq`, `stooq`, or `legacy`      |
| normalization gate | `price_basis` | Canonical `raw`; unresolved legacy/fallback rows use `unknown` |

### IB BarData → Futures Bronze mapping

| IB BarData field        | Bronze column   | Transform                                          |
| ----------------------- | --------------- | -------------------------------------------------- |
| `bar.date`              | `trade_date`    | `str(bar.date)`                                    |
| (from composite ticker) | `contract_id`   | Stable hash of composite ticker (e.g. `ES_202506`) |
| (from composite ticker) | `root_symbol`   | Parsed from `ticker.rsplit("_", 1)[0]`             |
| (from composite ticker) | `expiry_date`   | `YYYY-MM-01` derived from expiry code              |
| `bar.open`              | `open`          | Already float                                      |
| `bar.high`              | `high`          | Already float                                      |
| `bar.low`               | `low`           | Already float                                      |
| `bar.close`             | `close`         | Already float                                      |
| `bar.close`             | `settlement`    | Same value (IB doesn't provide settlement)         |
| `bar.volume`            | `volume`        | `int(bar.volume)`                                  |
| (default)               | `open_interest` | `0` (IB BarData doesn't include OI)                |

---

## 8. DuckDB analytical catalog

```bash
source ~/market-warehouse/.venv/bin/activate
python scripts/livewire_store.py duckdb views          # what the catalog exposes
python scripts/livewire_store.py duckdb build          # rebuild + publish the coverage table; also snapshots it to <lake>/catalog/analytics.duckdb for lake-bound readers
python scripts/livewire_store.py duckdb freshness      # per-view staleness buckets
python scripts/livewire_store.py duckdb lag            # silver trailing or missing vs bronze
python scripts/livewire_store.py duckdb stale --days 30
python scripts/livewire_store.py duckdb bars --symbols NVDA HON      # direct-path read
python scripts/livewire_store.py duckdb sql "SELECT ... FROM bronze_equity_1d"
```

- Views are registered **on demand**, never eagerly; `duckdb sql` registers only
  the views its query text names.
- Symbol-scoped reads bypass views entirely — `duckdb bars` constructs
  `symbol=<TICKER>/<tf>.parquet` paths directly.
- Coverage is **daily-only**.
- Energy (EIA) is `bronze_energy_<tf>`: one view per timeframe across all datasets, filter on `product`/`dataset`; a column another dataset lacks reads NULL. Not in the coverage table.
- `build` publishes by writing a staging database and `os.replace()`-ing it into
  place; concurrent `read_only` readers are fine.

---

## 9. Releases & scheduling

### Release artifacts

`scripts/livewire_ops.py release` builds the merged `origin/main` commit into
`<warehouse>/releases/<sha>/` (a `git archive` export plus its own
`uv sync --frozen --no-dev` virtualenv, then `chmod -R a-w`) and atomically
repoints `<warehouse>/current` at it.

```bash
python scripts/livewire_ops.py release promote            # build+serve origin/main
python scripts/livewire_ops.py release promote --dry-run  # decide without building
python scripts/livewire_ops.py release list               # `*` marks what is served
python scripts/livewire_ops.py release rollback           # serve the previous one
python scripts/livewire_ops.py release gc --keep 3       # preview old releases; no deletion
```

- **`git checkout main && git pull` before promoting anything that changes the
  promoter** — `promote` exports `origin/main` but runs the checkout's own builder.
- **Never `rm -rf` the release `current` points at.** Recover a dangling `current`
  with `release rollback`, then `promote`.
- `--allow-unverified` bypasses the CI gate; needed exactly once, to bootstrap the
  first release from a SHA predating the push trigger.
- `promote` runs `npm ci --omit=dev` between `build_venv` and `freeze`.
- Promotion previews old release candidates but never deletes them. A job already
  running from an older physical release may still need its virtualenv and code.
- Release deletion is a separate maintenance action. Before the first rollout
  of this policy, pause scheduled launchers and allow old-code jobs to finish:
  their old housekeeping tail can still prune releases. For later GC, keep new
  launches paused, verify every old-release job and child process has exited,
  review the `gc --keep 3` candidate list, then use
  `gc --keep 3 --apply --maintenance-window` only with the required operator authorization. Resume
  launchers afterwards. `--maintenance-window` is the operator's assertion of
  quiescence; it does not scan processes or prevent a new manual launch. A
  process snapshot without paused launchers is insufficient.

### launchd install

```bash
# launchd does not create missing parents for StandardOutPath/StandardErrorPath;
# every job logs under <warehouse>/logs/launchd/, so make it first.
mkdir -p ~/market-warehouse/logs/launchd
# The five warehouse jobs run the immutable release, so they take the WAREHOUSE path.
# The promoter is the one job that reads the repo — it is what builds the release.
WAREHOUSE=~/market-warehouse
for L in daily-update daily-update-watchdog intraday-catchup coverage digest; do
  sed "s|/path/to/warehouse|$WAREHOUSE|g" "launchd/com.livewire.$L.plist.example" \
    > ~/Library/LaunchAgents/com.livewire.$L.plist
done
# release-promote and universe-refresh both read the repo: one builds the
# release, the other writes presets/ (which a frozen release forbids).
for L in release-promote universe-refresh; do
  sed -e "s|/path/to/repo|$(pwd)|g" -e "s|/path/to/warehouse|$WAREHOUSE|g" \
    "launchd/com.livewire.$L.plist.example" > ~/Library/LaunchAgents/com.livewire.$L.plist
done
for L in daily-update daily-update-watchdog intraday-catchup coverage digest universe-refresh release-promote; do
  launchctl load ~/Library/LaunchAgents/com.livewire.$L.plist
done
```

`com.livewire.gap-scan` was retired; its plist template and its
`livewire_quality.py gap-scan` subcommand are both deleted. On any host that
installed it, run once:

```bash
launchctl unload ~/Library/LaunchAgents/com.livewire.gap-scan.plist && rm ~/Library/LaunchAgents/com.livewire.gap-scan.plist
```

All plists use `StartCalendarInterval` with Mac-local `Hour`/`Minute` (launchd has
no `TimeZone` key). On this Mac (`Asia/Hong_Kong`, UTC+8) the configured Hour
values map to the UTC targets below. See each plist's header comment for the
conversion table to other Mac timezones.

### Schedule (UTC)

| Job                                  | UTC time            | Entrypoint                                                                                      |
| ------------------------------------ | ------------------- | ----------------------------------------------------------------------------------------------- |
| `com.livewire.release-promote`       | 04:30 daily         | `livewire_ops.py release promote` (reads the repo)                                              |
| `com.livewire.daily-update`          | 05:00 daily         | `livewire_ops.py run-daily-job`                                                                 |
| `com.livewire.intraday-catchup`      | 10:00 daily         | `livewire_ops.py run-intraday-catchup-job`                                                      |
| `com.livewire.daily-update-watchdog` | 10:30 + 12:00 daily | `livewire_quality.py watchdog`                                                                  |
| `com.livewire.coverage`              | 15:05 daily         | `livewire_quality.py coverage` (waits on upstreams + session due, then runs the gap classifier) |
| `com.livewire.digest`                | 15:45 daily         | `livewire_ops.py digest --email` (waits ≤4h for today's coverage fact)                          |
| `com.livewire.universe-refresh`      | Sunday 13:00 weekly | `livewire_ingest.py universe-sync && livewire_ingest.py shepherd-universe` (reads the repo)     |

> The two lake writers are ordered by the code, not by these times: every lane
> holds `<warehouse>/locks/lake-io.lock` while it runs, `daily-update` polls for
> it every second and `intraday-catchup` every 60s. The times only set the
> arrival order. `coverage` additionally waits for both writers' runs to close
> before scanning — an open run or a not-yet-due session makes it poll (one
> `coverage waiting on …` line per 5 minutes) rather than measure a half-state.

`run-daily-job` syncs equities, futures, cmdty and fx_ib via IB, then all volatility
indices via CBOE and DXY/FX via Yahoo+Massive, in a single invocation; pass
`--asset-class <name>` to run only one IB asset class (this skips both the CBOE
volatility and fx syncs). After a successful run it spawns the weekly quality
report and runs the housekeeping retention sweep last (the `tail` lane). The
nightly digest is no longer here — it has its own 12:15 UTC job after coverage.
Coverage is **not** here.

`run-intraday-catchup-job` calls the `daily-backfill` orchestrator (equity daily +
intraday 1m/5m/30m/1h, FRED rates, CBOE volatility daily, IB volatility intraday
30m/5m with 1h derived locally from 30m). Equity intraday requires
`MASSIVE_S3_ACCESS_KEY` and `MASSIVE_S3_SECRET_KEY`; missing credentials fail the
orchestrator before any phases run, and there is no REST or IB equity-intraday
fallback. The wrapper is single-attempt; on terminal failure it pages through
`notify` (lane `intraday_catchup`), deduplicated by fingerprint for 24h.

`com.livewire.universe-refresh` runs from the **repo**, not the release:
`release.freeze()` does `chmod -R a-w` and `universe_sync` writes `presets/*.json`.

Manual invocation of the universe chain:

```bash
python scripts/livewire_ingest.py universe-sync [--dry-run] [--skip-dead]
python scripts/livewire_ingest.py shepherd-universe scan --index <INDEX> [--preset <path>]
python scripts/livewire_ingest.py shepherd-universe import-decision --manifest <path>
python scripts/livewire_ingest.py shepherd-universe verify --index <INDEX> --revision <N> [--effective-at ...] [--as-of ...]
```

### `security-master` — identity backfill from Massive reference data

Fetches `GET /v3/reference/tickers` for every ticker still carrying an
`unresolved:<ticker>` membership event and appends the resulting intervals to
`security_master/events.parquet`.

```bash
python scripts/livewire_ingest.py security-master sync [--index sp500 ndx100 djia r2k-proxy] [--dry-run]
python scripts/livewire_ingest.py security-master sync --tickers AAPL YHOO      # repair subset
```

- **Idempotent**: a ticker whose _verified_ intervals already cover every date
  its memberships need is skipped without a fetch. A membership date past the
  end of an existing interval does trigger a fetch — that is how the widening
  rule runs. A ticker that only ever derives a `candidate` row is therefore
  re-fetched on every run; only verified intervals count as covered.
- **No `list_date`**: this endpoint never returns one (measured 2026-09-15,
  `tests/fixtures/massive_reference/README.md` F1), so the `date=` probe runs
  for every ticker and `effective_from` comes from the probe date or from
  nothing (`identity_no_start`). The probe sends only `ticker` and `date`;
  adding `active=false` to it returns an empty envelope (F3).
- **Pacing**: `massive_requests_per_minute/reference` (600/min declared) before
  every request (a ticker is 2-3 requests); one 429 backs off `massive_backoff_s/reference` (60 s) and retries
  once, then counts a fetch failure. Massive documents no per-minute cap on a
  paid plan and asks callers to stay under 100 req/s, so 600/min is a tenth of
  the documented ceiling. At that pace the sleep is 0.1 s against a ~0.6 s
  round-trip, so the run is latency-bound: it moves about 24 tickers/min
  single-threaded, and raising the declared rate further changes nothing.
  Override for one run with `LW_DECLARED_MASSIVE_REQUESTS_PER_MINUTE_REFERENCE`.
- **Evidence**: every response body goes to the CAS; one `record_many` per
  chunk of 50 tickers (`FLUSH_EVERY_TICKERS`), committed before that chunk's
  identities are appended. A crash mid-run keeps every earlier chunk; if a
  commit raises, nothing from its chunk is appended and the run exits 1.
- **Ledger**: `runs` rows `job='security-master-sync'`; measurements scoped
  `all` (or `subset` under `--tickers`): `identity_tickers_requested`,
  `identity_events_appended`, `identity_candidate`, `identity_no_start`,
  `identity_conflict`, `identity_unknown_to_provider`, `identity_collisions`,
  `identity_fetch_failed` (any > 0 → exit 1). Each failure also files its own
  `identity_fetch_failed_ticker` row, scope `<ticker>:<http status>`, unit
  `first_attempt` or `after_429_retry`, so a rerun can name its targets:
  `ledger query "select scope, unit from measurements where name = 'identity_fetch_failed_ticker' and run_id = '<run>'"`.
  `identity_probe_empty` rows (scope `<ticker>:<date>`, one per `date=` probe
  that returned nothing) are the persisted record that a date was asked, so
  the next run skips a ticker whose remaining dates were all probed empty.
- **Not scheduled.** This is a manual backfill; a weekly refresh is decided
  after the first full run's numbers.

#### The mini run order

Both commands run before the next weekday 01:00Z `com.livewire.membership-sync`
— the reresolve guard fails closed if a nightly sync add lands first.

```bash
ssh macmini
source ~/market-warehouse/.venv/bin/activate
cd ~/market-warehouse/current
set -a; source ~/market-warehouse/.env; set +a

# 0. check the ledger for an in-flight run before starting. Group, never filter
#    on `ended is null`: a run emits an entry row and a terminal row, so that
#    filter returns every entry row ever written, in flight or not.
python scripts/livewire_ops.py ledger query \
  "select job, run_id, min(started) as since from runs group by job, run_id having max(ended) is null"

# 1. the full run
python scripts/livewire_ingest.py security-master sync

# 2. reresolve each index, one at a time; r2k-proxy is candidate whatever is passed
for IDX in sp500 ndx100 djia; do
  python scripts/livewire_ingest.py membership-sync reresolve --index $IDX --confidence B
done
python scripts/livewire_ingest.py membership-sync reresolve --index r2k-proxy --confidence C

# 3. the acceptance signal
python scripts/livewire_ops.py status | grep -A2 "Unresolved memberships"
# apex re-verifies its verified reading itself (its /v1/membership/indices and
# /history endpoints, apex v0.1.7 on the mini); message the apex session when
# the reresolve runs have finished.
```

Report per index, split at 2003-01-01: `membership_unresolved` before and
after, `identity_unknown_to_provider`, `identity_candidate`,
`identity_conflict`, `identity_no_start`, `membership_reresolve_conflict`,
elapsed time and the observed requests per minute. Pre-2003 events are
expected to stay unresolved in this phase — Massive's earliest delisting is
2003-09-11. A delisted record may carry no FIGI at all (YHOO carries `cik`
only), so a rename is not always collapsible: YHOO and AABA derive two
security_ids, `identity_conflict` 0.

### `membership-sync` — point-in-time index membership

Maintains the `index_membership` store: evidence-backed add/remove events per
`security_id`, replayable `as_of`. Three modes:

```bash
python scripts/livewire_ingest.py membership-sync [--index sp500 ndx100 ...] [--dry-run]   # live diff; default: all four
python scripts/livewire_ingest.py membership-sync import --index sp500 \
    --events grok_index/pit_membership/sp500/events.jsonl --source <file>...        # one-time panel import
python scripts/livewire_ingest.py membership-sync reresolve --index sp500 --confidence B   # placeholder → security_id
python scripts/livewire_ingest.py membership-sync repair-identity [--index sp500 ndx100 djia] [--apply] [--output <json>]
```

- **Live sync** fetches each index's current source — Wikipedia
  revision-bound snapshot for `sp500`/`ndx100` (same MediaWikiClient +
  `parse_constituent_table` seam `universe_client` uses, evidence committed to
  the CAS) and Slickcharts for `djia`/`r2k-proxy` (floors are fail-closed:
  `djia` under 30 parsed rows, `r2k-proxy` under 1,500 — a broken parse must
  not emit mass removes; there is deliberately no preset fallback). Resolved
  tickers become `verified` events (`candidate` for `r2k-proxy`);
  unresolvable ones stay `unresolved:<ticker>` placeholders so history is kept
  without feeding `members_effective_at`. `djia` reads
  `slickcharts.com/dowjones` because the Wikipedia article dropped its
  components table.
- **A fetch failure fails closed**: `membership_source_fetch_ok=0`, one
  `page_for_lane` page through `notify`, exit 3. Adds/removes are ledger
  events and digest lines, not pages.
- **`--dry-run`** prints the computed diff (`adds`/`removes` per index) and
  appends nothing; measurements still report `membership_source_fetch_ok` and
  the standing `membership_unresolved` backlog.
- **`import`** maps a grok `events.jsonl` panel into the store once:
  `known_at` = import time, `effective_at` = `effective_date` 00:00 UTC,
  `announced_at` = none (the panels carry none), `--source` files committed to
  the CAS as the events' `source_refs`/`source_hashes`. `event_id` is a content
  hash, so re-running the same import appends nothing.
- **`reresolve`** rewrites each current `unresolved:<ticker>` event onto the
  `security_id` the master now resolves, then appends the `rejected` revision
  of the placeholder. `--confidence` is required and takes one index per run: a
  placeholder does not record the confidence its history was imported under, so
  the operator asserts it per run; `r2k-proxy` is always `candidate`.
  `known_at = now`, so an `as_of` before the pass still sees the placeholder.
  Idempotent; an interrupted pass is completed by the retry. Run
  `security-master sync` first — a ticker with no identity stays a placeholder.
- **`repair-identity`** merges a `massive` identity into its researched
  (`wikipedia_sec_research`) twin by CIK (R1), extends a researched claim's
  narrow `[add-1d, add+1d)` window to the next non-churn `remove` (R2, capped
  and reported on collision, never forced), relabels a renamed security's
  claims to today's ticker from `presets/<index>.json` (R5; ambiguous or
  colliding claims are reported in `relabels_skipped`, never guessed), and
  rejects a same-timestamp remove+add churn pair in one index (R4) — the fix
  for the 2026-09-17 narrow-identity churn
  (`docs/superpowers/specs/2026-09-23-membership-identity-continuity-design.md`).
  A successor registrant's CIK joins its predecessor's through
  `_CIK_SUCCESSORS` (ExxonMobil Holdings 0002115436 → Exxon Mobil 0000034088).
  Dry run by default; `--apply` writes security-master rows (R1, R5, then R2) then
  membership rejections (R4) in one run; `--output` writes the JSON manifest
  (merges, conflicts, relabels, relabels_skipped, extensions, caps, rejections, dangling references,
  before/after member counts). Idempotent — event ids derive from the event
  they supersede, so a rerun appends nothing. A verified membership event
  still referencing a rejected duplicate after R1 fails the run rather than
  guessing.
- **Ledger:** `runs` rows `job='membership-repair-identity'`; measurements
  `identity_merges`, `identity_conflicts`, `identity_relabels`,
  `identity_relabels_skipped`, `identity_extensions`,
  `identity_caps`, `membership_rejections`, `identity_dangling_references`.
- **Ledger:** `runs` rows `job='membership-reresolve'` — deliberately not
  `membership-sync`, so a later OK pass cannot hide the night's FAILED
  scheduled run. Measurements `membership_reresolve_conflict` and
  `membership_unresolved`, per index.
- **Ledger:** `runs` rows `job='membership-sync'` (FAILED + exit 3 when any
  fetch fails); per-index measurements `membership_events_added`,
  `membership_events_removed`, `membership_unresolved` (standing backlog, not a
  per-run delta), `membership_source_fetch_ok` (0/1).
- **Schedule:** `com.livewire.membership-sync` — weekdays 01:00Z (09:00 HKT),
  runs `current/`, logs `logs/launchd/com.livewire.membership-sync.{stdout,stderr}.log`.
- **Status checks:** `Membership sync ran today` (weekday-gated: Sat/Sun read
  OK; a missing weekday run is UNKNOWN, a FAILED run BAD) and
  `Unresolved memberships` (latest per-index `membership_unresolved` backlog;
  any >0 → WARN, never measured → UNKNOWN).
- **Read:** `python scripts/livewire_ops.py membership --index sp500
--effective-at YYYY-MM-DD [--as-of YYYY-MM-DD]` — sorted members on stdout
  (`?<security_id>` for unresolved), count on stderr, exit 0 always.

### Log file names

| Log                  | Path                                                                      |
| -------------------- | ------------------------------------------------------------------------- |
| Daily update         | `~/market-warehouse/logs/daily_update_YYYY-MM-DD.log`                     |
| Intraday catch-up    | `~/market-warehouse/logs/intraday_catchup_YYYY-MM-DD.log` (UTC date)      |
| IB intraday backfill | `~/market-warehouse/logs/backfill_intraday_{1m,5m,30m,1h}_YYYY-MM-DD.log` |
| Coverage             | `~/market-warehouse/logs/coverage_YYYY-MM-DD.log`                         |
| Interior gaps        | `~/market-warehouse/logs/interior_gaps_YYYY-MM-DD.log`                    |
| Weekly summary       | `~/market-warehouse/logs/quality_weekly_YYYY-WW.md`                       |
| Telemetry            | `~/market-warehouse/logs/telemetry.jsonl`                                 |
| Quality audit        | `~/market-warehouse/logs/quality_audit.jsonl`                             |

---

## 10. Housekeeping

`housekeeping` prunes logs (60d) and superseded evicted silver revisions (keep 2),
and previews release candidates (keep 3) without deleting them, even with
`--apply`. It also rotates `logs/launchd/<label>.<stream>.log`: the day
after a job last wrote, the live file is renamed `…<YYYY-MM-DD>.log` by its mtime
(appended to if the dated name already exists) and tagged files are kept 14 days.
**Dry run is the default**; release GC is preview-only here in both modes.
`raw/` and `repairs/` are protected **by name**, never by an age rule.

```bash
python scripts/livewire_ops.py housekeeping                      # dry run (default)
python scripts/livewire_ops.py housekeeping --dry-run            # same, explicit
python scripts/livewire_ops.py housekeeping --apply              # delete eligible logs/evicted artifacts, not releases
python scripts/livewire_ops.py housekeeping --log-retention-days 60
python scripts/livewire_ops.py housekeeping --keep-releases 3
python scripts/livewire_ops.py housekeeping --keep-evicted 2
python scripts/livewire_ops.py housekeeping --log-dir <path> --data-lake <path>
python scripts/livewire_ops.py housekeeping --appledouble        # opt-in `._*` sweep
python scripts/livewire_ops.py housekeeping --evidence-locks     # opt-in orphan `.lock` sweep
```

The AppleDouble sweep (`--appledouble`) is opt-in and must **never** go in the
nightly job — it `rglob`s the whole exFAT volume.

`--evidence-locks` deletes orphan `.<digest>.lock` files left directly in
`raw/shepherd/sha256/` by the pre-2026-09-05 `persist_raw` (137,504 of them on
2026-09-05). It is the one sanctioned exception to the `raw/` protection, scoped
by name to `.*.lock` in that one directory — artifacts and shard subdirectories
are never touched. Opt-in for the same reason as `--appledouble`: listing that
275k-entry directory takes minutes, and `main()` plans before it deletes, so a
glob that blows the nightly 600s tail budget would delete nothing at all.

---

## 11. Testing & pre-commit hook

All new code in `clients/` and `scripts/` must have tests. Coverage is enforced at
95% (`fail_under = 95` in `pyproject.toml`, `--cov-fail-under=95` in CI) for the
source currently included by `pyproject.toml`; `clients/ib_client.py` is omitted
from the fail-under gate and covered by focused tests separately.

```bash
uv run pytest tests/ -v                                                        # Run all (matches CI)
uv run pytest tests/ -v --cov=clients --cov=scripts --cov-report=term-missing  # With coverage
uv run pytest tests/ -v -m "not integration"                                   # Unit tests only
uv run pytest tests/ -v -W error::RuntimeWarning                               # Catch leaked coroutine warnings
# Native macOS tests are now in the standalone Sift repo at ~/dev/apps/util/sift
```

### Rules for new code

1. Add tests in `tests/test_<module>.py`
2. Mock all external I/O (IB connections via `MagicMock`, file paths via `patch`)
3. Use temp parquet roots for storage tests
4. Mark DB tests with `@pytest.mark.integration`
5. Run coverage and confirm the 95% gate passes before committing
6. Run `-W error::RuntimeWarning` at least once before committing when script tests mock async runners such as `ib.ib.run(...)`
7. `pyproject.toml` enforces `fail_under = 95`; `if __name__ == "__main__"` blocks are excluded
8. `clients/ib_client.py` is excluded from the coverage fail-under gate, but focused behavior tests now live in `tests/test_ib_client.py`

### Test deps

`pytest`, `pytest-cov`, `responses` (installed in `~/market-warehouse/.venv/`)

### Pre-commit hook

A secrets scanner runs on every commit, checking staged files for API keys,
passwords, private keys, tokens, and credentials. Install with:

```bash
ln -sf ../../tools/pre-commit-secrets-scan.sh .git/hooks/pre-commit
```

Catches: AWS keys, API key/secret/password assignments, private key headers,
GitHub/Slack tokens, Google API keys, connection strings with credentials,
hardcoded IB credentials, staged `.env` files. Allowlists test files,
placeholders, comments, `os.environ` reads, and error messages to avoid false
positives. Bypass with `git commit --no-verify` if needed.
