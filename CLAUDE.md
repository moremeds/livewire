# Livewire

Local-first market data warehouse for quantitative research. The Parquet lake is
the system of record, DuckDB the query layer. Repo `livewire/`; data tree
`~/market-warehouse/` (rebranded from market-data-warehouse 2026-05-17).

This file is the rulebook and it is short on purpose. Every rule is one line and
points at the test that enforces it (`→ test:`) and/or the incident that earned
it (`→ pm:<name>` = `docs/postmortems/<name>.md`). **Incident narratives live in
`docs/postmortems/`; operator commands live in `docs/runbook.md`.** When you
learn something new here, add one post-mortem file and one line — never a
paragraph. This file doubled (497 → 1344 lines) in six weeks of `fix(...)` PRs
and the documented traps were still re-tripped; prose does not run at 03:00.

## Where things are

```
livewire/                       # git repo
├── clients/                    # client modules; clients/__init__.py is the authoritative export list
├── livewire_scripts/           # implementations behind the entrypoints (~60 modules)
├── scripts/                    # 4 entrypoints: livewire_ingest.py / livewire_quality.py / livewire_ops.py / livewire_store.py
├── presets/                    # universe definitions (sp500, ndx100-*, r2k-*, futures-*, fx-pairs, …)
├── registry/gaps.json          # the coverage denominator rows (see "The one contract")
├── livewire_node/              # nodemailer SMTP (Resend) transport for notify (tests: npm run test:alerts)
├── launchd/                    # *.plist.example templates for the 10 scheduled jobs
├── tests/                      # pytest; 95% coverage gate (clients/ib_client.py exempt)
└── docs/
    ├── postmortems/            # one file per incident: rule + what it cost + date (76 as of 2026-09-28)
    ├── runbook.md              # every operator command, flag and env var, by task
    ├── superpowers/specs/      # designs; 2026-09-02-livewire-ledger-design.md is current
    └── audits/                 # dated read-only findings

~/market-warehouse/             # data tree (scripts/setup_market_warehouse.sh)
├── data-lake/                 # local dir; bronze*, silver, repairs, quarantine, gold, security_master,
│   │                           #   index_membership, catalog are symlinks onto /Volumes/DATA_LAKE (exFAT;
│   │                           #   a cold cache is the normal morning state); ledger, raw, cursors stay local
│   ├── bronze/asset_class=<equity|futures|rates|volatility|fx|fx_ib|cmdty|corporate_action>/symbol=<S>/{1d,1m,5m,30m,1h}.parquet
│   ├── bronze/asset_class=energy/product=<p>/dataset=<d>/<month|year|vintage>/<tf>.parquet   # EIA, not symbol-keyed; zips in raw/eia/bulk/
│   ├── bronze/asset_class=option/underlying=<SPX|VIX|NDX|RUT>/date=<D>/{contracts,snap_<HHMM>}.parquet   # Futu OpenD chains, append-only
│   ├── bronze-delisted/        # archived symbols; NOT authoritative for the denominator
│   ├── silver/                 # adjusted daily + factor intervals; revisions/current.json is the commit record
│   ├── raw/massive/…           # provider flat files; below the rolling GET floor they can never be refetched
│   ├── raw/shepherd/           # source-evidence CAS (local only — diagnostics root at `data_lake_dir()`)
│   ├── catalog/analytics.duckdb  # read-only DuckDB snapshot published after each `duckdb build` (apex reads it)
│   ├── repairs/                # triage verdicts, unresolved ledger, rollback backups — protected by name
│   └── quarantine/<stamp>/     # corrupt per-symbol parquet moved aside by the publisher
├── releases/<sha>/ + current   # immutable release artifacts; scheduled jobs run `current`
├── cursors/  logs/  .env       # resume state, job logs, credentials (a release carries no .env)
└── .venv/                      # runtime venv for launchd jobs (dev and CI use `uv run`)
```

**Two hosts.** Production is the Mac mini (`ssh macmini`, user `moremeds`): IB
Gateway, launchd jobs, the real lake and logs live there. Development happens on
the MacBook, whose lake is a different, partial copy. A fact about production is
verified on the mini or it is not verified.

## Architecture in six lines

- Bronze = normalized provider rows at raw prices, per-ticker parquet published `temp → validate → os.replace()`, serialized per path with `fcntl.flock` (`clients/parquet_io.py`).
- Silver = fully back-adjusted daily bars + factor intervals, derived from bronze equity and the corporate-action store — both Massive-backed. Bronze is read-only to it; IB is never an input.
- DuckDB reads parquet in place; its only durable artifact is a small coverage table. It is never a second store.
- Providers: equity daily Massive by default (`--source ib` forces IB; a down Gateway then falls back to Massive); equity intraday Massive flat files only; futures/cmdty daily and volatility intraday IB (futures contracts are selected by IB delivery month per root, `clients/ingestion_common.py`; a newly selected contract is full-history seeded first); CBOE vol indices CBOE API; rates FRED; fx/DXY Yahoo (+ Massive intraday); `fx_ib` = six DXY legs as IB IDEALPRO MIDPOINT daily, kept apart from Yahoo's `fx` for argon's gold factor; energy EIA API + bulk files (`asset_class=energy/product=<p>/dataset=<d>/…`, not symbol-keyed: graded by `status` freshness checks, not the coverage denominator); index option chains Futu OpenD (`asset_class=option`, `127.0.0.1:11111`, no session → exit 86; graded by `status` "Futu option snapshots", not the denominator).
- Nine launchd jobs on the mini: membership-sync 01:00Z weekdays → daily-update 05:00Z → intraday-catchup 10:00Z → watchdog 10:30Z and 12:00Z → coverage 15:05Z (waits on upstream runs + session_due_at, ≤6h; no timeout) → digest 15:45Z (waits ≤4h for the coverage fact) → release-promote; ib-evening 17:20 New York (cmdty + fx_ib same-day bars for argon; 05:00Z is their catch-up); universe-refresh weekly, from the repo. A tenth, futu-options (every 10 min in RTH), runs only where Futu OpenD is logged in — not yet the mini.
- Apex is the consumer: its `apex-signal-server` API runs on the mini in colima (`localhost:8322`, `/health` reports the Silver revision it has applied) and reads the lake read-only — bronze, pinned Silver, PIT membership, corporate actions. Its adapter must pin one committed Silver manifest and resolve only its immutable artifact references; it must fail closed for a missing or corrupt reference. The producer-to-adapter boundary is in `docs/plans/2026-09-08-silver-atomic-publication.md`.

## The one contract

**"Expected" is defined once, off-disk. Everything else is a comparison against it.**

```
expected = registry/gaps.json × presets/*.json × trading calendar × timeframe × asset class
gap      = expected − actual
```

- The denominator never comes from globbing the lake; a symbol that never landed must be countable as missing. `coverage_report.py` used to glob, so BF.B and BK (both S&P 500 members, no parquet) were structurally invisible. → test: `tests/test_gap_engine.py` · pm:2026-09-01-gap-engine-disk-glob-denominator
- Every job writes its facts to the ledger (`<lake>/ledger/`) and every reader reads the ledger, never a log. → test: `tests/test_status.py` · spec `2026-09-02-livewire-ledger-design.md` §3
- A run opens through `ledger.open_run`, which closes its own job's still-open predecessors on this host as `ABANDONED` (carrying their `started`, so a real terminal row still wins on `max(ended)`): a dead process cannot write its own close row, and no reader may be asked to infer "no close row and no process". Entrypoints catch `BaseException` around the body, because Ctrl-C is not an `Exception`. → test: `tests/test_ledger.py::test_open_run_closes_a_predecessor_that_never_wrote_its_own_terminal_row`, `::test_a_late_real_close_row_outranks_the_abandoned_one` · pm:2026-09-16-interrupted-runs-never-closed
- A failure measurement names its subject, not just its count: `identity_fetch_failed` told the operator to rerun without saying what, so the only recovery was the whole universe. Each failure files `identity_fetch_failed_ticker`, scope `<ticker>:<http status>`. → test: `tests/test_security_master_sync.py::test_a_fetch_failure_names_the_ticker_and_its_http_status` · pm:2026-09-16-fetch-failures-had-no-subject
- A second detector is forbidden. New gap type = one registry row + one test; a row without a `test` is rejected by `load_registry`. Ten detector scripts (4,810 lines) preceded this rule. → test: `tests/test_gap_registry_contract.py`, `tests/test_gap_registry.py` · spec §1
- Gap classes emitted: `G3` nothing on disk, `G1` newest sessions missing, `G14` instrument left the tape. `G14` is exculpatory-only and fails closed three ways; a symbol absent from every session of the window is not a terminus. `G2`/`G13` are named and deliberately not emitted. → test: `tests/test_terminus.py`, `tests/test_gap_engine.py::test_interior_and_head_gaps_are_no_longer_emitted` · pm:2026-09-01-g14-terminus-fails-closed, pm:2026-09-01-g2-g13-not-emitted
- Tier follows the repair **source**, not severity: inside the Massive window a repair is unattended (A); below it only 2FA-gated IB can serve, so it is a decision (B). `heal_by_days` is `None` for sources with no rolling window. The Tier B queue depth is the measurement that decides whether an agent lane is worth building. → pm:2026-09-01-tier-follows-repair-source
- "No bar" and "no trade" are indistinguishable inside bar files. The only tie-breaker is the day's raw traded set (`_symbols.parquet`); when it is absent the answer is UNKNOWN, never "missing". (2026-08-28: the raw partition was not yet published at 11:00Z, the denominator fell back to the disk glob, and 14,795 symbols were reported missing at 1h — all false, and it triggered a whole-market republish.) → pm:2026-08-17-interior-gap-scan-measures-liquidity
- The denominator is XNYS-only (known blind spot); presets overlap and are deduplicated; a row resolving to no symbols fails the run; futures expiry is judged against the scan window, not `as_of`. → test: `tests/test_gap_registry.py`, `tests/test_gap_engine.py` · pm:2026-09-01-xnys-only-denominator, pm:2026-08-17-preset-overlap-duplicate-denominator, pm:2026-09-01-registry-row-resolving-to-no-symbols, pm:2026-09-01-futures-expiry-vs-scan-window (last one prose-only)
- The unresolved ledger (`<lake>/repairs/unresolved.json`) records permanently unsourceable `(symbol, session)` pairs with a reason so nothing is re-litigated nightly. → pm:2026-09-01-unresolved-ledger-key
- Phase 1 is read-only: the scan writes two artifacts and mutates nothing; the Tier A manifest is not yet fed to `shepherd_repair`. Nothing outside livewire cron ever writes the lake; an agent produces evidence and queue entries, never rows. `shepherd_repair` requires `source_evidence` (a `HashedRef`). → spec §9
- An agent repair that does write the lake goes through an entrypoint that emits `runs` + `measurements`, or it did not happen: 39 dividend rows were superseded by hand with no ledger row, invisible to `status`/digest, and one provider-scoped reconcile from being reverted unseen (a non-`massive` active head is now the current answer). → test: `tests/test_corporate_action_store.py::test_full_reconcile_after_conversion_leaves_the_eod_fx_row_active` · pm:2026-09-13-corporate-actions-mutated-outside-the-ledger
- Silver publishes the longest silver-grade suffix of each symbol. Short and right beats long and wrong; a window that would start _later_ than the served revision is withheld. Holes are meant to ship as `INCOMPLETE_HISTORY` + `known_holes[]` (spec §7 — **designed, not yet implemented**; today silver still trims). → test: `tests/test_rebuild_silver.py` · pm:2026-07-18-window-regressions-withheld
- Every operating constant is one `DECLARED` key in `clients/constants.py`, emitted as `measurements(source='declared')` each run and compared against the 14-day p95 of `source='measured'`; a >2x drift is a `status` WARN. Override for one run with `LW_DECLARED_<KEY>`. → test: `tests/test_constants.py`, `tests/test_status.py`
- IB is a gate, never a source, for basis reconstruction: publish only what a post-last-split IB window confirms (`resolve-yahoo-basis --apply` requires `--ib-verify`). → pm:2026-07-18-unknown-price-basis-population
- A PIT action receipt (v2) proves each event's head at as-of against the latest verified page — id + payload hash, or a split's date + ratio (Massive re-ids splits) — and never copies the store's live `status`, which `reconcile` rewrites in place: v1 demanded provenance on July rows that can never get it (43/458 sp500) and stopped replaying when AXON was revised two hours after publish. A v1 receipt is refused, not replayed; a v1 *current* revision is integrity-checked and superseded. The action store is append-only — no superseded row is ever rewritten. → test: `tests/test_pit_silver_revision.py::test_a_legacy_current_revision_is_superseded_after_an_integrity_check`, `tests/test_shepherd_actions.py::test_a_provider_revision_after_as_of_does_not_change_the_replay` · pm:2026-09-23-pit-action-receipt-proved-lineage-not-the-answer
- An index membership resolves through the security master or not at all: `security-master sync` fetches Massive identities and `membership-sync reresolve` rewrites each placeholder onto its `security_id` — resolved event first, rejection second (restart-safe), and the replay guard is filtered to the status it would append, because PIT Silver replays verified events only. Massive never returns `list_date`, so `effective_from` comes from the `date=` probe or nothing, and a FIGI-less `candidate` is re-fetched every run. → test: `tests/test_membership_sync.py::test_an_interrupted_pass_is_completed_by_the_retry_with_no_duplicate`, `::test_a_candidate_add_then_a_remove_at_confidence_b_fails_closed`
- A researched identity's narrow `[add-1d, add+1d)` window does not cover `now`, so the live diff must compare tickers, not ids — comparing ids churned 523 sp500 rows on 2026-09-17, one `security_id` per company restored by `membership-sync repair-identity` (R1 CIK merge and R1b re-point of the duplicate's history, R2 window extension to the cross-index membership cover, R4 churn rejection). → test: `tests/test_membership_repair_identity.py`, `tests/test_membership_sync.py::test_sync_appends_one_add_and_one_remove` · spec `2026-09-23-membership-identity-continuity-design.md` · pm:2026-09-23-narrow-identity-window-churned-membership
- A renamed security's identity carries today's ticker, the one bronze is keyed by (R5; PKI/TMK/BHGE hold no bronze and SBC's is another company); the latest claim never decides it, because Massive's rename-day probes return the old ticker. A successor registrant joins its predecessor's CIK only through a `_CIK_SUCCESSORS` entry that cites the filing (XOM, 8-K12B 2026-07-01). → test: `tests/test_membership_repair_identity.py::test_r5_a_renamed_security_carries_todays_ticker_not_the_rename_day_probe`, `::test_a_successor_registrant_cik_is_one_security_with_its_predecessor` · pm:2026-09-26-identity-carried-the-pre-rename-ticker

## Hard rules

### IB

- Intraday backfill also excludes the current UTC day: an append-only catch-up cannot correct a still-open VIX bar. → test: `tests/test_backfill_intraday.py::TestQualityHookIntegration::test_catchup_never_persists_the_utc_run_day` · pm:2026-12-14-ib-intraday-unfinished-bars

- Connect to `127.0.0.1:4001` only. The LAN IP is TCP-open and the API silently times out after ~4 min; a "hanging" IB run is almost always this. → pm:2026-07-18-ib-gateway-lan-ip-silent-timeout
- Gateway pinned 10.50, live mode, 2FA approved by hand on every login. Livewire never restarts, retries, or manages the Gateway; a connection failure is 2FA/maintenance/session conflict, not a bug to recover. → test: `tests/test_run_ib_fetch_robust.py::test_gateway_unavailable_is_typed_and_never_retried`
- IB is not a single point of failure. Unreachable Gateway → exit 86 → lane **skipped**, run DEGRADED (not failed, no page, no retry). Eligibility is membership of the IB phase set, not the exit code. → test: `tests/test_run_daily_update_job.py::test_gateway_down_is_degraded_not_failed`, `tests/test_status.py::test_an_ib_phase_at_86_reads_degraded_not_failed` · pm:2026-07-22-ib-not-a-single-point-of-failure, pm:2026-08-08-ib-down-must-not-fail-the-run
- A preflight belongs to the phase that needs IB, never to the orchestrator: an orchestrator-level preflight lost Friday 2026-08-07 warehouse-wide (equity 0/13311, rates 0/4). → pm:2026-08-08-ib-down-must-not-fail-the-run
- Equity daily falls back to Massive on a down Gateway; futures/cmdty have no fallback and stay degraded — a manufactured success is worse than a gap. → test: `tests/test_run_daily_update_job.py::test_futures_and_cmdty_get_no_fallback`
- `IB_EARLIEST_DATE` is IB's floor, never an instrument's inception; `expected_start` has no default. → test: `tests/test_quality_detector.py::test_range_shortfall_no_head_ts_uses_expected_diff_only` · pm:2026-07-27-ib-earliest-date-false-range-shortfall
- A seed or backfill never stores a bar dated on or after its own UTC run date: IB returns the session still trading, and the daily lane never refetches a date it holds (COIL ×14 + CT_202612 on 2026-09-23 at 1–4% volume for eight days). `historical` is a ledger run. → test: `tests/test_fetch_ib_historical.py::test_a_bar_for_the_session_still_trading_is_never_stored` · pm:2026-10-01-seed-stored-the-session-still-trading
- A seed's yearly "1 Y" windows overlap (`WINDOW_STEP`, now 182 days — next line) and the newest window's copy of a date wins: IB drops the session at a window edge, so windows that only touched lost 9 sessions per symbol over 16 years (EURUSD/XAUUSD 2024-10-15). Other IB-seeded classes are unmeasured. A seed replaces the whole file, so a clean seed replaces the old `meta.json` (8 fx_ib sidecars kept the broken seed's gaps). → test: `tests/test_fetch_ib_historical.py::TestComputeDateWindows::test_consecutive_windows_overlap_so_no_seam_session_is_lost`, `::TestFetchTicker::test_a_clean_reseed_replaces_the_previous_seeds_sidecar` · pm:2026-10-14-seed-windows-lost-the-seam-session
- A historical request that timed out raises, never reads as no data: ib_async answers a timeout with `[]`, and a seed replaced 9 futures files with the windows that answered (CL_202608 −670 sessions; restored from backup). Seed windows step 182 days to past the head, because IB leaves ~4 sessions out ~260 days before an expired futures window's end; intraday chunks step shorter than their request (VIX 5m lost every Wednesday). → test: `tests/test_ib_client.py::TestHistoricalDataTimeout`, `tests/test_fetch_ib_historical.py::TestComputeDateWindows::test_every_date_sits_in_two_windows_whose_ends_are_far_apart`, `::TestComputeIntradayChunks::test_consecutive_chunks_overlap` · pm:2026-10-15-seed-published-timed-out-windows
- A catch-up reaches back to the newest bar it holds (`intraday-backfill --from-latest`, capped by `intraday_catchup_max_days`): a fixed `--days 7` lost 2026-08-21..26 in 13 volatility 5m series to a nine-day Gateway outage, unseen for seven weeks because no registry row covered volatility intraday (now `g1-g3-volatility-5m`/`-30m`, Tier B via IB). → test: `tests/test_backfill_intraday.py::TestCatchupLookbackDays`, `tests/test_sync_runner.py::test_the_volatility_intraday_catchup_reaches_back_to_the_newest_bar` · pm:2026-10-15-volatility-intraday-catchup-window
- `fetch_batch` maps a raised fetch to the exception, never to `[]` — otherwise a total outage reads as `no_trade`, `errors=0`, exit 0. → test: `tests/test_daily_update.py::TestFetchBatch::test_handles_error`, `::test_no_bars_is_still_an_empty_list`

### Providers — floors roll; re-measure before trusting a number

- Nasdaq can return null data or N/A volume. Continue the fallback chain without fabricating volume. → test: `tests/test_daily_bar_fallback.py::TestGetDailyBar::test_unavailable_nasdaq_data_and_volume_continue_to_stooq` · pm:2026-12-14-nasdaq-unavailable-volume

- Massive equity daily aggregate labels use the UTC date; stage and replay both reject a date outside its day partition. Intraday timestamps remain instants. → test: `tests/test_massive_time.py`, `tests/test_massive_daily_flatfile_store.py` · pm:2026-12-14-massive-daily-session-label

- Massive flat-file GET floor is a rolling 5 years (2021-07-28 on 2026-07-29); LIST advertises 2003 and lies. Probe entitlement with GET, never LIST. Never delete raw partitions. The floor is derived from the scan date, never hardcoded. → test: `tests/test_housekeeping.py::test_apply_deletes_only_the_unprotected` · pm:2026-07-29-flatfile-get-floor-list-lies, pm:2026-07-29-massive-floor-derived-from-scan-date
- Massive REST FX: 2-year floor, 5 req/min with no `Retry-After` — pace preemptively. That 5/min is FX-scoped; every rate-limit number in this repo carries a scope. DXY exists only on Yahoo; Yahoo owns `asset_class=fx`; intraday fx files are merged, never replaced. → pm:2026-07-27-fx-dxy-provider-floors
- A rate constant is the provider's published limit for _that_ plan and endpoint, or it is measured — never the only number already lying around: the FX free tier's 5/min was seeded onto paid `/reference` and paced the identity backfill at 12 s/request, 40+ hours of pure sleep (Massive paid is uncapped, advised < 100 req/s; declared 600/min, latency-bound at ~24 tickers/min). → test: `tests/test_constants.py::test_the_reference_endpoint_rate_limit_is_scoped_like_the_fx_one` · pm:2026-09-16-reference-rate-inherited-the-free-fx-tier
- A stale non-equity symbol is a claim about the provider, not about livewire: query that symbol's own last observation upstream before touching a lane. CBOE retired `VIXTLT` after 2026-07-30 and livewire held every one of its 2,150 rows, yet coverage mailed a failure nightly for five weeks. → pm:2026-09-07-retired-cboe-index-alerted-forever
- FRED answers a good request with a 502 or a read timeout now and then: the client retries 5xx/timeouts (`fred_retry_attempts`), never a 4xx, and one series' failure never skips the rest — a still-unfetched series fails the phase, so an outage never reads as `inserted 0`, exit 0. Rates ride **only** on intraday-catchup phase 2; there is no rates lane in daily-update. → test: `tests/test_fred_client.py::test_a_502_is_retried_and_the_next_attempt_is_used`, `tests/test_fetch_fred_rates.py::test_a_total_outage_is_a_failure_not_an_empty_success` · pm:2026-09-14-fred-502-aborted-remaining-series
- Retry transient HTTP failures only through `clients/http_retry.py`, never retry 4xx. A CBOE chart failure still tries the official CSV, appending after the locked file's last date; any unfetched symbol fails the phase, including on 4xx. → test: `tests/test_fetch_cboe_volatility.py::TestMainExitCode`, `tests/test_http_retry.py` · pm:2026-09-16-cboe-could-not-fail, pm:2026-12-14-cboe-chart-failure-skipped-official-csv
- Futu 1m is prepended to an equity 1m file only before its first Massive session, only when that session is at or before the oldest raw Massive partition, only from the day the current ticker took effect per Massive's ticker-change events (Futu is security-keyed: BTBT got 2.5 months of DNJR on the first apply, 2026-10-27), append-only with the derived timeframes written before 1m so a retry completes them, and only after Futu matches Massive on the file's first ~90 days (close within 1 cent on >=98% of bars) and its pre-floor daily returns move with bronze 1d where 1d has those days. A `flatfile-ingest backfill` keeps bars older than its scope, so a rebuild from raw never drops what raw cannot rebuild. → test: `tests/test_futu_1m_history.py`, `tests/test_flatfile_publisher.py::test_a_backfill_replaces_the_days_in_scope_and_keeps_the_history_older_than_raw`
- `/v2/aggs` is entitled ~5 years, so older breaks are `inconclusive` forever; the triage verdict store (`repairs/triage/current.json`) is durable and never deleted to "force a re-triage". → pm:2026-07-17-triage-aggs-entitlement-floor
- ~90% of equity bronze is `price_basis='unknown'`; a new split against that population quarantines the symbol. Standing threat, not hypothetical. → test: `tests/test_adjustment_engine.py::test_unknown_split_affected_row_blocks_factor_construction` · pm:2026-07-18-unknown-price-basis-population
- `constants.declared("flatfile_min_publish_ratio")` (0.9) is the only thing between "raw file held 12,000 symbols, published 40" and exit 0. → test: `tests/test_ingest_flatfiles.py::TestVerifyPublishCoverage::test_lw_declared_flatfile_min_publish_ratio_overrides_the_floor` · pm:2026-07-22-flatfile-min-publish-ratio

### Scheduled jobs

- The warehouse plists point at `<warehouse>/current`, never a checkout or worktree — no `.env` there, so every credential resolves to nothing, including the alert that would report it. `universe-refresh` is the one exception (it writes `presets/`, and the release is `chmod -R a-w`); launchd starts it cold, so `livewire_ingest.py` loads the scheduled env for `universe-sync`/`shepherd-universe` itself — without it the dead-ticker check skipped silently and the denominator only ever grew. → test: `tests/test_launchd_templates.py::test_the_scheduled_jobs_run_the_release_not_a_checkout`, `::test_no_other_template_reads_the_repo` (all ten templates; a new template with no entry fails), `tests/test_livewire_entrypoints.py::test_ingest_universe_refresh_commands_load_scheduled_env` · pm:2026-07-27-launchd-pointed-at-worktree-no-env, pm:2026-09-01-universe-refresh-runs-from-repo
- A scheduled command is verified with the argv its plist actually produces, and a repair the lake needs nightly is called by a lane: `membership-sync` died every weekday on `unrecognized arguments: ndx100 djia` (`--index` was `action="append"`), `convert-dividend-currency` was wired to nothing (~30 Silver symbols failed on currency mismatch), and "Foreign-currency dividends" graded Sunday's manual row as today's OK. → test: `tests/test_livewire_entrypoints.py::test_the_scheduled_membership_sync_argv_parses_and_covers_every_index`, `tests/test_sync_corporate_actions.py::test_the_lane_converts_foreign_currency_dividends_and_emits_its_measurements`, `tests/test_status.py::test_foreign_currency_dividends_without_a_measurement_today_is_unknown` A repair called by a lane is measured at the lane's scope: a `--tickers` pass files `scope='subset'`, and per-symbol work hoisted out of the loop stays out (the conversion read the whole `security_master` log once per symbol). → test: `tests/test_status.py::test_foreign_currency_dividends_ignores_a_targeted_repairs_subset_row`, `tests/test_sync_corporate_actions.py::test_a_resumed_pass_finishes_its_tail_then_opens_a_new_cycle` · pm:2026-09-14-membership-sync-argv-and-unwired-dividend-fx
- `promote` exports `origin/main` but runs the checkout's own builder: `git checkout main && git pull` before promoting anything that touches the promoter. Never `rm -rf` the release `current` points at; recover with `release rollback` then `promote`. → pm:2026-07-29-promote-runs-checkout-builder, pm:2026-07-29-rm-rf-release-current-dangling
- Releases are `git archive` exports (a `git worktree` export keeps a `.git` tether to the checkout) with their own frozen venv. `promote` gates on a completed CI run for that exact SHA — `ci.yml` runs on push to main because a squash merge is a commit no PR run covered; `--allow-unverified` was for bootstrap only. Flipping `current` mid-run is safe (`os.getcwd()` is physical). The lake is deliberately **not** isolated per release: dev and prod share one `fcntl.flock` domain, and containerizing would split it.
- A release carries no `.env` and no `node_modules`; `promote` runs `npm ci --omit=dev` before `freeze`. → test: `tests/test_release.py` · pm:2026-07-29-release-missing-node-modules
- Lane budgets are per lane (`LANE_BUDGET_S`), not a total: a lane over budget is killed by process group, recorded `outcome='timeout'`, and **the next lane starts normally**. → test: `tests/test_run_daily_update_job.py::TestPerLaneBudgets` · pm:2026-07-28-daily-job-deadline-is-a-total
- Lane order is no-fallback-first (futures → cmdty → fx_ib → CBOE → FX → corporate-actions → equity → silver): the IB-only lanes take minutes and cannot be back-sourced, so they never queue behind a 3–8h Massive lane. → test: `::test_main_runs_the_no_fallback_lanes_before_the_expensive_ones`
- Lock only the contested boundary: Bronze writers take per-symbol locks, Silver briefly excludes equity/action writers while copying inputs, and its publisher serializes the revision pointer. No runner-wide lake lock controls independent lanes. → test: `tests/test_parquet_io.py`, `tests/test_silver_atomic_publication.py`
- The lane list is declared once (`clients.constants.LANE_ORDER`, `IB_ONLY_LANES`); the job runs it and `status` generates its CHECK SQL from it, so a new lane cannot be run but ungraded. → test: `tests/test_status.py::test_adding_a_lane_makes_it_appear_in_the_lanes_terminal_check`, `tests/test_constants.py::test_declared_lane_budgets_cover_exactly_the_lane_set`
- The lane runner never runs the alert: `_page_failure` takes no runner parameter; `send_failure_alert` binds `subprocess.run` late. → test: `TestTheLaneRunnerNeverRunsTheAlert` · pm:2026-08-02-lane-runner-ran-the-alert
- Every lane pages, the timeout branch included; `_run_scheduled_lane` is the single shared lane body (no private copies). → test: `tests/test_run_daily_update_job.py::test_terminal_failure_*` · pm:2026-07-28-lane-alert-paths-missing
- The corporate-actions lane always resumes (`--resume` is unconditional on the scheduled command, Sunday included): an incompatible or complete cursor starts a fresh pass instead of raising, and a resumed tail that finishes opens one new cycle in the same invocation. Without it three nights (2026-09-03/04/05) each restarted at symbol 1 and the tail of the ~13.3K universe was never reached. → test: `tests/test_sync_corporate_actions.py::test_a_resumed_pass_finishes_its_tail_then_opens_a_new_cycle`, `tests/test_corporate_action_cursor.py::TestResumeNeverFailsTheLane` · pm:2026-09-05-corporate-actions-restarted-from-symbol-one
- corporate-actions fails on a rate (`FAILURE_RATE_TOLERANCE` 5%), never on one symbol; Silver is gated on its own two inputs only, and only on `outcome='failed'` — a timeout (124) or a down Gateway (86) is slow data, not wrong data. → guard: `livewire_scripts/sync_corporate_actions.py` · test: `tests/test_run_daily_update_job.py::TestTheSilverGateOnlyBlocksOnFailure` · pm:2026-08-02-corporate-actions-failed-on-one-symbol, pm:2026-09-06-intraday-and-daily-shared-the-lake
- `no_trade` never makes a run look failed — not in `resolve_exit_code`, not in the watchdog (`updated == 0 and errors`). → test: `tests/test_daily_outcomes.py::test_no_trade_and_partial_never_fail` · pm:2026-07-26-no-trade-paged-quiet-weekends
- A corrupt per-symbol parquet is quarantined by the publisher and counted **missing** by every reader. Both fail, in opposite directions; neither aborts. A read-only detector must not repair. Fixing only the publisher (2026-07-14) let the same file class abort `coverage` **9 times**, through 2026-09-01. → test: `tests/test_flatfile_publisher.py::test_corrupt_1m_parquet_quarantines_the_symbol_and_run_continues`, `tests/test_coverage_report.py::TestComputeCoverage::test_one_corrupt_parquet_does_not_kill_the_whole_scan` · pm:2026-07-14-corrupt-parquet-aborted-publish, pm:2026-09-01-coverage-aborted-on-corrupt-parquet
- `gap_engine.actual_sessions` is the fourth reader of the same file class: an unreadable parquet is an empty set, so the series reads `G3` and enters the queue — raising it degraded the whole gap scan to one `scan: FAILED` line while the rest of coverage looked healthy. → test: `tests/test_gap_engine.py::test_one_corrupt_parquet_is_counted_missing_and_does_not_kill_the_scan` · pm:2026-09-07-gap-engine-aborted-on-a-corrupt-parquet
- `duckdb build` aborts on unreadable sources and preserves the previous catalog; only a genuine no-files match is optional. Skipping corrupt RJF published `bronze_equity_1d: 0` with exit 0. Status grades missing expected views BAD. → test: `tests/test_duckdb_catalog.py::test_build_coverage_rejects_corrupt_parquet_without_publishing`, `tests/test_status.py::test_one_missing_catalog_view_cannot_be_hidden_by_current_other_views` · pm:2026-09-08-partial-catalog-reported-success
- Coverage has its own job with **no timeout**: every guessed budget (600s, then 1800s) expired against a cold exFAT glob (one run ranges 1400–2860s), and a blown budget is silence, not an error — coverage was dead 2026-07-07 → 08-03 unnoticed. Never wrap a lake scan in a guessed constant. → pm:2026-08-02-coverage-budget-expired-silently
- coverage/weekly/digest run once, after Silver. The watchdog pages only on `BAD`; a run still in flight at 10:30Z is `WARN` (lane budgets sum to 9h, so completion is no longer guaranteed) and every lane check reads UNKNOWN until the run has a close row. → test: `tests/test_check_daily_update_watchdog.py` · pm:2026-07-22-coverage-weekly-digest-ordering, pm:2026-08-16-watchdog-raced-quality-marker
- `housekeeping` protects `raw/` and `repairs/` by name, dry-runs by default, previews releases too; `--appledouble` is opt-in and never nightly (34 min, 97.5% I/O wait). → test: `tests/test_housekeeping.py` · pm:2026-08-10-appledouble-sweep-cost
- A lake sweep walks with `os.walk(followlinks=True)`, never `rglob` (it will not enter a symlinked directory), and a first-level subtree the walk never entered is a WARNING, not a clean summary: since 2026-09-06 `bronze/`…`security_master/` are symlinks onto the volume and the sweep deleted 71 of 324k sidecars, exit 0. → test: `tests/test_housekeeping.py::TestTheSweepCrossesTheSymlinkedSubtrees` · pm:2026-09-07-appledouble-sweep-stopped-at-the-symlinked-subtrees
- Anything that enumerates files on the exFAT lake filters `._` AppleDouble sidecars: the raw staging dir is created inside the raw root, so `glob("*.parquet")` matched `._bucket=000.parquet` and one un-decodable 4096-byte sidecar killed every Massive raw publication (2026-09-09; intraday-catchup + the 14,837-symbol 1m republish). Readers glob `bucket=*.parquet`, which cannot match. → test: `tests/test_massive_raw_publication.py::test_stage_validation_ignores_the_appledouble_sidecars_of_the_exfat_lake` · pm:2026-09-09-raw-stage-validator-read-the-appledouble-sidecar
- `MDW_SOURCE_EVIDENCE` is committed once per run, never per response (41 min/night otherwise). → pm:2026-08-31-source-evidence-per-response-cost
- Source evidence is a **sharded** CAS (`sha256/<d[0:2]>/<d[2:4]>/`) with no per-artifact lock file and one directory fsync per commit; one flat exFAT directory (275,006 entries, 137,504 orphan locks, 25 GB) timed the corporate-actions lane out 3 nights, and every lane subprocess now runs `PYTHONUNBUFFERED=1`. → test: `tests/test_source_evidence.py::TestShardedCas`, `tests/test_sync_corporate_actions.py::TestDistinctResponseBodies` · pm:2026-09-05-source-evidence-flat-exfat-directory

### Alerts and the digest

- Never quoted-printable: every body is `key=value` telemetry and QP reads `=NN` as a byte. `textEncoding: "base64"`. → test: `tests/node/send_mail.test.mjs` (`npm run test:alerts`, run by `ci.yml` since PR #98) · pm:2026-08-16-quoted-printable-corrupted-digest
- Alert values are passed single-token (`--key=value`); a value beginning with `--` used to be unsendable. → test: `tests/node/send_mail.test.mjs` (`"a value beginning with -- survives"`) · pm:2026-08-08-alert-value-starting-with-dashes
- Every email is an `executions(script='notify')` row, success or failure; the only dedup is a successful row with the same fingerprint in 24h. → test: `tests/test_notify.py` · pm:2026-09-12-email-was-a-side-effect-not-a-record
- The watchdog never restates a page a lane already sent: one FRED 502 mailed twice (10:36Z by the lane, 12:00Z by the watchdog) because the two fingerprint in unrelated namespaces. `page_from_sections` drops a BAD section whose `run_id` already paged — only on a delivered send, never for a section belonging to no run, and one suppressed section never silences its neighbours. → test: `tests/test_check_daily_update_watchdog.py::TestTheWatchdogDoesNotRestateALanesOwnPage` · pm:2026-09-16-one-failure-paged-twice
- The digest is unconditional, daily, 15:45Z after coverage (waits ≤4h for the coverage fact), and reports today's scan; "Digest sent today" is BAD after ~19:45Z. → test: `tests/test_nightly_digest.py`, `tests/test_status.py::test_digest_sent_today_is_bad_after_its_deadline`
- A zero denominator is UNKNOWN per scope, never 100%. → test: `tests/test_status.py::test_coverage_a_zero_denominator_scope_is_unknown_not_one_hundred`
- Recovery deferred on two consecutive scans is BAD. → test: `tests/test_status.py::test_coverage_recovery_deferred_twice_is_bad`
- The coverage 1d gate calls a session due at next-day 15:00Z; the 11:00Z scan therefore reads `0/0` on weekdays — a schedule-vs-rule gap, disposition open. → pm:2026-09-12-coverage-1d-due-gate-vs-schedule
- One missing interior day on an illiquid warrant is `info`, not `warning` (150 emails in 20 minutes, 4,408 undelivered, 2026-07-19). → test: `tests/test_quality_detector.py::test_interior_gaps_single_missing_trading_day_is_info_not_warning` · pm:2026-07-19-interior-day-warning-email-storm
- The interior-gap scan measures liquidity, not loss (96.6% flagged; SPY/AAPL/NVDA/MSFT/QQQ/TSLA absent). Not scheduled; `status` does not grade it. → pm:2026-08-17-interior-gap-scan-measures-liquidity
- `status`: `UNKNOWN` is not `OK` (`Verdict` is an `IntEnum`, OK < UNKNOWN < WARN < BAD); every check is one `(name, sql)` row in `CHECKS` over the ledger; zero rows is UNKNOWN unless the name is in `_EMPTY_IS_OK`; `launchctl` exits cap at WARN; every log line goes through `rich.markup.escape`; exit code is always 0; it never scans bar parquet. → test: `tests/test_status.py` · pm:2026-08-16-status-surface-grading
- The digest enumerates nothing itself — it renders `status.collect()`, so a check reaches both surfaces or neither. Disk headroom is reported for the lake volume _and_ the internal volume. → test: `tests/test_nightly_digest.py` · pm:2026-08-10-nightly-disk-line-wrong-volume

### Silver

- The December label correction requires the affected immutable generation and exact one-day correspondence after both trims, including identity, volume and factors. → test: `tests/test_rebuild_silver.py::test_only_exact_session_relabel_can_move_the_served_start` · pm:2026-12-14-silver-session-relabel

- Two trims, in order: the deterministic 2021-06 seed-boundary check on raw bronze (trims to the post-seed window, never quarantines), then the blind >6.0 continuity scan on the adjusted series with durable triage verdicts exempting confirmed real moves. Everything published is silver grade _at the 6.0 definition_. → test: `tests/test_rebuild_silver.py::test_seed_corrupt_symbol_publishes_its_post_seed_window_rather_than_quarantining` · pm:2026-07-18-silver-seed-floor-blind-heuristic
- Quarantine omits a failed in-scope symbol from the next manifest; old immutable generations remain for already-pinned readers. Readers select daily and factors from the same pinned manifest. Factor intervals stay wider than the daily window. → test: `tests/test_silver_atomic_publication.py`
- Two active splits on one ex-date: equal ratios collapse to one, unequal ratios fail closed. Count affected stored rows, not action records (16 symbols → 5 in history → 0 published). → test: `tests/test_adjustment_engine.py::test_one_split_restated_at_another_scale_is_collapsed_not_doubled`, `::test_conflicting_active_splits_on_one_ex_date_fail_closed` · pm:2026-08-02-two-active-splits-one-ex-date
- A split dated after an incoming IB backfill batch is classified from the seam between the batch's last row and the first existing row after it, never at its own ex_date (both sides are existing data there and only reproduce the already-correct raw jump); `prepare_ib_rows_for_publish` widens the caller's `as_of_date` to the existing rows' own latest date rather than trusting a batch-max cutoff. 7 symbols, ~3,300 rows mislabeled `raw` (SVXY, VXX, XLK, XLY, XLB, XLU, XLE). → test: `tests/test_price_basis.py::test_svxy_post_window_split_classified_from_seam`, `::test_vxx_two_post_window_reverse_splits_classified_from_seam` · pm:2026-09-27-backfill-classified-future-splits-on-existing-raw-rows
- Cancellation inference is provider-scoped: a Massive full reconcile never cancels a yahoo-sourced action (507 repairs undone over two Sundays before this). → test: `tests/test_corporate_action_store.py::test_full_reconcile_leaves_another_provider_alone` · pm:2026-07-19-cancellation-inference-provider-scoped
- A carried generation reference retains the committed manifest hash; a mismatch fails the publish rather than blessing bytes from disk. → test: `tests/test_silver_atomic_publication.py`
- A manifest left by SIGKILL before the `current.json` swap is uncommitted: retry quarantines its metadata, retains its generation, and uses a new attempt id. → test: `tests/test_silver_atomic_publication.py`
- `--allow-window-regression` was for the rev-3 bootstrap, exactly once. → test: `tests/test_rebuild_silver.py::test_allow_window_regression_publishes_the_shorter_window`
- A publish takes its clock from the run, so a frozen PIT `as_of` cannot expire (19 tests broke with no commit in between). → PR #93

### DuckDB

- Views register on demand (`CREATE VIEW` enumerates the glob: 221s); symbol-scoped reads bypass views (0.53s vs >5 min); the coverage table is durable because the nightly 23.57 GB evicts the cache. → pm:2026-08-02-duckdb-glob-enumeration-cost
- DuckDB is imported only by the catalog modules; `status.py` never imports it; no command materialises bars out of bronze. Postgres was removed 2026-08-02. → test: `tests/test_duckdb_containment.py::test_duckdb_is_imported_only_by_the_catalog`

## How to work in this repo

Five months of corrections, each one paid for. Sources: `docs/postmortems/`, the
session archaeology of 2026-09-02.

1. **Verify on the host that owns the fact.** Production state is `ssh macmini`. "Not on this machine" is not "does not exist" — two host mix-ups on 2026-09-01 alone. Name the host in every measurement you report.
2. **Measure before you recommend.** No merge, promote, or "fixed" before the acceptance criteria have been checked on real data; recommending first and verifying after is the standing failure ("顺序反了"). Constants are measured cold on the real lake or they are not written down.
3. **Consolidate; never add a script.** Ten detectors exist. A new check is a registry row and a test. A new one-off is a deletion candidate before it is written.
4. **Never lower an acceptance criterion you cannot meet.** Report "not met" and keep the criterion.
5. **Fix the twin.** Every invariant has a sibling path — `run_daily_update_job` ↔ `sync_runner`, publisher ↔ reader, both alert queues, both orchestrators. Grep for it before calling a fix complete.
6. **A green test that mocks the failing seam proves nothing.** Fake runners swallowing `**kwargs`, bare `MagicMock` stores, mocked URLs, a Node suite CI never runs — each hid a production break. Exercise the real signature at least once.
7. **Merging is not shipping.** A fix runs in production only after `release promote`; check `readlink ~/market-warehouse/current` on the mini and the CI run for that SHA before saying "deployed". PR #95 sat merged, promoted after the nightly jobs, and never executed.
8. **Blast radius is counted in the lake, not the store.** Affected stored rows, then affected published symbols — never action records.
9. **A detector with no output is dead, not healthy.** `0/0 → 100%`, an absent log, an absent marker, a missing raw traded set: UNKNOWN, surfaced, never green.
10. **Every incident becomes one post-mortem file and one line here.** Not a paragraph here; not a new audit document nobody runs at 03:00.
11. **Say it plainly (说人话).** What is broken, what it costs, what you need decided — in that order, under three sentences before any table.
12. **Stop before pushing.** Commits, merges and promotes are explicit requests; "merge when green" for one PR does not carry to the next. Never interrupt a running backfill on the mini.

## Testing

`uv run pytest tests/ --cov --cov-fail-under=95 -W error::RuntimeWarning` —
`.github/workflows/ci.yml:53` verbatim. Bare `--cov` takes its `source` from
`pyproject.toml` (`clients` + `livewire_scripts`); passing `--cov=<pkg>`
overrides that and silently measures the wrong tree. `npm run test:alerts` for the Node alert suite (CI runs it too). All new code in `clients/` and
`livewire_scripts/` gets tests; mock external I/O; temp parquet roots for
storage; `@pytest.mark.integration` for DB tests. Pre-commit secrets scanner:
`ln -sf ../../tools/pre-commit-secrets-scan.sh .git/hooks/pre-commit`.

## Commands

Everything with every flag: `docs/runbook.md`. Daily reach:

```bash
uv run python scripts/livewire_ops.py status                          # graded view; exit 0 always
python scripts/livewire_ingest.py daily [--source massive]             # equity daily catch-up
python scripts/livewire_ingest.py cboe-vol | fred-rates | fx --days 7
python scripts/livewire_ingest.py corporate-actions --full-reconcile
python scripts/livewire_store.py rebuild-silver --full --dry-run --failure-output /tmp/dry.json
python scripts/livewire_quality.py coverage --no-recover               # 1400–2860s cold; registry denominator
python scripts/livewire_ops.py release promote [--dry-run] | list | rollback
python scripts/livewire_ops.py housekeeping [--apply]
```

Operator runs on the mini use `~/market-warehouse/.venv` (`source …/bin/activate`);
dev and CI use `uv run`. Both read `~/market-warehouse/.env`.
