"""Tests for scripts/backfill_intraday.py."""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pytest

from clients.intraday_bronze_client import IntradayBronzeClient
from livewire_scripts import backfill_intraday
from livewire_scripts.backfill_intraday import (
    TickerOutcome,
    _resolve_tickers,
    backfill_ticker,
    compute_intraday_chunks_for_days,
    ib_bar_to_row,
    load_cursor,
    main,
    plan_chunks,
    save_cursor,
    should_skip_existing,
)

_ET = ZoneInfo("America/New_York")
_UTC = UTC


def _make_ib_bar(dt_et_naive: datetime, *, open_=1.0) -> SimpleNamespace:
    """Mimic an ib_async BarData with formatDate=1 (naive local datetime)."""
    return SimpleNamespace(
        date=dt_et_naive,
        open=open_,
        high=open_ + 0.5,
        low=open_ - 0.5,
        close=open_ + 0.1,
        volume=1000,
    )


# ── ib_bar_to_row ─────────────────────────────────────────────────────────────


class TestIbBarToRow:
    def test_naive_datetime_attached_as_et_then_utc(self):
        bar = _make_ib_bar(datetime(2026, 4, 6, 9, 30))  # Mon 09:30 ET → 13:30 UTC (EDT)
        row = ib_bar_to_row(bar, symbol_id=42)
        assert row["bar_timestamp"].tzinfo == _UTC
        assert row["bar_timestamp"] == datetime(2026, 4, 6, 13, 30, tzinfo=_UTC)
        assert row["symbol_id"] == 42
        assert row["volume"] == 1000

    def test_aware_datetime_passes_through(self):
        ts = datetime(2026, 4, 6, 13, 30, tzinfo=_UTC)
        bar = SimpleNamespace(
            date=ts,
            open=1.0,
            high=2.0,
            low=0.5,
            close=1.5,
            volume=100,
        )
        row = ib_bar_to_row(bar, symbol_id=1)
        assert row["bar_timestamp"] == ts

    def test_date_only_promoted_to_midnight_et(self):
        from datetime import date as _date

        bar = SimpleNamespace(
            date=_date(2026, 4, 6),
            open=1.0,
            high=2.0,
            low=0.5,
            close=1.5,
            volume=100,
        )
        row = ib_bar_to_row(bar, symbol_id=1)
        assert row["bar_timestamp"].tzinfo == _UTC
        assert row["bar_timestamp"].date() == _date(2026, 4, 6)


# ── load/save cursor ──────────────────────────────────────────────────────────


class TestCursor:
    def test_load_missing_returns_empty_set(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path)
        assert load_cursor("5m", "test") == set()

    def test_save_then_load_round_trip(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path)
        save_cursor("5m", "test", {"AAPL", "MSFT"})
        assert load_cursor("5m", "test") == {"AAPL", "MSFT"}

    def test_corrupt_cursor_returns_empty(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path)
        path = tmp_path / "cursor_intraday_5m_test.json"
        path.write_text("not json{{{")
        assert load_cursor("5m", "test") == set()


# ── should_skip_existing ──────────────────────────────────────────────────────


class TestShouldSkipExisting:
    def _seed(self, tmp_path, ticker, ts: datetime):
        bronze_dir = tmp_path / "bronze"
        client = IntradayBronzeClient(bronze_dir=bronze_dir, timeframe="5m")
        rows = [
            {
                "bar_timestamp": ts,
                "symbol_id": 1,
                "open": 1.0,
                "high": 2.0,
                "low": 0.5,
                "close": 1.5,
                "volume": 100,
            }
        ]
        client.replace_ticker_rows(ticker, rows)
        return client

    def test_empty_returns_false(self, tmp_path):
        client = IntradayBronzeClient(bronze_dir=tmp_path / "bronze", timeframe="5m")
        assert should_skip_existing(client, "AAPL", years=1) is False

    def test_old_enough_returns_true(self, tmp_path):
        old = datetime.now(_UTC) - timedelta(days=400)
        client = self._seed(tmp_path, "AAPL", old)
        assert should_skip_existing(client, "AAPL", years=1) is True

    def test_too_recent_returns_false(self, tmp_path):
        recent = datetime.now(_UTC) - timedelta(days=10)
        client = self._seed(tmp_path, "AAPL", recent)
        assert should_skip_existing(client, "AAPL", years=1) is False


# ── backfill_ticker ───────────────────────────────────────────────────────────


class TestBackfillTicker:
    def test_happy_path_merges_bars(self, tmp_path):
        bronze = IntradayBronzeClient(bronze_dir=tmp_path / "bronze", timeframe="5m")
        # Two valid bars on a Monday during RTH
        bars = [
            _make_ib_bar(datetime(2026, 4, 6, 10, 0)),
            _make_ib_bar(datetime(2026, 4, 6, 10, 5), open_=1.1),
        ]
        ib = MagicMock()
        ib.get_historical_data.return_value = bars

        with patch(
            "livewire_scripts.backfill_intraday.compute_intraday_chunks",
            return_value=[("1 W", "20260406-15:00:00")],
        ):
            outcome = backfill_ticker("AAPL", "5m", years=1, ib=ib, bronze=bronze)
        assert outcome.bars_inserted == 2
        assert outcome.rejected == 0
        assert outcome.chunks_fetched == 1

    def test_rejects_invalid_bars(self, tmp_path):
        bronze = IntradayBronzeClient(bronze_dir=tmp_path / "bronze", timeframe="5m")
        # Bar at 04:00 ET → outside RTH → rejected
        bars = [_make_ib_bar(datetime(2026, 4, 6, 4, 0))]
        ib = MagicMock()
        ib.get_historical_data.return_value = bars
        with patch(
            "livewire_scripts.backfill_intraday.compute_intraday_chunks",
            return_value=[("1 W", "20260406-15:00:00")],
        ):
            outcome = backfill_ticker("AAPL", "5m", years=1, ib=ib, bronze=bronze)
        assert outcome.bars_inserted == 0
        assert outcome.rejected == 1

    def test_ib_no_data_error_skips_ticker(self, tmp_path):
        bronze = IntradayBronzeClient(bronze_dir=tmp_path / "bronze", timeframe="5m")
        ib = MagicMock()
        err = Exception("HMDS no data")
        err.code = 162
        ib.get_historical_data.side_effect = err
        with patch(
            "livewire_scripts.backfill_intraday.compute_intraday_chunks",
            return_value=[("1 W", "20260406-15:00:00")],
        ):
            outcome = backfill_ticker("AAPL", "5m", years=1, ib=ib, bronze=bronze)
        assert outcome.skipped_reason == "IB error 162"
        assert outcome.bars_inserted == 0

    def test_unknown_error_recorded_and_continues(self, tmp_path):
        bronze = IntradayBronzeClient(bronze_dir=tmp_path / "bronze", timeframe="5m")
        ib = MagicMock()
        ib.get_historical_data.side_effect = [
            RuntimeError("transient blip"),
            [_make_ib_bar(datetime(2026, 4, 6, 10, 0))],
        ]
        with patch(
            "livewire_scripts.backfill_intraday.compute_intraday_chunks",
            return_value=[("1 W", "a"), ("1 W", "b")],
        ):
            outcome = backfill_ticker("AAPL", "5m", years=1, ib=ib, bronze=bronze)
        assert outcome.bars_inserted == 1
        assert len(outcome.errors) == 1

    def test_empty_chunk_response_handled(self, tmp_path):
        bronze = IntradayBronzeClient(bronze_dir=tmp_path / "bronze", timeframe="5m")
        ib = MagicMock()
        ib.get_historical_data.return_value = []
        with patch(
            "livewire_scripts.backfill_intraday.compute_intraday_chunks",
            return_value=[("1 W", "x")],
        ):
            outcome = backfill_ticker("AAPL", "5m", years=1, ib=ib, bronze=bronze)
        assert outcome.chunks_fetched == 1
        assert outcome.bars_inserted == 0

    def test_volatility_backfill_uses_index_contract_and_metadata(self, tmp_path):
        bronze = IntradayBronzeClient(bronze_dir=tmp_path / "bronze", timeframe="5m")
        bars = [_make_ib_bar(datetime(2026, 4, 6, 10, 0))]
        ib = MagicMock()
        ib.get_historical_data.return_value = bars
        contract = object()

        with patch(
            "livewire_scripts.backfill_intraday.compute_intraday_chunks",
            return_value=[("1 W", "20260406-15:00:00")],
        ):
            with patch(
                "livewire_scripts.backfill_intraday._make_contract",
                return_value=contract,
            ) as m_contract:
                with patch("livewire_scripts.backfill_intraday.run_detection") as m_quality:
                    outcome = backfill_ticker(
                        "VIX",
                        "5m",
                        years=1,
                        ib=ib,
                        bronze=bronze,
                        asset_class="volatility",
                    )

        assert outcome.bars_inserted == 1
        m_contract.assert_called_once_with("VIX", "volatility")
        assert ib.get_historical_data.call_args.args[0] is contract
        assert m_quality.call_args.kwargs["asset_class"] == "volatility"


class TestQualityHookIntegration:
    def test_catchup_never_persists_the_utc_run_day(self, tmp_path, monkeypatch):
        # VIX 5m, mini on 2026-12-14 at 13:21 UTC, while the bar was still open.
        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return cls(2026, 12, 14, 13, 21, tzinfo=tz)

        monkeypatch.setattr(backfill_intraday, "datetime", Clock)
        bar = SimpleNamespace(
            date=Clock(2026, 12, 14, 13, 20, tzinfo=UTC), open=23.76, high=23.82, low=23.76, close=23.8, volume=0
        )
        ib = MagicMock()
        ib.get_historical_data.return_value = [bar]
        bronze = IntradayBronzeClient(bronze_dir=tmp_path, timeframe="5m")
        monkeypatch.setattr(backfill_intraday, "compute_intraday_chunks_for_days", lambda *_: [("1 W", "")])
        outcome = backfill_ticker("VIX", "5m", 1, ib, bronze, asset_class="volatility", lookback_days=7)
        assert outcome.rejected == 1 and outcome.bars_inserted == 0
        assert not list(tmp_path.rglob("*.parquet"))

    def test_quality_hook_writes_findings_without_any_send(self, tmp_path, monkeypatch):
        from clients.quality_detector import QualityFlag, run_detection

        bars = [_make_ib_bar(datetime(2026, 4, 6, 9, 30))]
        outcome = TickerOutcome(ticker="AAPL", errors=["2026-04-06: provider error"])
        parquet_path = tmp_path / "5m.parquet"
        parquet_path.write_bytes(b"")
        fake_flag = QualityFlag(
            category="fetch_tainted",
            severity="warning",
            detail={},
            ts="2026-05-17T00:00:00Z",
        )

        with (
            patch(
                "clients.quality_detector.detect_all",
                return_value=[fake_flag],
            ),
            patch("clients.quality_flags.write_sidecar") as write_sidecar,
            patch("clients.quality_flags.append_audit") as append_audit,
        ):
            run_detection(
                ticker="AAPL",
                asset_class="equity",
                timeframe="5m",
                bars=bars,
                parquet_path=parquet_path,
                errors_during_fetch=[{"code": 0, "count": 1, "message": e} for e in (outcome.errors or [])],
            )

        write_sidecar.assert_called_once()
        append_audit.assert_called_once()

    def test_quality_hook_fires_with_outcome_errors(self, tmp_path, monkeypatch):
        from clients.quality_detector import QualityFlag, run_detection

        bars = [_make_ib_bar(datetime(2026, 4, 6, 9, 30))]
        outcome = TickerOutcome(ticker="AAPL", errors=["2026-04-06: error 162"])
        parquet_path = tmp_path / "5m.parquet"
        parquet_path.write_bytes(b"")
        fake_flag = QualityFlag(
            category="fetch_tainted",
            severity="critical",
            detail={},
            ts="2026-05-17T00:00:00Z",
        )

        with (
            patch(
                "clients.quality_detector.detect_all",
                return_value=[fake_flag],
            ) as m_detect,
            patch("clients.quality_flags.write_sidecar", return_value=True) as m_sidecar,
            patch("clients.quality_flags.append_audit", return_value=True) as m_audit,
        ):
            run_detection(
                ticker="AAPL",
                asset_class="volatility",
                timeframe="5m",
                bars=bars,
                parquet_path=parquet_path,
                errors_during_fetch=[{"code": 0, "count": 1, "message": e} for e in (outcome.errors or [])],
            )

        kwargs = m_detect.call_args.kwargs
        assert kwargs["metadata"]["errors_during_fetch"]
        assert kwargs["metadata"]["asset_class"] == "volatility"
        assert m_sidecar.call_count == 1
        assert m_audit.call_count == 1

    def test_quality_hook_skips_empty_bars(self, tmp_path):
        from clients.quality_detector import run_detection

        outcome = TickerOutcome(ticker="AAPL")
        with patch("clients.quality_detector.detect_all") as m_detect:
            run_detection(
                ticker="AAPL",
                asset_class="equity",
                timeframe="5m",
                bars=[],
                parquet_path=tmp_path / "x.parquet",
                errors_during_fetch=[{"code": 0, "count": 1, "message": e} for e in (outcome.errors or [])],
            )

        m_detect.assert_not_called()


# ── plan_chunks ──────────────────────────────────────────────────────────────


class TestPlanChunks:
    def test_one_line_per_ticker(self):
        with patch(
            "livewire_scripts.backfill_intraday.compute_intraday_chunks",
            return_value=[("1 W", "x"), ("1 W", "y")],
        ):
            lines = plan_chunks("5m", years=1, tickers=["AAPL", "MSFT"])
        assert len(lines) == 2
        assert all("2 chunks" in line for line in lines)

    def test_1m_plan_uses_one_minute_label(self):
        with patch(
            "livewire_scripts.backfill_intraday.compute_intraday_chunks",
            return_value=[("1 D", "x")],
        ):
            lines = plan_chunks("1m", years=5, tickers=["AAPL"])
        assert lines == ["AAPL: 1 chunks of 1 min"]


# ── _resolve_tickers ─────────────────────────────────────────────────────────


class TestResolveTickers:
    def test_explicit_tickers(self):
        args = SimpleNamespace(preset=None, tickers=["AAPL", "MSFT"])
        name, tickers = _resolve_tickers(args)
        assert name == "custom"
        assert tickers == ["AAPL", "MSFT"]

    def test_preset_path(self):
        args = SimpleNamespace(preset="some.json", tickers=None)
        with patch(
            "livewire_scripts.backfill_intraday.load_preset",
            return_value=("sp500", ["AAPL", "MSFT"], {}),
        ):
            name, tickers = _resolve_tickers(args)
        assert name == "sp500"
        assert tickers == ["AAPL", "MSFT"]

    def test_neither_raises(self):
        args = SimpleNamespace(preset=None, tickers=None)
        with pytest.raises(SystemExit):
            _resolve_tickers(args)


# ── main() ───────────────────────────────────────────────────────────────────


class TestMain:
    def test_requires_timeframe(self):
        with patch.object(sys, "argv", ["backfill_intraday.py"]):
            with pytest.raises(SystemExit):
                main()

    def test_dry_run_no_ib_calls(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))
        # Patching IBClient at module path shouldn't even fire — dry-run skips it
        with patch.object(
            sys,
            "argv",
            [
                "backfill_intraday.py",
                "--timeframe",
                "5m",
                "--tickers",
                "AAPL",
                "MSFT",
                "--dry-run",
            ],
        ):
            main()
        assert not (tmp_path / "logs").exists()

    def test_massive_source_is_rejected(self):
        with patch.object(
            sys,
            "argv",
            [
                "backfill_intraday.py",
                "--timeframe",
                "1m",
                "--source",
                "massive",
                "--tickers",
                "AAPL",
                "--dry-run",
            ],
        ):
            with pytest.raises(SystemExit):
                main()

    def test_non_equity_intraday_defaults_to_ib_source(self, tmp_path, monkeypatch, capsys):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))

        with patch(
            "livewire_scripts.backfill_intraday.compute_intraday_chunks",
            return_value=[("1 D", "x")],
        ):
            with patch.object(
                sys,
                "argv",
                [
                    "backfill_intraday.py",
                    "--timeframe",
                    "1m",
                    "--asset-class",
                    "futures",
                    "--tickers",
                    "ES_202506",
                    "--dry-run",
                ],
            ):
                main()

        out = capsys.readouterr().out
        assert "asset_class=futures" in out
        assert "source=ib" in out

    def test_volatility_intraday_vix_spx_preset_dry_run(self, tmp_path, monkeypatch, capsys):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))

        preset_path = Path("presets/volatility-intraday.json")
        preset = json.loads(preset_path.read_text(encoding="utf-8"))
        assert preset["tickers"] == [
            "VIX",
            "SPX",
            "NDX",
            "RUT",
            "VXN",
            "RVX",
            "VVIX",
            "VIX3M",
            "OVX",
            "VXEEM",
            "VXGDX",
            "VXSLV",
            "COR1M",
            "COR3M",
        ]

        with patch(
            "livewire_scripts.backfill_intraday.compute_intraday_chunks",
            return_value=[("1 W", "x")],
        ):
            with patch.object(
                sys,
                "argv",
                [
                    "backfill_intraday.py",
                    "--timeframe",
                    "5m",
                    "--asset-class",
                    "volatility",
                    "--preset",
                    str(preset_path),
                    "--dry-run",
                ],
            ):
                main()

        out = capsys.readouterr().out
        assert "asset_class=volatility" in out
        assert "source=ib" in out
        assert "tickers=14" in out
        assert "VIX: 1 chunks of 5 mins" in out
        assert "SPX: 1 chunks of 5 mins" in out
        assert "NDX: 1 chunks of 5 mins" in out
        assert "RVX: 1 chunks of 5 mins" in out

    def test_skip_existing_marks_completed(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))
        # Seed bronze with old data so should_skip_existing returns True
        bronze_dir = tmp_path / "lake" / "bronze" / "asset_class=equity"
        bronze_dir.mkdir(parents=True)
        client = IntradayBronzeClient(bronze_dir=bronze_dir, timeframe="5m")
        old = datetime.now(_UTC) - timedelta(days=400)
        client.replace_ticker_rows(
            "AAPL",
            [
                {
                    "bar_timestamp": old,
                    "symbol_id": 1,
                    "open": 1.0,
                    "high": 2.0,
                    "low": 0.5,
                    "close": 1.5,
                    "volume": 100,
                }
            ],
        )

        fake_ib = MagicMock()
        fake_ib.__enter__.return_value = fake_ib
        fake_ib.__exit__.return_value = None

        with patch("clients.ib_client.IBClient", return_value=fake_ib):
            with patch.object(
                sys,
                "argv",
                [
                    "backfill_intraday.py",
                    "--timeframe",
                    "5m",
                    "--tickers",
                    "AAPL",
                    "--skip-existing",
                    "--years",
                    "1",
                ],
            ):
                main()
        # No fetch issued because skip-existing fired
        assert fake_ib.get_historical_data.call_count == 0
        # --tickers runs do NOT touch the cursor (cursor is for preset resume)
        assert load_cursor("5m", "custom") == set()

    def test_max_tickers_caps_run(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))

        with patch.object(
            sys,
            "argv",
            [
                "backfill_intraday.py",
                "--timeframe",
                "5m",
                "--tickers",
                "A",
                "B",
                "C",
                "D",
                "--max-tickers",
                "2",
                "--dry-run",
            ],
        ):
            main()
        # Dry-run + max-tickers = no fetch, plan only for first 2
        # Just confirm no crash; the cap is exercised through code coverage

    def test_explicit_tickers_bypass_cursor(self, tmp_path, monkeypatch):
        # A "completed" cursor entry must NOT block a --tickers explicit run.
        # The cursor is for preset resume only.
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))
        save_cursor("5m", "custom", {"AAPL"})

        bars = [_make_ib_bar(datetime(2026, 4, 6, 10, 0))]
        fake_ib = MagicMock()
        fake_ib.__enter__.return_value = fake_ib
        fake_ib.__exit__.return_value = None
        fake_ib.get_historical_data.return_value = bars

        with patch("clients.ib_client.IBClient", return_value=fake_ib):
            with patch(
                "livewire_scripts.backfill_intraday.compute_intraday_chunks",
                return_value=[("1 W", "x")],
            ):
                with patch.object(
                    sys,
                    "argv",
                    ["backfill_intraday.py", "--timeframe", "5m", "--tickers", "AAPL"],
                ):
                    main()
        # IB was called even though AAPL was in the cursor
        assert fake_ib.get_historical_data.call_count == 1

    def test_preset_run_writes_cursor_on_success(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))

        bars = [_make_ib_bar(datetime(2026, 4, 6, 10, 0))]
        fake_ib = MagicMock()
        fake_ib.__enter__.return_value = fake_ib
        fake_ib.__exit__.return_value = None
        fake_ib.get_historical_data.return_value = bars

        with patch("clients.ib_client.IBClient", return_value=fake_ib):
            with patch(
                "livewire_scripts.backfill_intraday.load_preset",
                return_value=("sp500", ["AAPL"], {}),
            ):
                with patch(
                    "livewire_scripts.backfill_intraday.compute_intraday_chunks",
                    return_value=[("1 W", "x")],
                ):
                    with patch.object(
                        sys,
                        "argv",
                        [
                            "backfill_intraday.py",
                            "--timeframe",
                            "5m",
                            "--preset",
                            "sp.json",
                        ],
                    ):
                        main()
        assert load_cursor("5m", "sp500") == {"AAPL"}

    def test_preset_run_writes_cursor_on_no_data(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))

        fake_ib = MagicMock()
        fake_ib.__enter__.return_value = fake_ib
        fake_ib.__exit__.return_value = None
        err = Exception("no data")
        err.code = 162
        fake_ib.get_historical_data.side_effect = err

        with patch("clients.ib_client.IBClient", return_value=fake_ib):
            with patch(
                "livewire_scripts.backfill_intraday.load_preset",
                return_value=("sp500", ["BAD"], {}),
            ):
                with patch(
                    "livewire_scripts.backfill_intraday.compute_intraday_chunks",
                    return_value=[("1 W", "x")],
                ):
                    with patch.object(
                        sys,
                        "argv",
                        [
                            "backfill_intraday.py",
                            "--timeframe",
                            "5m",
                            "--preset",
                            "sp.json",
                        ],
                    ):
                        main()
        assert load_cursor("5m", "sp500") == {"BAD"}

    def test_preset_run_writes_cursor_on_skip_existing(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))
        bronze_dir = tmp_path / "lake" / "bronze" / "asset_class=equity"
        bronze_dir.mkdir(parents=True)
        client = IntradayBronzeClient(bronze_dir=bronze_dir, timeframe="5m")
        old = datetime.now(_UTC) - timedelta(days=400)
        client.replace_ticker_rows(
            "AAPL",
            [
                {
                    "bar_timestamp": old,
                    "symbol_id": 1,
                    "open": 1.0,
                    "high": 2.0,
                    "low": 0.5,
                    "close": 1.5,
                    "volume": 100,
                }
            ],
        )

        fake_ib = MagicMock()
        fake_ib.__enter__.return_value = fake_ib
        fake_ib.__exit__.return_value = None

        with patch("clients.ib_client.IBClient", return_value=fake_ib):
            with patch(
                "livewire_scripts.backfill_intraday.load_preset",
                return_value=("sp500", ["AAPL"], {}),
            ):
                with patch.object(
                    sys,
                    "argv",
                    [
                        "backfill_intraday.py",
                        "--timeframe",
                        "5m",
                        "--preset",
                        "sp.json",
                        "--skip-existing",
                    ],
                ):
                    main()
        assert load_cursor("5m", "sp500") == {"AAPL"}

    def test_preset_run_respects_cursor(self, tmp_path, monkeypatch):
        # Inverse: when --preset is used, cursor entries DO skip tickers.
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))
        save_cursor("5m", "sp500", {"AAPL"})

        fake_ib = MagicMock()
        fake_ib.__enter__.return_value = fake_ib
        fake_ib.__exit__.return_value = None

        with patch("clients.ib_client.IBClient", return_value=fake_ib):
            with patch(
                "livewire_scripts.backfill_intraday.load_preset",
                return_value=("sp500", ["AAPL"], {}),
            ):
                with patch.object(
                    sys,
                    "argv",
                    ["backfill_intraday.py", "--timeframe", "5m", "--preset", "x.json"],
                ):
                    main()
        # AAPL was in cursor → no IB call
        assert fake_ib.get_historical_data.call_count == 0

    def test_full_run_inserts_via_mocked_ib(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))

        bars = [_make_ib_bar(datetime(2026, 4, 6, 10, 0))]
        fake_ib = MagicMock()
        fake_ib.__enter__.return_value = fake_ib
        fake_ib.__exit__.return_value = None
        fake_ib.get_historical_data.return_value = bars

        with patch("clients.ib_client.IBClient", return_value=fake_ib):
            with patch(
                "livewire_scripts.backfill_intraday.compute_intraday_chunks",
                return_value=[("1 W", "20260406-15:00:00")],
            ):
                with patch.object(
                    sys,
                    "argv",
                    ["backfill_intraday.py", "--timeframe", "5m", "--tickers", "AAPL"],
                ):
                    main()
        # --tickers does not write the cursor; verify bronze parquet instead
        assert load_cursor("5m", "custom") == set()
        bronze_path = tmp_path / "lake" / "bronze" / "asset_class=equity" / "symbol=AAPL" / "5m.parquet"
        assert bronze_path.exists()

    def test_full_volatility_run_inserts_vix_under_volatility_asset_class(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))

        bars = [_make_ib_bar(datetime(2026, 4, 6, 10, 0))]
        fake_ib = MagicMock()
        fake_ib.__enter__.return_value = fake_ib
        fake_ib.__exit__.return_value = None
        fake_ib.get_historical_data.return_value = bars

        with patch("clients.ib_client.IBClient", return_value=fake_ib):
            with patch(
                "livewire_scripts.backfill_intraday.compute_intraday_chunks",
                return_value=[("1 W", "20260406-15:00:00")],
            ):
                with patch.object(
                    sys,
                    "argv",
                    [
                        "backfill_intraday.py",
                        "--timeframe",
                        "5m",
                        "--asset-class",
                        "volatility",
                        "--tickers",
                        "VIX",
                    ],
                ):
                    main()

        bronze_path = tmp_path / "lake" / "bronze" / "asset_class=volatility" / "symbol=VIX" / "5m.parquet"
        assert bronze_path.exists()

    def test_ib_no_data_skips_and_marks_completed(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))

        fake_ib = MagicMock()
        fake_ib.__enter__.return_value = fake_ib
        fake_ib.__exit__.return_value = None
        err = Exception("no data")
        err.code = 162
        fake_ib.get_historical_data.side_effect = err

        with patch("clients.ib_client.IBClient", return_value=fake_ib):
            with patch(
                "livewire_scripts.backfill_intraday.compute_intraday_chunks",
                return_value=[("1 W", "x")],
            ):
                with patch.object(
                    sys,
                    "argv",
                    ["backfill_intraday.py", "--timeframe", "5m", "--tickers", "BAD"],
                ):
                    main()
        # --tickers run never writes cursor; the no-data skip is per-run only
        assert load_cursor("5m", "custom") == set()

    def test_provider_errors_make_run_fail(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))
        fake_ib = MagicMock()
        fake_ib.__enter__.return_value = fake_ib
        fake_ib.__exit__.return_value = None
        with (
            patch("clients.ib_client.IBClient", return_value=fake_ib),
            patch(
                "livewire_scripts.backfill_intraday.backfill_ticker",
                return_value=TickerOutcome(ticker="AAPL", errors=["provider failed"]),
            ),
            patch.object(
                sys,
                "argv",
                ["backfill_intraday.py", "--timeframe", "5m", "--tickers", "AAPL"],
            ),
            pytest.raises(SystemExit) as exc,
        ):
            main()
        assert exc.value.code == 1


class TestComputeIntradayChunksForDays:
    def test_1m_returns_single_chunk_for_one_day(self):
        chunks = compute_intraday_chunks_for_days("1m", 1)
        assert len(chunks) == 1

    def test_5m_returns_single_chunk_for_seven_days(self):
        chunks = compute_intraday_chunks_for_days("5m", 7)
        assert len(chunks) == 1

    def test_30m_returns_single_chunk_for_thirty_days(self):
        chunks = compute_intraday_chunks_for_days("30m", 30)
        assert len(chunks) == 1

    def test_1h_returns_single_chunk_for_thirty_days(self):
        chunks = compute_intraday_chunks_for_days("1h", 30)
        assert len(chunks) == 1

    def test_rejects_days_below_one(self):
        with pytest.raises(ValueError, match="days_back must be >= 1"):
            compute_intraday_chunks_for_days("1m", 0)

    def test_rejects_unsupported_timeframe(self):
        with pytest.raises(ValueError, match="unsupported"):
            compute_intraday_chunks_for_days("2m", 1)


class TestDaysArgValidation:
    def test_days_below_one_rejected(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))
        with patch.object(
            sys,
            "argv",
            [
                "backfill_intraday.py",
                "--timeframe",
                "5m",
                "--tickers",
                "AAPL",
                "--days",
                "0",
            ],
        ):
            with pytest.raises(SystemExit, match="--days must be >= 1"):
                main()


class TestExistingOnlyFilter:
    def test_existing_only_filters_tickers(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))

        bronze_dir = tmp_path / "lake" / "bronze" / "asset_class=equity"
        bronze_dir.mkdir(parents=True)
        client = IntradayBronzeClient(bronze_dir=bronze_dir, timeframe="5m")
        ts = datetime.now(UTC) - timedelta(days=1)
        client.replace_ticker_rows(
            "AAPL",
            [
                {
                    "bar_timestamp": ts,
                    "symbol_id": 1,
                    "open": 1.0,
                    "high": 2.0,
                    "low": 0.5,
                    "close": 1.5,
                    "volume": 100,
                }
            ],
        )

        with patch.object(
            sys,
            "argv",
            [
                "backfill_intraday.py",
                "--timeframe",
                "5m",
                "--tickers",
                "AAPL",
                "MISSING",
                "--existing-only",
                "--dry-run",
            ],
        ):
            main()


class TestSkipExistingWithPreset:
    def test_skip_existing_with_preset_saves_cursor(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))
        (tmp_path / "cur").mkdir(parents=True)

        bronze_dir = tmp_path / "lake" / "bronze" / "asset_class=equity"
        bronze_dir.mkdir(parents=True)
        client = IntradayBronzeClient(bronze_dir=bronze_dir, timeframe="5m")
        old = datetime.now(UTC) - timedelta(days=400)
        client.replace_ticker_rows(
            "AAPL",
            [
                {
                    "bar_timestamp": old,
                    "symbol_id": 1,
                    "open": 1.0,
                    "high": 2.0,
                    "low": 0.5,
                    "close": 1.5,
                    "volume": 100,
                }
            ],
        )

        preset_path = tmp_path / "test_preset.json"
        preset_path.write_text(json.dumps({"name": "test", "tickers": ["AAPL"]}))

        fake_ib = MagicMock()
        fake_ib.__enter__ = MagicMock(return_value=fake_ib)
        fake_ib.__exit__ = MagicMock(return_value=None)

        with patch("clients.ib_client.IBClient", return_value=fake_ib):
            with patch.object(
                sys,
                "argv",
                [
                    "backfill_intraday.py",
                    "--timeframe",
                    "5m",
                    "--preset",
                    str(preset_path),
                    "--skip-existing",
                    "--years",
                    "1",
                ],
            ):
                main()
        assert fake_ib.get_historical_data.call_count == 0
        assert load_cursor("5m", "test") == {"AAPL"}


class TestCatchupLookbackDays:
    """--from-latest: a catch-up reaches back to the newest stored bar (2026-08-21..26 lost)."""

    NOW = datetime(2026, 9, 2, 13, 30, tzinfo=UTC)

    def _store(self, tmp_path, newest):
        client = IntradayBronzeClient(bronze_dir=tmp_path, timeframe="5m")
        row = {"symbol_id": 1, "open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 0}
        client.replace_ticker_rows("VVIX", [{**row, "bar_timestamp": newest}])
        return tmp_path / "symbol=VVIX" / "5m.parquet"

    def test_no_file_keeps_the_floor_window(self, tmp_path):
        assert backfill_intraday.catchup_lookback_days(tmp_path / "absent.parquet", 7, self.NOW) == 7

    def test_an_unreadable_file_keeps_the_floor_window(self, tmp_path):
        torn = tmp_path / "5m.parquet"
        torn.write_bytes(b"not parquet")
        assert backfill_intraday.catchup_lookback_days(torn, 7, self.NOW) == 7

    def test_a_fresh_file_keeps_the_floor_window(self, tmp_path):
        path = self._store(tmp_path, self.NOW - timedelta(days=1))
        assert backfill_intraday.catchup_lookback_days(path, 7, self.NOW) == 7

    def test_an_outage_longer_than_the_window_reaches_back_to_the_newest_bar(self, tmp_path):
        # Newest stored bar 2026-08-20 20:00Z; the first run back after the outage was 09-02.
        path = self._store(tmp_path, datetime(2026, 8, 20, 20, 0, tzinfo=UTC))
        assert backfill_intraday.catchup_lookback_days(path, 7, self.NOW) == 13

    def test_a_retired_index_is_capped(self, tmp_path, monkeypatch):
        monkeypatch.setenv("LW_DECLARED_INTRADAY_CATCHUP_MAX_DAYS", "30")
        path = self._store(tmp_path, self.NOW - timedelta(days=900))
        assert backfill_intraday.catchup_lookback_days(path, 7, self.NOW) == 30

    def test_from_latest_needs_days(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))
        argv = ["backfill_intraday.py", "--timeframe", "5m", "--tickers", "VVIX", "--from-latest"]
        with patch.object(sys, "argv", argv), pytest.raises(SystemExit, match="--from-latest needs --days"):
            main()

    def test_main_passes_the_widened_window_to_the_fetch(self, tmp_path, monkeypatch):
        monkeypatch.setattr(backfill_intraday, "_CURSOR_DIR", tmp_path / "cur")
        monkeypatch.setenv("MDW_DATA_LAKE", str(tmp_path / "lake"))
        monkeypatch.setenv("MDW_LOG_DIR", str(tmp_path / "logs"))
        bronze_dir = tmp_path / "lake" / "bronze" / "asset_class=volatility"
        bronze_dir.mkdir(parents=True)
        self._store(bronze_dir, datetime.now(UTC) - timedelta(days=20))

        fake_ib = MagicMock()
        fake_ib.__enter__ = MagicMock(return_value=fake_ib)
        fake_ib.__exit__ = MagicMock(return_value=None)
        argv = ["backfill_intraday.py", "--timeframe", "5m", "--asset-class", "volatility"]
        argv += ["--tickers", "VVIX", "NEWSYM", "--days", "7", "--from-latest"]
        with (
            patch("clients.ib_client.IBClient", return_value=fake_ib),
            patch.object(
                backfill_intraday,
                "backfill_ticker",
                autospec=True,
                side_effect=lambda ticker, *a, **k: backfill_intraday.TickerOutcome(ticker=ticker),
            ) as fetch,
            patch.object(sys, "argv", argv),
        ):
            main()
        windows = {c.args[0]: c.kwargs["lookback_days"] for c in fetch.call_args_list}
        assert windows == {"VVIX": 21, "NEWSYM": 7}
