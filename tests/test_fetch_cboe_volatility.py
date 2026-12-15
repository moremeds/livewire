"""Tests for CBOE volatility index fetcher."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from unittest.mock import MagicMock, patch

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from livewire_scripts.fetch_cboe_volatility import (
    _symbol_id,
    append_official_backup_bars,
    bars_to_table,
    fetch_cboe_historical,
    fetch_cboe_official_csv_backup,
    load_preset,
    main,
    write_bronze_parquet,
)


class TestLoadPreset:
    def test_loads_tickers_from_preset(self, tmp_path):
        preset = tmp_path / "test.json"
        preset.write_text('{"tickers": ["VIX", "VVIX", "VXHYG"]}')

        symbols = load_preset(preset)
        assert symbols == ["VIX", "VVIX", "VXHYG"]

    def test_returns_empty_list_if_no_tickers(self, tmp_path):
        preset = tmp_path / "test.json"
        preset.write_text('{"name": "test"}')

        symbols = load_preset(preset)
        assert symbols == []


class TestSymbolId:
    def test_stable_hash(self):
        """Symbol ID should be stable across calls."""
        id1 = _symbol_id("VXHYG")
        id2 = _symbol_id("VXHYG")
        assert id1 == id2

    def test_different_symbols_different_ids(self):
        """Different symbols should have different IDs."""
        assert _symbol_id("VXHYG") != _symbol_id("VXSMH")


class TestFetchCboeHistorical:
    def test_fetch_success(self):
        """Successful API call returns bars."""
        mock_response = MagicMock()
        mock_response.json.return_value = {
            "data": [
                {"date": "2025-01-02", "open": "10.0", "high": "11.0", "low": "9.0", "close": "10.5", "volume": "0.0"},
            ]
        }
        mock_response.raise_for_status = MagicMock()

        with patch("livewire_scripts.fetch_cboe_volatility.httpx.get", return_value=mock_response):
            bars = fetch_cboe_historical("VXHYG")

        assert len(bars) == 1
        assert bars[0]["date"] == "2025-01-02"

    def test_fetch_empty_data(self):
        """Empty data returns empty list."""
        mock_response = MagicMock()
        mock_response.json.return_value = {"data": []}
        mock_response.raise_for_status = MagicMock()

        with patch("livewire_scripts.fetch_cboe_volatility.httpx.get", return_value=mock_response):
            bars = fetch_cboe_historical("UNKNOWN")

        assert bars == []

    def test_follows_chart_json_redirect(self):
        def respond(request):
            if request.url.path.endswith("_TESTIDX.json"):
                return httpx.Response(307, headers={"Location": "/redirected.json"})
            assert request.url.path == "/redirected.json"
            return httpx.Response(200, json={"data": []})

        with httpx.Client(transport=httpx.MockTransport(respond)) as client:
            with patch("livewire_scripts.fetch_cboe_volatility.httpx.get", side_effect=client.get):
                assert fetch_cboe_historical("TESTIDX") == []


class TestOfficialCsvBackup:
    def test_follows_official_csv_redirect(self):
        def respond(request):
            if request.url.path.endswith("VIX_History.csv"):
                return httpx.Response(307, headers={"Location": "/redirected.csv"})
            assert request.url.path == "/redirected.csv"
            return httpx.Response(200, text="DATE,OPEN,HIGH,LOW,CLOSE\n")

        with httpx.Client(transport=httpx.MockTransport(respond)) as client:
            with patch("livewire_scripts.fetch_cboe_volatility.httpx.get", side_effect=client.get):
                assert fetch_cboe_official_csv_backup("VIX") == []

    def test_fetches_vix_ohlc_csv_backup(self):
        mock_response = MagicMock()
        mock_response.text = "DATE,OPEN,HIGH,LOW,CLOSE\n05/19/2026,18.010000,18.360000,17.660000,18.060000\n"
        mock_response.raise_for_status = MagicMock()

        with patch("livewire_scripts.fetch_cboe_volatility.httpx.get", return_value=mock_response):
            bars = fetch_cboe_official_csv_backup("VIX")

        assert bars == [
            {
                "date": "2026-05-19",
                "open": "18.010000",
                "high": "18.360000",
                "low": "17.660000",
                "close": "18.060000",
                "volume": "0.0",
            }
        ]

    def test_fetches_spx_close_only_csv_backup_as_ohlc_row(self):
        mock_response = MagicMock()
        mock_response.text = "DATE,SPX\n05/19/2026,7353.610000\n"
        mock_response.raise_for_status = MagicMock()

        with patch("livewire_scripts.fetch_cboe_volatility.httpx.get", return_value=mock_response):
            bars = fetch_cboe_official_csv_backup("SPX")

        assert bars == [
            {
                "date": "2026-05-19",
                "open": "7353.610000",
                "high": "7353.610000",
                "low": "7353.610000",
                "close": "7353.610000",
                "volume": "0.0",
            }
        ]

    def test_fetches_rut_close_only_csv_backup_as_ohlc_row(self):
        mock_response = MagicMock()
        mock_response.text = "DATE,RUT\n05/19/2026,2105.340000\n"
        mock_response.raise_for_status = MagicMock()

        with patch("livewire_scripts.fetch_cboe_volatility.httpx.get", return_value=mock_response):
            bars = fetch_cboe_official_csv_backup("RUT")

        assert bars == [
            {
                "date": "2026-05-19",
                "open": "2105.340000",
                "high": "2105.340000",
                "low": "2105.340000",
                "close": "2105.340000",
                "volume": "0.0",
            }
        ]

    def test_vvix_close_only_is_not_full_ohlc(self):
        # CBOE daily-price CSV, observed from macmini on 2026-12-14.
        resp = httpx.Response(200, request=_REQUEST, text="DATE,VVIX\n12/11/2026,106.250000\n")
        with patch("livewire_scripts.fetch_cboe_volatility.httpx.get", return_value=resp):
            with pytest.raises(ValueError, match="VVIX: no supported OHLC"):
                fetch_cboe_official_csv_backup("VVIX")

    def test_spx_repeated_sunday_close_is_not_an_equity_session(self):
        # All three rows are in the CBOE SPX CSV fetched on 2026-12-14.
        csv_text = "DATE,SPX\n12/04/2026,7297.070000\n12/06/2026,7297.070000\n12/07/2026,7222.540000\n"
        with patch(
            "livewire_scripts.fetch_cboe_volatility.httpx.get",
            return_value=httpx.Response(200, request=_REQUEST, text=csv_text),
        ):
            bars = fetch_cboe_official_csv_backup("SPX")
        assert [bar["date"] for bar in bars] == ["2026-12-04", "2026-12-07"]

    def test_appends_only_csv_rows_newer_than_json(self):
        json_bars = [
            {"date": "2026-05-18", "open": "19.25", "high": "19.44", "low": "17.70", "close": "17.82", "volume": "0.0"},
        ]
        backup_bars = [
            {"date": "2026-05-18", "open": "19.25", "high": "19.44", "low": "17.70", "close": "17.82", "volume": "0.0"},
            {"date": "2026-05-19", "open": "18.01", "high": "18.36", "low": "17.66", "close": "18.06", "volume": "0.0"},
        ]

        merged = append_official_backup_bars("VIX", json_bars, backup_bars)

        assert [bar["date"] for bar in merged] == ["2026-05-18", "2026-05-19"]

    def test_returns_primary_rows_when_csv_has_no_newer_backup_rows(self):
        json_bars = [
            {"date": "2026-05-19", "open": "18.01", "high": "18.36", "low": "17.66", "close": "18.06", "volume": "0.0"},
        ]
        backup_bars = [
            {"date": "2026-05-19", "open": "18.01", "high": "18.36", "low": "17.66", "close": "18.06", "volume": "0.0"},
        ]

        assert append_official_backup_bars("VIX", json_bars, backup_bars) is json_bars


class TestBarsToTable:
    def test_converts_bars_to_table(self):
        """JSON bars are converted to PyArrow table."""
        bars = [
            {"date": "2025-01-02", "open": "10.0", "high": "11.0", "low": "9.0", "close": "10.5", "volume": "0.0"},
            {"date": "2025-01-03", "open": "10.5", "high": "12.0", "low": "10.0", "close": "11.0", "volume": "0.0"},
        ]
        table = bars_to_table("VXHYG", bars)

        assert table.num_rows == 2
        # asset_class and symbol are in hive partition path, not in parquet
        assert set(table.column_names) == {
            "trade_date",
            "symbol_id",
            "open",
            "high",
            "low",
            "close",
            "adj_close",
            "volume",
        }
        assert table.column("close")[0].as_py() == 10.5

    def test_empty_bars_returns_none(self):
        """Empty bars list returns None."""
        assert bars_to_table("VXHYG", []) is None


def _read_single_parquet(path: Path):
    """Read a single parquet file without hive partitioning discovery."""
    return pq.ParquetFile(path).read()


class TestWriteBronzeParquet:
    def test_writes_new_file(self, tmp_path):
        """Creates new parquet file when none exists."""
        bars = [
            {"date": "2025-01-02", "open": "10.0", "high": "11.0", "low": "9.0", "close": "10.5", "volume": "0.0"},
        ]
        table = bars_to_table("VXHYG", bars)

        path = write_bronze_parquet(table, "VXHYG", tmp_path)

        assert path.exists()
        read_table = _read_single_parquet(path)
        assert read_table.num_rows == 1

    @pytest.mark.parametrize("existing_destination", [False, True])
    def test_invalid_staged_parquet_is_not_published(self, tmp_path, monkeypatch, existing_destination):
        path = tmp_path / "data-lake" / "bronze" / "asset_class=volatility" / "symbol=VXHYG" / "1d.parquet"
        if existing_destination:
            initial = bars_to_table(
                "VXHYG",
                [{"date": "2025-01-02", "open": "10", "high": "11", "low": "9", "close": "10.5", "volume": "0"}],
            )
            write_bronze_parquet(initial, "VXHYG", tmp_path)
        previous = path.read_bytes() if existing_destination else None

        def write_invalid(_table, staged, **_kwargs):
            Path(staged).write_bytes(b"truncated parquet")

        monkeypatch.setattr("clients.parquet_io.pq.write_table", write_invalid)
        update = bars_to_table(
            "VXHYG",
            [{"date": "2025-01-03", "open": "11", "high": "12", "low": "10", "close": "11.5", "volume": "0"}],
        )
        with pytest.raises(pa.ArrowInvalid):
            write_bronze_parquet(update, "VXHYG", tmp_path)

        if existing_destination:
            assert path.read_bytes() == previous
        else:
            assert not path.exists()
        assert list(path.parent.glob(f".{path.name}.*.tmp")) == []

    def test_merges_with_existing(self, tmp_path):
        """Merges new data with existing parquet file."""
        # Write initial data
        bars1 = [
            {"date": "2025-01-02", "open": "10.0", "high": "11.0", "low": "9.0", "close": "10.5", "volume": "0.0"},
        ]
        table1 = bars_to_table("VXHYG", bars1)
        write_bronze_parquet(table1, "VXHYG", tmp_path)

        # Write overlapping + new data
        bars2 = [
            {
                "date": "2025-01-02",
                "open": "10.0",
                "high": "11.0",
                "low": "9.0",
                "close": "10.5",
                "volume": "0.0",
            },  # duplicate
            {
                "date": "2025-01-03",
                "open": "10.5",
                "high": "12.0",
                "low": "10.0",
                "close": "11.0",
                "volume": "0.0",
            },  # new
        ]
        table2 = bars_to_table("VXHYG", bars2)
        path = write_bronze_parquet(table2, "VXHYG", tmp_path)

        read_table = _read_single_parquet(path)
        assert read_table.num_rows == 2  # Only 2 unique dates

    def test_sorts_by_date(self, tmp_path):
        """Output is sorted by trade_date ascending."""
        bars = [
            {"date": "2025-01-05", "open": "10.0", "high": "11.0", "low": "9.0", "close": "10.5", "volume": "0.0"},
            {"date": "2025-01-02", "open": "10.0", "high": "11.0", "low": "9.0", "close": "10.5", "volume": "0.0"},
            {"date": "2025-01-10", "open": "10.0", "high": "11.0", "low": "9.0", "close": "10.5", "volume": "0.0"},
        ]
        table = bars_to_table("VXHYG", bars)
        path = write_bronze_parquet(table, "VXHYG", tmp_path)

        read_table = _read_single_parquet(path)
        dates = [d.as_py() for d in read_table.column("trade_date")]
        assert dates == sorted(dates)

    def test_normalizes_existing_schema_with_extra_columns(self, tmp_path):
        """Existing parquet with extra columns is normalized before merge."""
        # Simulate old-schema parquet with asset_class and symbol columns
        old_schema = pa.schema(
            [
                ("trade_date", pa.date32()),
                ("symbol_id", pa.int64()),
                ("open", pa.float64()),
                ("high", pa.float64()),
                ("low", pa.float64()),
                ("close", pa.float64()),
                ("adj_close", pa.float64()),
                ("volume", pa.int64()),
                ("asset_class", pa.string()),
                ("symbol", pa.string()),
            ]
        )
        old_table = pa.Table.from_pylist(
            [
                {
                    "trade_date": date(2025, 1, 2),
                    "symbol_id": _symbol_id("VXHYG"),
                    "open": 10.0,
                    "high": 11.0,
                    "low": 9.0,
                    "close": 10.5,
                    "adj_close": 10.5,
                    "volume": 0,
                    "asset_class": "volatility",
                    "symbol": "VXHYG",
                },
            ],
            schema=old_schema,
        )
        bronze_dir = tmp_path / "data-lake" / "bronze" / "asset_class=volatility" / "symbol=VXHYG"
        bronze_dir.mkdir(parents=True)
        pq.write_table(old_table, bronze_dir / "1d.parquet")

        # Now merge new data using the correct schema
        new_bars = [
            {"date": "2025-01-03", "open": "10.5", "high": "12.0", "low": "10.0", "close": "11.0", "volume": "0.0"},
        ]
        new_table = bars_to_table("VXHYG", new_bars)
        path = write_bronze_parquet(new_table, "VXHYG", tmp_path)

        result = _read_single_parquet(path)
        assert result.num_rows == 2
        assert set(result.column_names) == {
            "trade_date",
            "symbol_id",
            "open",
            "high",
            "low",
            "close",
            "adj_close",
            "volume",
        }
        assert "asset_class" not in result.column_names
        assert "symbol" not in result.column_names

    def test_rewrites_stale_schema_even_without_new_rows(self, tmp_path):
        """Existing parquet with stale schema is rewritten even when no new data."""
        old_schema = pa.schema(
            [
                ("trade_date", pa.date32()),
                ("symbol_id", pa.int64()),
                ("open", pa.float64()),
                ("high", pa.float64()),
                ("low", pa.float64()),
                ("close", pa.float64()),
                ("adj_close", pa.float64()),
                ("volume", pa.int64()),
                ("asset_class", pa.string()),
                ("symbol", pa.string()),
            ]
        )
        old_table = pa.Table.from_pylist(
            [
                {
                    "trade_date": date(2025, 1, 2),
                    "symbol_id": _symbol_id("VXHYG"),
                    "open": 10.0,
                    "high": 11.0,
                    "low": 9.0,
                    "close": 10.5,
                    "adj_close": 10.5,
                    "volume": 0,
                    "asset_class": "volatility",
                    "symbol": "VXHYG",
                },
            ],
            schema=old_schema,
        )
        bronze_dir = tmp_path / "data-lake" / "bronze" / "asset_class=volatility" / "symbol=VXHYG"
        bronze_dir.mkdir(parents=True)
        pq.write_table(old_table, bronze_dir / "1d.parquet")

        # Merge with same date (no new rows) — should still rewrite to fix schema
        same_bars = [
            {"date": "2025-01-02", "open": "10.0", "high": "11.0", "low": "9.0", "close": "10.5", "volume": "0.0"},
        ]
        same_table = bars_to_table("VXHYG", same_bars)
        path = write_bronze_parquet(same_table, "VXHYG", tmp_path)

        result = _read_single_parquet(path)
        assert result.num_rows == 1
        assert "asset_class" not in result.column_names
        assert "symbol" not in result.column_names

    def test_no_new_rows_returns_early(self, tmp_path):
        """Returns early without rewriting when no new rows and schema is fine."""
        bars = [
            {"date": "2025-01-02", "open": "10.0", "high": "11.0", "low": "9.0", "close": "10.5", "volume": "0.0"},
        ]
        table = bars_to_table("VXHYG", bars)
        path = write_bronze_parquet(table, "VXHYG", tmp_path)
        mtime_before = path.stat().st_mtime

        # Write same data again — should return early
        same_table = bars_to_table("VXHYG", bars)
        path2 = write_bronze_parquet(same_table, "VXHYG", tmp_path)
        assert path2 == path
        assert path.stat().st_mtime == mtime_before


class TestMain:
    """Tests for the main() CLI entry point."""

    _SAMPLE_BARS = [
        {"date": "2025-01-02", "open": "10.0", "high": "11.0", "low": "9.0", "close": "10.5", "volume": "0.0"},
    ]

    def _mock_fetch(self, bars):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"data": bars}
        mock_resp.raise_for_status = MagicMock()
        return mock_resp

    def test_main_with_symbols_flag(self, tmp_path):
        """--symbols fetches specified symbols."""
        with (
            patch("sys.argv", ["prog", "--symbols", "VIX", "--warehouse", str(tmp_path)]),
            patch("livewire_scripts.fetch_cboe_volatility.httpx.get", return_value=self._mock_fetch(self._SAMPLE_BARS)),
        ):
            main()

        parquet = tmp_path / "data-lake" / "bronze" / "asset_class=volatility" / "symbol=VIX" / "1d.parquet"
        assert parquet.exists()

    def test_main_with_preset_flag(self, tmp_path):
        """--preset loads symbols from preset file."""
        preset = tmp_path / "test.json"
        preset.write_text('{"tickers": ["RVX"]}')

        with (
            patch("sys.argv", ["prog", "--preset", str(preset), "--warehouse", str(tmp_path)]),
            patch("livewire_scripts.fetch_cboe_volatility.httpx.get", return_value=self._mock_fetch(self._SAMPLE_BARS)),
        ):
            main()

        parquet = tmp_path / "data-lake" / "bronze" / "asset_class=volatility" / "symbol=RVX" / "1d.parquet"
        assert parquet.exists()

    def test_main_default_preset(self, tmp_path):
        """Falls back to default preset when it exists."""
        with (
            patch("sys.argv", ["prog", "--warehouse", str(tmp_path)]),
            patch("livewire_scripts.fetch_cboe_volatility.DEFAULT_PRESET", tmp_path / "vol.json"),
            patch("livewire_scripts.fetch_cboe_volatility.httpx.get", return_value=self._mock_fetch(self._SAMPLE_BARS)),
        ):
            (tmp_path / "vol.json").write_text('{"tickers": ["VVIX"]}')
            main()

        parquet = tmp_path / "data-lake" / "bronze" / "asset_class=volatility" / "symbol=VVIX" / "1d.parquet"
        assert parquet.exists()

    def test_main_fallback_symbols(self, tmp_path):
        """Falls back to VIX, VVIX when no preset exists."""
        with (
            patch("sys.argv", ["prog", "--warehouse", str(tmp_path)]),
            patch("livewire_scripts.fetch_cboe_volatility.DEFAULT_PRESET", tmp_path / "nonexistent.json"),
            patch("livewire_scripts.fetch_cboe_volatility.httpx.get", return_value=self._mock_fetch(self._SAMPLE_BARS)),
        ):
            main()

        assert (tmp_path / "data-lake" / "bronze" / "asset_class=volatility" / "symbol=VIX" / "1d.parquet").exists()
        assert (tmp_path / "data-lake" / "bronze" / "asset_class=volatility" / "symbol=VVIX" / "1d.parquet").exists()

    def test_main_handles_empty_data(self, tmp_path):
        """Symbols with no data are skipped gracefully."""
        empty_resp = MagicMock()
        empty_resp.json.return_value = {"data": []}
        empty_resp.raise_for_status = MagicMock()

        with (
            patch("sys.argv", ["prog", "--symbols", "MISSING", "--warehouse", str(tmp_path)]),
            patch("livewire_scripts.fetch_cboe_volatility.httpx.get", return_value=empty_resp),
        ):
            main()

        parquet = tmp_path / "data-lake" / "bronze" / "asset_class=volatility" / "symbol=MISSING" / "1d.parquet"
        assert not parquet.exists()

    def test_main_handles_fetch_error(self, tmp_path):
        """Fetch exceptions are caught and logged, not raised."""
        with (
            patch("sys.argv", ["prog", "--symbols", "BAD", "--warehouse", str(tmp_path)]),
            patch("livewire_scripts.fetch_cboe_volatility.httpx.get", side_effect=Exception("network error")),
        ):
            main()  # Should not raise


_REQUEST = httpx.Request("GET", "https://cdn.cboe.com/api/global/delayed_quotes/charts/historical/_VXHYG.json")


def _bars_response(bars: list[dict]) -> httpx.Response:
    return httpx.Response(200, request=_REQUEST, json={"data": bars})


def _status_response(status_code: int) -> httpx.Response:
    return httpx.Response(status_code, request=_REQUEST)


class TestFetchCboeHistoricalRetry:
    """`fetch_cboe_historical` now routes through `clients.http_retry`."""

    def test_retries_a_502_and_returns_the_bars_from_the_successful_attempt(self, monkeypatch):
        monkeypatch.setattr("clients.http_retry.time.sleep", lambda _seconds: None)
        ok_bars = [
            {"date": "2025-01-02", "open": "10.0", "high": "11.0", "low": "9.0", "close": "10.5", "volume": "0.0"}
        ]
        mock_get = MagicMock(side_effect=[_status_response(502), _bars_response(ok_bars)])

        with patch("livewire_scripts.fetch_cboe_volatility.httpx.get", mock_get):
            bars = fetch_cboe_historical("VXHYG")

        assert bars == ok_bars
        assert mock_get.call_count == 2

    def test_raises_a_404_immediately_with_one_request_only(self, monkeypatch):
        monkeypatch.setattr("clients.http_retry.time.sleep", lambda _seconds: None)
        mock_get = MagicMock(return_value=_status_response(404))

        with patch("livewire_scripts.fetch_cboe_volatility.httpx.get", mock_get):
            with pytest.raises(httpx.HTTPStatusError) as excinfo:
                fetch_cboe_historical("TESTIDX")

        assert excinfo.value.response.status_code == 404
        mock_get.assert_called_once()


class TestMainExitCode:
    """Regression coverage for pm:2026-09-16-cboe-could-not-fail.

    Before this change `main()` returned `None` and the phase exited 0
    however much was missing.
    """

    def test_returns_0_when_every_symbol_fetches(self, tmp_path, monkeypatch):
        monkeypatch.setattr("clients.http_retry.time.sleep", lambda _seconds: None)
        bars = [{"date": "2025-01-02", "open": "10.0", "high": "11.0", "low": "9.0", "close": "10.5", "volume": "0.0"}]

        with (
            patch("sys.argv", ["prog", "--symbols", "VXHYG", "--warehouse", str(tmp_path)]),
            patch("livewire_scripts.fetch_cboe_volatility.httpx.get", return_value=_bars_response(bars)),
        ):
            assert main() == 0

    def test_chart_rejection_does_not_block_official_ohlc_or_replace_history(self, tmp_path, monkeypatch):
        # LTV CSV observed on macmini 2026-12-14. Its 2025-04-09 low is absent.
        csv_text = (
            "DATE,OPEN,HIGH,LOW,CLOSE\n"
            "04/08/2025,23.410000,41.860000,23.030000,35.650000\n"
            "04/09/2025,30.830000,31.170000,,23.580000\n"
            "04/10/2025,24.160000,43.330000,23.610000,25.700000\n"
            "12/11/2026,17.060000,17.140000,14.390000,15.120000\n"
        )
        # Use the stored bar from the mini (not the incomplete CSV bar).
        old_bar = {"date": "2025-04-09", "open": 30.83, "high": 31.17, "low": 0.0, "close": 23.58, "volume": 0}
        later_bar = {"date": "2025-04-11", "open": 28.10, "high": 31.75, "low": 22.94, "close": 23.38, "volume": 0}
        path = write_bronze_parquet(bars_to_table("LTV", [old_bar, later_bar]), "LTV", tmp_path)
        old = _read_single_parquet(path)
        monkeypatch.setattr("clients.http_retry.time.sleep", lambda _: None)
        responses = [_status_response(403), _status_response(503), httpx.Response(200, request=_REQUEST, text=csv_text)]
        with (
            patch("sys.argv", ["prog", "--symbols", "LTV", "--warehouse", str(tmp_path)]),
            patch("livewire_scripts.fetch_cboe_volatility.httpx.get", side_effect=responses) as get,
        ):
            assert main() == 0
        assert [call.args[0].rsplit("/", 1)[-1] for call in get.call_args_list] == [
            "_LTV.json",
            "LTV_History.csv",
            "LTV_History.csv",
        ]
        merged = _read_single_parquet(path)
        assert merged.slice(0, 2).equals(old)
        assert merged["trade_date"].to_pylist() == [date(2025, 4, 9), date(2025, 4, 11), date(2026, 12, 11)]
        assert merged["close"][2].as_py() == 15.12

    @pytest.mark.parametrize("bad_low", ["", "NaN", "inf"])
    def test_invalid_new_csv_bar_does_not_publish(self, bad_low, tmp_path):
        # Corrupt the observed 2026-12-11 LTV row on purpose.
        csv_text = f"DATE,OPEN,HIGH,LOW,CLOSE\n12/11/2026,17.06,17.14,{bad_low},15.12\n"
        with (
            patch("sys.argv", ["prog", "--symbols", "LTV", "--warehouse", str(tmp_path)]),
            patch(
                "livewire_scripts.fetch_cboe_volatility.httpx.get",
                side_effect=[_status_response(403), httpx.Response(200, request=_REQUEST, text=csv_text)],
            ),
        ):
            assert main() == 1
        assert not list(tmp_path.rglob("*.parquet"))

    def test_duplicate_new_csv_date_preserves_original_parquet(self, tmp_path):
        # Official LTV prices, mini probe 2026-12-14. Inject a duplicate new date.
        old = {"date": "2026-12-10", "open": 11.89, "high": 15.57, "low": 11.26, "close": 15.15, "volume": 0}
        path = write_bronze_parquet(bars_to_table("LTV", [old]), "LTV", tmp_path)
        before = path.read_bytes()
        text = "DATE,OPEN,HIGH,LOW,CLOSE\n" + "12/11/2026,17.06,17.14,14.39,15.12\n" * 2
        with (
            patch("sys.argv", ["prog", "--symbols", "LTV", "--warehouse", str(tmp_path)]),
            patch(
                "livewire_scripts.fetch_cboe_volatility.httpx.get",
                side_effect=[_status_response(403), httpx.Response(200, request=_REQUEST, text=text)],
            ),
        ):
            assert main() == 1
        assert path.read_bytes() == before

    def test_returns_1_when_a_symbol_is_still_unfetched_after_retries(self, tmp_path, monkeypatch, capsys):
        monkeypatch.setattr("clients.http_retry.time.sleep", lambda _seconds: None)

        with (
            patch("sys.argv", ["prog", "--symbols", "VXHYG", "--warehouse", str(tmp_path)]),
            patch("livewire_scripts.fetch_cboe_volatility.httpx.get", return_value=_status_response(503)),
        ):
            assert main() == 1

        assert "Unfetched after retries: VXHYG" in capsys.readouterr().out

    @pytest.mark.parametrize("status_code", [307, 403, 404, 429])
    def test_indeterminate_http_status_fails_without_retiring(self, tmp_path, monkeypatch, capsys, status_code):
        monkeypatch.setattr("clients.http_retry.time.sleep", lambda _seconds: None)

        with (
            patch("sys.argv", ["prog", "--symbols", "VXTLT", "--warehouse", str(tmp_path)]),
            patch("livewire_scripts.fetch_cboe_volatility.httpx.get", return_value=_status_response(status_code)),
        ):
            assert main() == 1

        output = capsys.readouterr().out
        assert f"{status_code}" in output
        assert "Unfetched after retries: VXTLT" in output
        assert "Not offered by CBOE" not in output

    def test_a_symbol_with_no_bars_fails_the_run(self, tmp_path, monkeypatch, capsys):
        monkeypatch.setattr("clients.http_retry.time.sleep", lambda _seconds: None)

        with (
            patch("sys.argv", ["prog", "--symbols", "NODATA", "--warehouse", str(tmp_path)]),
            patch("livewire_scripts.fetch_cboe_volatility.httpx.get", return_value=_bars_response([])),
        ):
            assert main() == 1

        assert "no data returned" in capsys.readouterr().out

    def test_valid_json_survives_csv_failure(self, tmp_path, monkeypatch, capsys):
        monkeypatch.setattr("clients.http_retry.time.sleep", lambda _seconds: None)
        # Observed VIX row as of 2026-09-29:
        # docs/evidence/systematic-ops/cboe-provider-probe-20260930.jsonl:1.
        bars = [
            {
                "date": "2026-09-29",
                "open": "16.170000",
                "high": "16.440000",
                "low": "15.730000",
                "close": "16.040000",
                "volume": "0.0",
            }
        ]
        with (
            patch("sys.argv", ["prog", "--symbols", "VIX", "--warehouse", str(tmp_path)]),
            patch(
                "livewire_scripts.fetch_cboe_volatility.httpx.get",
                side_effect=[_bars_response(bars), _status_response(404)],
            ),
        ):
            assert main() == 0

        parquet = tmp_path / "data-lake" / "bronze" / "asset_class=volatility" / "symbol=VIX" / "1d.parquet"
        assert _read_single_parquet(parquet).num_rows == 1
        assert "official CSV backup skipped" in capsys.readouterr().out
