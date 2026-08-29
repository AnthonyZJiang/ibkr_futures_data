"""Validation and local CLI smoke tests."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

from ibkr_futures_data.cli import DownloaderApplication, _group_by_symbol
from ibkr_futures_data.downloader import DownloadConfig
from ibkr_futures_data.models import FuturesContract, HistoricalBar


class TestLocalConfiguration:
    """Verify errors are caught before any live IBKR request."""

    def test_check_mode_needs_no_tws_connection(self) -> None:
        """The local check command exits successfully offline."""
        status = DownloaderApplication().run(["--check", "--start", "2026-01-01"])

        assert status == 0

    def test_cli_accepts_refresh_contracts_flag(self) -> None:
        """The command line exposes --refresh-contracts."""
        options = DownloaderApplication()._build_parser().parse_args(
            ["--refresh-contracts", "--check"]
        )

        assert options.refresh_contracts is True

    def test_group_by_symbol_keys_contracts_by_upper_root(self) -> None:
        """Cached contracts group by case-insensitive root symbol."""
        es = FuturesContract(
            con_id=1,
            symbol="ES",
            local_symbol="ESU6",
            expiry=datetime(2026, 9, 18, tzinfo=UTC),
            exchange="CME",
            currency="USD",
            multiplier="50",
            trading_class="ES",
            time_zone_id="US/Central",
        )
        nq = FuturesContract(
            con_id=2,
            symbol="NQ",
            local_symbol="NQU6",
            expiry=datetime(2026, 9, 18, tzinfo=UTC),
            exchange="CME",
            currency="USD",
            multiplier="20",
            trading_class="NQ",
            time_zone_id="US/Central",
        )

        grouped = _group_by_symbol([es, nq])

        assert grouped == {"ES": [es], "NQ": [nq]}

    def test_download_config_rejects_reversed_bounds(self) -> None:
        """An empty or reversed interval is invalid."""
        try:
            DownloadConfig(
                start=datetime(2026, 2, 1, tzinfo=UTC),
                end=datetime(2026, 1, 1, tzinfo=UTC),
            )
        except ValueError as exc:
            assert "earlier" in str(exc)
        else:
            raise AssertionError("Expected reversed bounds to fail")

    def test_historical_bar_requires_consistent_prices(self) -> None:
        """A high below the low is rejected at the domain boundary."""
        try:
            HistoricalBar(
                con_id=1,
                timestamp=datetime(2026, 1, 1, tzinfo=UTC),
                open=1,
                high=0,
                low=1,
                close=1,
                volume=Decimal("1"),
                wap=Decimal("1"),
                bar_count=1,
            )
        except ValueError as exc:
            assert "high" in str(exc)
        else:
            raise AssertionError("Expected inconsistent prices to fail")
