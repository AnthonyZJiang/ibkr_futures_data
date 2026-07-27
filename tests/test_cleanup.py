"""Behavior tests for inactive futures data cleanup."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow.parquet as pq

from ibkr_futures_data.cleanup import InactiveDataCleaner
from ibkr_futures_data.models import FuturesContract, HistoricalBar
from ibkr_futures_data.storage import HistoricalStorage, RequestKey

from .conftest import FuturesContractFactory, HistoricalBarFactory


class TestInactiveDataCleaner:
    """Verify dry-run and applied cleanup through public interfaces."""

    def test_dry_run_reports_pruning_without_changing_storage(self, tmp_path: Path) -> None:
        """Dry-run mode reports old bars while preserving files and checkpoints."""
        old_key, retained_key, later_contract = self._create_inactive_history(tmp_path)

        summary = InactiveDataCleaner(tmp_path, overlap_days=14).run()

        assert summary.applied is False
        assert summary.bars_deleted == 1
        assert summary.requests_deleted == 1
        storage = HistoricalStorage(tmp_path)
        assert storage.coverage(later_contract.con_id).bar_count == 2
        assert storage.is_request_complete(old_key) is True
        assert storage.is_request_complete(retained_key) is True
        storage.close()

    def test_apply_prunes_bars_and_reconciles_checkpoints(self, tmp_path: Path) -> None:
        """Applied cleanup retains overlap data and synchronizes metadata."""
        old_key, retained_key, later_contract = self._create_inactive_history(tmp_path)

        summary = InactiveDataCleaner(tmp_path, overlap_days=14).run(apply=True)

        assert summary.applied is True
        assert summary.bars_deleted == 1
        assert summary.backup_path is not None
        backup_partition = (
            summary.backup_path / "raw" / "ES" / "ESU6" / "2026" / "06.parquet"
        )
        assert pq.read_table(backup_partition).num_rows == 2
        backup_database = sqlite3.connect(summary.backup_path / "checkpoints.sqlite3")
        try:
            assert backup_database.execute(
                "SELECT status FROM requests WHERE con_id=? AND end_time=?",
                (later_contract.con_id, old_key.end_iso),
            ).fetchone() == ("complete",)
        finally:
            backup_database.close()
        partition = tmp_path / "raw" / "ES" / "ESU6" / "2026" / "06.parquet"
        rows = pq.read_table(partition).to_pylist()
        assert [row["timestamp"] for row in rows] == [
            datetime(2026, 6, 10, 12, tzinfo=UTC)
        ]
        storage = HistoricalStorage(tmp_path)
        coverage = storage.coverage(later_contract.con_id)
        assert coverage.bar_count == 1
        assert coverage.earliest == datetime(2026, 6, 10, 12, tzinfo=UTC)
        assert storage.is_request_complete(old_key) is False
        assert storage.is_request_complete(retained_key) is True
        storage.close()

    def test_first_registered_contract_uses_derived_prior_quarter(self, tmp_path: Path) -> None:
        """The earliest stored contract does not require prior contract metadata."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=2002,
            local_symbol="ESU4",
            expiry=datetime(2024, 9, 20, 23, 59, tzinfo=UTC),
            time_zone_id="UTC",
        )
        old_bar: HistoricalBar = HistoricalBarFactory(
            con_id=contract.con_id,
            timestamp=datetime(2024, 5, 1, 12, tzinfo=UTC),
        )
        retained_bar: HistoricalBar = HistoricalBarFactory(
            con_id=contract.con_id,
            timestamp=datetime(2024, 6, 10, 12, tzinfo=UTC),
        )
        storage = HistoricalStorage(tmp_path)
        storage.register_contract(contract)
        storage.write_bars(contract, [old_bar, retained_bar])
        storage.close()

        summary = InactiveDataCleaner(tmp_path, overlap_days=14).run()

        assert summary.bars_deleted == 1

    def _create_inactive_history(
        self,
        root: Path,
    ) -> tuple[RequestKey, RequestKey, FuturesContract]:
        """Create adjacent contracts with one bar outside the overlap."""
        earlier_contract: FuturesContract = FuturesContractFactory(
            con_id=2000,
            local_symbol="ESM6",
            expiry=datetime(2026, 6, 19, 23, 59, tzinfo=UTC),
        )
        later_contract: FuturesContract = FuturesContractFactory(
            con_id=2001,
            local_symbol="ESU6",
            expiry=datetime(2026, 9, 18, 23, 59, tzinfo=UTC),
        )
        old_bar: HistoricalBar = HistoricalBarFactory(
            con_id=later_contract.con_id,
            timestamp=datetime(2026, 6, 1, 12, tzinfo=UTC),
        )
        retained_bar: HistoricalBar = HistoricalBarFactory(
            con_id=later_contract.con_id,
            timestamp=datetime(2026, 6, 10, 12, tzinfo=UTC),
        )
        old_key = self._request_key(later_contract.con_id, datetime(2026, 6, 2, tzinfo=UTC))
        retained_key = self._request_key(
            later_contract.con_id,
            datetime(2026, 6, 11, tzinfo=UTC),
        )
        storage = HistoricalStorage(root)
        storage.register_contract(earlier_contract)
        storage.register_contract(later_contract)
        storage.write_bars(later_contract, [old_bar, retained_bar])
        storage.begin_request(old_key)
        storage.complete_request(old_key, 1)
        storage.begin_request(retained_key)
        storage.complete_request(retained_key, 1)
        storage.close()
        return old_key, retained_key, later_contract

    def _request_key(self, con_id: int, end: datetime) -> RequestKey:
        """Build a one-day historical request key."""
        return RequestKey(
            con_id=con_id,
            end=end,
            filter_start=end - timedelta(days=1),
            filter_end=end,
            duration="1 D",
            bar_size="1 min",
            what_to_show="TRADES",
            use_rth=False,
        )
