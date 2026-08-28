"""Behavior tests for durable historical storage."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow.parquet as pq

from ibkr_futures_data.models import FuturesContract, HistoricalBar
from ibkr_futures_data.storage import HistoricalStorage, RequestKey

from .conftest import FuturesContractFactory, HistoricalBarFactory


class TestHistoricalStorage:
    """Verify checkpoint and Parquet behavior through the public interface."""

    def test_completed_request_is_resumable(self, tmp_path: Path) -> None:
        """A request becomes skippable only after completion."""
        storage = HistoricalStorage(tmp_path)
        key = RequestKey(
            con_id=123,
            end=datetime(2026, 1, 2, tzinfo=UTC),
            filter_start=datetime(2026, 1, 1, tzinfo=UTC),
            filter_end=datetime(2026, 1, 2, tzinfo=UTC),
            duration="1 D",
            bar_size="1 min",
            what_to_show="TRADES",
            use_rth=False,
        )

        storage.begin_request(key)
        assert storage.is_request_complete(key) is False
        storage.complete_request(key, 10)

        assert storage.is_request_complete(key) is True
        storage.close()
        reopened = HistoricalStorage(tmp_path)
        assert reopened.is_request_complete(key) is True
        reopened.close()

    def test_legacy_checkpoint_is_invalidated_when_filter_bounds_are_unknown(
        self,
        tmp_path: Path,
    ) -> None:
        """An old completion cannot suppress a newly bounded request."""
        connection = sqlite3.connect(tmp_path / "checkpoints.sqlite3")
        connection.execute(
            """
            CREATE TABLE requests (
                con_id INTEGER,
                end_time TEXT,
                status TEXT
            )
            """
        )
        connection.execute(
            "INSERT INTO requests VALUES (?, ?, ?)",
            (123, "2026-01-02T00:00:00+00:00", "complete"),
        )
        connection.commit()
        connection.close()
        key = RequestKey(
            con_id=123,
            end=datetime(2026, 1, 2, tzinfo=UTC),
            filter_start=datetime(2026, 1, 1, tzinfo=UTC),
            filter_end=datetime(2026, 1, 2, tzinfo=UTC),
            duration="1 D",
            bar_size="1 min",
            what_to_show="TRADES",
            use_rth=False,
        )

        storage = HistoricalStorage(tmp_path)

        assert storage.is_request_complete(key) is False
        storage.close()

    def test_repeated_bar_write_deduplicates_timestamp(self, tmp_path: Path) -> None:
        """Writing an overlapping chunk preserves one row per timestamp."""
        contract: FuturesContract = FuturesContractFactory(con_id=1000, local_symbol="ESM6")
        first: HistoricalBar = HistoricalBarFactory(con_id=contract.con_id)
        second: HistoricalBar = HistoricalBarFactory(
            con_id=contract.con_id,
            timestamp=first.timestamp + timedelta(minutes=1),
        )
        storage = HistoricalStorage(tmp_path)
        storage.register_contract(contract)

        assert storage.write_bars(contract, [first, second]) == 2
        assert storage.write_bars(contract, [first]) == 0

        partition = tmp_path / "raw" / "ES" / "ESM6" / "2026" / "06.parquet"
        table = pq.read_table(partition)
        assert table.schema.names == [
            "con_id",
            "timestamp",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "wap",
            "bar_count",
        ]
        assert table.to_pylist() == [
            {
                "con_id": 1000,
                "timestamp": first.timestamp,
                "open": 5300.0,
                "high": 5302.0,
                "low": 5299.0,
                "close": 5301.0,
                "volume": 100,
                "wap": 5300.5,
                "bar_count": 42,
            },
            {
                "con_id": 1000,
                "timestamp": second.timestamp,
                "open": 5300.0,
                "high": 5302.0,
                "low": 5299.0,
                "close": 5301.0,
                "volume": 100,
                "wap": 5300.5,
                "bar_count": 42,
            },
        ]
        coverage = storage.coverage(contract.con_id)
        assert coverage.bar_count == 2
        assert coverage.earliest == first.timestamp
        assert coverage.latest == second.timestamp
        storage.close()

    def test_failed_request_is_not_complete(self, tmp_path: Path) -> None:
        """A failed attempt remains eligible for a resumed run."""
        storage = HistoricalStorage(tmp_path)
        key = RequestKey(
            con_id=321,
            end=datetime(2026, 2, 3, tzinfo=UTC),
            filter_start=datetime(2026, 2, 2, tzinfo=UTC),
            filter_end=datetime(2026, 2, 3, tzinfo=UTC),
            duration="1 D",
            bar_size="1 min",
            what_to_show="TRADES",
            use_rth=False,
        )
        storage.begin_request(key)
        storage.fail_request(key, 162, "temporary HMDS failure")

        assert storage.is_request_complete(key) is False
        storage.close()

    def test_head_is_persisted_and_reused_across_resumes(self, tmp_path: Path) -> None:
        """A discovered head timestamp survives a storage reopen."""
        storage = HistoricalStorage(tmp_path)
        head = datetime(2026, 6, 1, 4, 59, 59, tzinfo=UTC)

        assert storage.head(123) is None
        storage.store_head(123, head)
        assert storage.head(123) == head
        storage.close()

        reopened = HistoricalStorage(tmp_path)
        assert reopened.head(123) == head
        reopened.close()

    def test_head_normalizes_to_utc(self, tmp_path: Path) -> None:
        """A head stored in another zone is read back in UTC."""
        storage = HistoricalStorage(tmp_path)
        from datetime import timezone

        storage.store_head(123, datetime(2026, 6, 1, 20, tzinfo=timezone(timedelta(hours=5))))
        assert storage.head(123) == datetime(2026, 6, 1, 15, tzinfo=UTC)
        storage.close()

    def test_bar_for_another_contract_is_rejected(self, tmp_path: Path) -> None:
        """Storage refuses to place a bar under the wrong contract."""
        contract: FuturesContract = FuturesContractFactory(con_id=1000)
        wrong_bar: HistoricalBar = HistoricalBarFactory(con_id=2000)
        storage = HistoricalStorage(tmp_path)

        try:
            storage.write_bars(contract, [wrong_bar])
        except ValueError as exc:
            assert "does not match" in str(exc)
        else:
            raise AssertionError("Expected mismatched con_id to fail")
        finally:
            storage.close()

    def test_list_contracts_round_trips_registered_details(
        self, tmp_path: Path
    ) -> None:
        """Registered contracts reload with identical normalized fields."""
        es: FuturesContract = FuturesContractFactory(con_id=1000)
        nq: FuturesContract = FuturesContractFactory(
            con_id=2000,
            symbol="NQ",
            local_symbol="NQU6",
            expiry=datetime(2026, 9, 18, 23, 59, tzinfo=UTC),
        )
        storage = HistoricalStorage(tmp_path)
        storage.register_contract(es)
        storage.register_contract(nq)

        all_contracts = storage.list_contracts()
        es_contracts = storage.list_contracts(("ES",))

        assert {c.con_id for c in all_contracts} == {1000, 2000}
        assert [c.con_id for c in es_contracts] == [1000]
        assert es_contracts[0].local_symbol == es.local_symbol
        assert es_contracts[0].expiry == es.expiry
        assert es_contracts[0].expiry.tzinfo is UTC
        storage.close()

    def test_list_contracts_filters_symbols_case_insensitively(
        self, tmp_path: Path
    ) -> None:
        """The symbol filter is case-insensitive."""
        es: FuturesContract = FuturesContractFactory(con_id=1000)
        storage = HistoricalStorage(tmp_path)
        storage.register_contract(es)

        matches = storage.list_contracts(("es",))

        assert [c.con_id for c in matches] == [1000]
        storage.close()
