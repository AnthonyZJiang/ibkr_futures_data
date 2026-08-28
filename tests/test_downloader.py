"""Behavior tests for pacing, retries, and resumable downloads."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from ibapi.contract import Contract
from pytest_mock import MockerFixture

from ibkr_futures_data.contracts import ContractDiscovery
from ibkr_futures_data.downloader import DownloadConfig, HistoricalDownloader, RequestPacer
from ibkr_futures_data.ibkr_client import IBKRClient, IBKRRequestError
from ibkr_futures_data.models import FuturesContract, HistoricalBar
from ibkr_futures_data.storage import HistoricalStorage, RequestKey

from .conftest import FuturesContractFactory, HistoricalBarFactory


class MockClock:
    """Controllable monotonic clock and sleeper."""

    def __init__(self) -> None:
        """Start the clock at zero."""
        self.now = 0.0
        self.sleeps: list[float] = []

    def read(self) -> float:
        """Return current monotonic time."""
        return self.now

    def sleep(self, seconds: float) -> None:
        """Advance time while recording the delay."""
        self.sleeps.append(seconds)
        self.now += seconds


class TestRequestPacer:
    """Verify both IBKR pacing constraints."""

    def test_spaces_requests_by_minimum_interval(self) -> None:
        """Consecutive requests are not emitted too quickly."""
        clock = MockClock()
        pacer = RequestPacer(
            minimum_interval=11,
            maximum_requests=55,
            clock=clock.read,
            sleeper=clock.sleep,
        )

        pacer.wait()
        pacer.wait()

        assert clock.sleeps == [11.0]

    def test_enforces_rolling_window_limit(self) -> None:
        """A full rolling window delays the next request."""
        clock = MockClock()
        pacer = RequestPacer(
            minimum_interval=0,
            maximum_requests=2,
            window_seconds=10,
            clock=clock.read,
            sleeper=clock.sleep,
        )

        pacer.wait()
        clock.now = 1
        pacer.wait()
        clock.now = 2
        pacer.wait()

        assert clock.sleeps == [8]


class TestHistoricalDownloader:
    """Verify orchestration through mocked IBKR and real storage boundaries."""

    def test_contract_expiring_before_start_skips_ibkr_history_requests(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """A contract wholly before the requested range is not contacted."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            local_symbol="ESU4",
            expiry=datetime(2024, 9, 21, 4, 59, 59, tzinfo=UTC),
        )
        client = mocker.Mock(spec=IBKRClient)
        discovery = mocker.Mock(spec=ContractDiscovery)
        storage = HistoricalStorage(tmp_path)
        downloader = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2026, 6, 1, tzinfo=UTC),
            end=datetime(2026, 7, 24, tzinfo=UTC),
        )

        result = downloader.download([contract])[0]

        assert result.terminal_reason == "outside configured bounds"
        client.request_head_timestamp.assert_not_called()
        client.request_historical_bars.assert_not_called()
        discovery.to_ib_contract.assert_not_called()
        storage.close()

    def test_contract_becoming_active_after_end_skips_ibkr_history_requests(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """A contract wholly after the requested range is not contacted."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            local_symbol="ESZ6",
            expiry=datetime(2026, 12, 19, 5, 59, 59, tzinfo=UTC),
            time_zone_id="America/Chicago",
        )
        client = mocker.Mock(spec=IBKRClient)
        discovery = mocker.Mock(spec=ContractDiscovery)
        storage = HistoricalStorage(tmp_path)
        downloader = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2026, 6, 1, tzinfo=UTC),
            end=datetime(2026, 7, 24, tzinfo=UTC),
        )

        result = downloader.download([contract])[0]

        assert result.terminal_reason == "outside configured bounds"
        client.request_head_timestamp.assert_not_called()
        client.request_historical_bars.assert_not_called()
        discovery.to_ib_contract.assert_not_called()
        storage.close()

    def test_futures_contract_is_skipped_when_end_defaults_to_now(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """An omitted end bound does not contact contracts inactive as of now."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            local_symbol="ESH0",
            expiry=datetime(2030, 3, 16, 4, 59, 59, tzinfo=UTC),
            time_zone_id="America/Chicago",
        )
        client = mocker.Mock(spec=IBKRClient)
        discovery = mocker.Mock(spec=ContractDiscovery)
        storage = HistoricalStorage(tmp_path)
        downloader = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2026, 7, 22, tzinfo=UTC),
            end=None,
            now=datetime(2026, 7, 25, tzinfo=UTC),
        )

        result = downloader.download([contract])[0]

        assert result.terminal_reason == "outside configured bounds"
        client.request_head_timestamp.assert_not_called()
        client.request_historical_bars.assert_not_called()
        discovery.to_ib_contract.assert_not_called()
        storage.close()

    def test_download_is_idempotent_on_resume(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """A second run skips completed chunks and writes no duplicates."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            expiry=datetime(2026, 6, 30, tzinfo=UTC),
        )
        newer: HistoricalBar = HistoricalBarFactory(
            con_id=contract.con_id,
            timestamp=datetime(2026, 6, 2, 12, tzinfo=UTC),
        )
        older: HistoricalBar = HistoricalBarFactory(
            con_id=contract.con_id,
            timestamp=datetime(2026, 6, 1, 12, tzinfo=UTC),
        )
        client = mocker.Mock(spec=IBKRClient)
        client.request_head_timestamp.return_value = datetime(2026, 6, 1, tzinfo=UTC)
        client.request_historical_bars.side_effect = [[newer], [older], []]
        discovery = mocker.Mock(spec=ContractDiscovery)
        discovery.to_ib_contract.return_value = Contract()
        storage = HistoricalStorage(tmp_path)
        downloader = self._build_downloader(client, discovery, storage)

        first = downloader.download([contract])[0]
        client.request_historical_bars.reset_mock()
        second = downloader.download([contract])[0]

        assert first.requests_completed == 3
        assert first.bars_written == 2
        assert second.requests_skipped == 3
        assert second.bars_written == 0
        client.request_historical_bars.assert_not_called()
        storage.close()

    def test_extending_end_refetches_a_previously_clipped_session(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """A wider end bound fills bars omitted by an earlier partial session."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            local_symbol="ESU6",
            expiry=datetime(2026, 9, 19, 4, 59, 59, tzinfo=UTC),
            time_zone_id="America/Chicago",
        )
        earlier: HistoricalBar = HistoricalBarFactory(
            con_id=contract.con_id,
            timestamp=datetime(2026, 7, 23, 23, 59, tzinfo=UTC),
        )
        later: HistoricalBar = HistoricalBarFactory(
            con_id=contract.con_id,
            timestamp=datetime(2026, 7, 24, 19, 59, tzinfo=UTC),
        )
        client = mocker.Mock(spec=IBKRClient)
        client.request_head_timestamp.return_value = datetime(2026, 6, 1, tzinfo=UTC)
        client.request_historical_bars.return_value = [earlier, later]
        discovery = mocker.Mock(spec=ContractDiscovery)
        discovery.to_ib_contract.return_value = Contract()
        storage = HistoricalStorage(tmp_path)
        first = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2026, 7, 23, 22, tzinfo=UTC),
            end=datetime(2026, 7, 24, tzinfo=UTC),
        )

        first.download([contract])
        client.request_historical_bars.reset_mock()
        second = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2026, 7, 23, 22, tzinfo=UTC),
            end=datetime(2026, 7, 24, 20, tzinfo=UTC),
        )
        result = second.download([contract])[0]

        assert result.requests_completed == 1
        assert result.requests_skipped == 0
        assert result.bars_written == 1
        assert result.latest_bar == later.timestamp
        storage.close()

    def test_transient_error_retries_after_fifteen_seconds(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """A transient HMDS error retries and completes the same chunk."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            expiry=datetime(2026, 6, 30, tzinfo=UTC),
        )
        bar: HistoricalBar = HistoricalBarFactory(
            con_id=contract.con_id,
            timestamp=datetime(2026, 6, 2, 12, tzinfo=UTC),
        )
        client = mocker.Mock(spec=IBKRClient)
        client.request_head_timestamp.return_value = datetime(2026, 6, 1, tzinfo=UTC)
        client.request_historical_bars.side_effect = [
            IBKRRequestError(1, 162, "temporary HMDS failure"),
            [bar],
        ]
        discovery = mocker.Mock(spec=ContractDiscovery)
        discovery.to_ib_contract.return_value = Contract()
        storage = HistoricalStorage(tmp_path)
        sleeper = mocker.Mock()
        downloader = self._build_downloader(
            client,
            discovery,
            storage,
            sleeper=sleeper,
            start=datetime(2026, 6, 2, tzinfo=UTC),
            end=datetime(2026, 6, 2, 18, tzinfo=UTC),
        )

        result = downloader.download([contract])[0]

        assert result.requests_completed == 1
        assert client.request_historical_bars.call_count == 2
        sleeper.assert_called_once_with(15.0)
        storage.close()

    def test_no_data_day_is_checkpointed_and_download_continues(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """IBKR no-data responses do not terminate the remaining range."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            expiry=datetime(2026, 6, 30, tzinfo=UTC),
        )
        client = mocker.Mock(spec=IBKRClient)
        client.request_head_timestamp.return_value = datetime(2026, 6, 1, tzinfo=UTC)
        bar: HistoricalBar = HistoricalBarFactory(
            con_id=contract.con_id,
            timestamp=datetime(2026, 6, 2, 12, tzinfo=UTC),
        )
        client.request_historical_bars.side_effect = [
            IBKRRequestError(1, 165, "No data"),
            [bar],
        ]
        discovery = mocker.Mock(spec=ContractDiscovery)
        discovery.to_ib_contract.return_value = Contract()
        storage = HistoricalStorage(tmp_path)
        downloader = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2026, 6, 1, 22, tzinfo=UTC),
        )

        result = downloader.download([contract])[0]

        assert result.requests_completed == 2
        assert result.bars_written == 1
        assert client.request_historical_bars.call_count == 2
        assert result.terminal_reason == "earliest available data reached"
        storage.close()

    def test_resume_reuses_persisted_head_without_requery(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """A second run of a fully covered contract reuses persisted head."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            expiry=datetime(2026, 6, 30, tzinfo=UTC),
        )
        bar: HistoricalBar = HistoricalBarFactory(
            con_id=contract.con_id,
            timestamp=datetime(2026, 6, 2, 12, tzinfo=UTC),
        )
        client = mocker.Mock(spec=IBKRClient)
        client.request_head_timestamp.return_value = datetime(2026, 6, 1, tzinfo=UTC)
        client.request_historical_bars.return_value = [bar]
        discovery = mocker.Mock(spec=ContractDiscovery)
        discovery.to_ib_contract.return_value = Contract()
        storage = HistoricalStorage(tmp_path)

        first = self._build_downloader(client, discovery, storage)
        first.download([contract])
        assert client.request_head_timestamp.call_count == 1

        client.request_head_timestamp.reset_mock()
        client.request_historical_bars.reset_mock()
        second = self._build_downloader(client, discovery, storage)
        second.download([contract])

        client.request_head_timestamp.assert_not_called()
        client.request_historical_bars.assert_not_called()
        storage.close()

    def test_open_session_requests_only_missing_gap(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """A live open session is refetched only for the post-last-bar gap."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            local_symbol="ESU6",
            expiry=datetime(2026, 9, 19, 4, 59, 59, tzinfo=UTC),
            time_zone_id="America/Chicago",
        )
        existing: HistoricalBar = HistoricalBarFactory(
            con_id=contract.con_id,
            timestamp=datetime(2026, 7, 1, 14, 0, tzinfo=UTC),
        )
        client = mocker.Mock(spec=IBKRClient)
        client.request_head_timestamp.return_value = datetime(2026, 6, 1, tzinfo=UTC)
        client.request_historical_bars.return_value = []
        discovery = mocker.Mock(spec=ContractDiscovery)
        discovery.to_ib_contract.return_value = Contract()
        storage = HistoricalStorage(tmp_path)
        storage.register_contract(contract)
        storage.write_bars(contract, [existing])
        downloader = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2026, 6, 1, tzinfo=UTC),
            end=None,
            now=datetime(2026, 7, 1, 15, 0, tzinfo=UTC),
        )

        downloader.download([contract])

        first = client.request_historical_bars.call_args_list[0]
        assert first.args[1] == datetime(2026, 7, 1, 15, 0, tzinfo=UTC)
        assert first.args[2] == "3600 S"
        storage.close()

    def test_expired_contract_does_not_refetch_open_session_gap(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """An expired contract is never treated as a live open session."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            local_symbol="ESU5",
            expiry=datetime(2025, 9, 20, 4, 59, 59, tzinfo=UTC),
            time_zone_id="America/Chicago",
        )
        existing: HistoricalBar = HistoricalBarFactory(
            con_id=contract.con_id,
            timestamp=datetime(2025, 9, 19, 20, 0, tzinfo=UTC),
        )
        client = mocker.Mock(spec=IBKRClient)
        client.request_head_timestamp.return_value = datetime(2025, 6, 7, tzinfo=UTC)
        client.request_historical_bars.return_value = []
        discovery = mocker.Mock(spec=ContractDiscovery)
        discovery.to_ib_contract.return_value = Contract()
        storage = HistoricalStorage(tmp_path)
        storage.register_contract(contract)
        storage.write_bars(contract, [existing])
        downloader = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2025, 6, 7, tzinfo=UTC),
            end=None,
            now=datetime(2026, 8, 26, tzinfo=UTC),
        )

        downloader.download([contract])

        for call in client.request_historical_bars.call_args_list:
            assert call.args[1] != contract.expiry
            assert call.args[2] == "1 D"
        storage.close()

    def test_expired_fully_downloaded_contract_is_skipped(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """An expired, fully downloaded contract is skipped without any request."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            local_symbol="ESU5",
            expiry=datetime(2025, 9, 20, 4, 59, 59, tzinfo=UTC),
            time_zone_id="America/Chicago",
        )
        bar: HistoricalBar = HistoricalBarFactory(
            con_id=contract.con_id,
            timestamp=datetime(2025, 9, 19, 20, 0, tzinfo=UTC),
        )
        client = mocker.Mock(spec=IBKRClient)
        client.request_head_timestamp.return_value = datetime(2025, 6, 7, tzinfo=UTC)
        client.request_historical_bars.return_value = [bar]
        discovery = mocker.Mock(spec=ContractDiscovery)
        discovery.to_ib_contract.return_value = Contract()
        storage = HistoricalStorage(tmp_path)
        first = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2025, 6, 7, tzinfo=UTC),
            end=None,
            now=datetime(2026, 8, 26, tzinfo=UTC),
        )
        first.download([contract])
        client.request_head_timestamp.reset_mock()
        client.request_historical_bars.reset_mock()
        second = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2025, 6, 7, tzinfo=UTC),
            end=None,
            now=datetime(2026, 8, 26, tzinfo=UTC),
        )

        result = second.download([contract])[0]

        assert result.terminal_reason == "fully downloaded"
        assert result.requests_completed == 0
        client.request_head_timestamp.assert_not_called()
        client.request_historical_bars.assert_not_called()
        storage.close()

    def test_expired_partially_downloaded_contract_is_not_skipped(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """An expired contract with an incomplete session is still downloaded."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            local_symbol="ESU5",
            expiry=datetime(2025, 9, 20, 4, 59, 59, tzinfo=UTC),
            time_zone_id="America/Chicago",
        )
        existing: HistoricalBar = HistoricalBarFactory(
            con_id=contract.con_id,
            timestamp=datetime(2025, 9, 19, 20, 0, tzinfo=UTC),
        )
        client = mocker.Mock(spec=IBKRClient)
        client.request_head_timestamp.return_value = datetime(2025, 6, 7, tzinfo=UTC)
        client.request_historical_bars.return_value = [existing]
        discovery = mocker.Mock(spec=ContractDiscovery)
        discovery.to_ib_contract.return_value = Contract()
        storage = HistoricalStorage(tmp_path)
        storage.register_contract(contract)
        storage.write_bars(contract, [existing])
        downloader = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2025, 6, 7, tzinfo=UTC),
            end=None,
            now=datetime(2026, 8, 26, tzinfo=UTC),
        )

        result = downloader.download([contract])[0]

        assert result.terminal_reason != "fully downloaded"
        client.request_head_timestamp.assert_called_once()
        storage.close()

    def test_contract_range_keeps_two_weeks_before_previous_expiry(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """A later contract includes the two-week roll overlap."""
        first: FuturesContract = FuturesContractFactory(
            con_id=1000,
            symbol="ES",
            expiry=datetime(2026, 6, 20, 4, 59, tzinfo=UTC),
        )
        second: FuturesContract = FuturesContractFactory(
            con_id=1001,
            symbol="ES",
            expiry=datetime(2026, 9, 19, 4, 59, tzinfo=UTC),
        )
        client = mocker.Mock(spec=IBKRClient)
        client.request_head_timestamp.return_value = datetime(2026, 5, 1, tzinfo=UTC)
        client.request_historical_bars.return_value = []
        first_ib_contract = Contract()
        first_ib_contract.conId = first.con_id
        second_ib_contract = Contract()
        second_ib_contract.conId = second.con_id
        discovery = mocker.Mock(spec=ContractDiscovery)
        discovery.to_ib_contract.side_effect = [first_ib_contract, second_ib_contract]
        storage = HistoricalStorage(tmp_path)
        downloader = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2026, 5, 20, tzinfo=UTC),
            end=datetime(2026, 6, 21, tzinfo=UTC),
        )

        downloader.download([first, second])

        requested_ends = [
            call.args[1]
            for call in client.request_historical_bars.call_args_list
            if call.args[0].conId == second.con_id
        ]
        assert requested_ends[-1] == datetime(2026, 6, 8, 21, tzinfo=UTC)
        storage.close()

    def test_first_discovered_contract_derives_prior_quarter_boundary(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """A missing prior contract does not expand downloads to global start."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            local_symbol="ESU4",
            expiry=datetime(2024, 9, 21, 4, 59, 59, tzinfo=UTC),
            time_zone_id="America/Chicago",
        )
        client = mocker.Mock(spec=IBKRClient)
        client.request_head_timestamp.return_value = datetime(2024, 1, 1, tzinfo=UTC)
        client.request_historical_bars.return_value = []
        discovery = mocker.Mock(spec=ContractDiscovery)
        discovery.to_ib_contract.return_value = Contract()
        storage = HistoricalStorage(tmp_path)
        downloader = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2024, 1, 1, tzinfo=UTC),
            end=datetime(2024, 6, 12, tzinfo=UTC),
        )

        downloader.download([contract])

        requested_ends = [
            call.args[1] for call in client.request_historical_bars.call_args_list
        ]
        assert requested_ends == [
            datetime(2024, 6, 12, 21, tzinfo=UTC),
            datetime(2024, 6, 11, 21, tzinfo=UTC),
            datetime(2024, 6, 10, 21, tzinfo=UTC),
        ]
        storage.close()

    def test_daily_requests_align_to_globex_session_close(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """Daily chunks end at complete Globex sessions rather than midnight."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            expiry=datetime(2026, 3, 20, 4, 59, 59, tzinfo=UTC),
            time_zone_id="America/Chicago",
        )
        client = mocker.Mock(spec=IBKRClient)
        client.request_head_timestamp.return_value = datetime(2026, 1, 1, tzinfo=UTC)
        client.request_historical_bars.return_value = []
        discovery = mocker.Mock(spec=ContractDiscovery)
        discovery.to_ib_contract.return_value = Contract()
        storage = HistoricalStorage(tmp_path)
        downloader = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2026, 1, 5, tzinfo=UTC),
            end=datetime(2026, 1, 7, tzinfo=UTC),
        )

        downloader.download([contract])

        requested_ends = [
            call.args[1] for call in client.request_historical_bars.call_args_list
        ]
        assert requested_ends == [
            datetime(2026, 1, 7, 22, tzinfo=UTC),
            datetime(2026, 1, 6, 22, tzinfo=UTC),
            datetime(2026, 1, 5, 22, tzinfo=UTC),
        ]
        storage.close()

    def test_sunday_evening_data_uses_monday_session_close(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """A bound after the Sunday open is covered by Monday's session."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            expiry=datetime(2026, 3, 20, 4, 59, 59, tzinfo=UTC),
            time_zone_id="America/Chicago",
        )
        client = mocker.Mock(spec=IBKRClient)
        client.request_head_timestamp.return_value = datetime(2026, 1, 1, tzinfo=UTC)
        client.request_historical_bars.return_value = []
        discovery = mocker.Mock(spec=ContractDiscovery)
        discovery.to_ib_contract.return_value = Contract()
        storage = HistoricalStorage(tmp_path)
        downloader = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2026, 1, 11, 22, tzinfo=UTC),
            end=datetime(2026, 1, 12, 1, tzinfo=UTC),
        )

        downloader.download([contract])

        requested_ends = [
            call.args[1] for call in client.request_historical_bars.call_args_list
        ]
        assert requested_ends == [datetime(2026, 1, 12, 22, tzinfo=UTC)]
        storage.close()

    def test_friday_after_close_uses_friday_session_close(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """A Friday-night bound does not create an empty Monday request."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            expiry=datetime(2026, 9, 19, 4, 59, 59, tzinfo=UTC),
            time_zone_id="America/Chicago",
        )
        client = mocker.Mock(spec=IBKRClient)
        client.request_head_timestamp.return_value = datetime(2026, 6, 1, tzinfo=UTC)
        client.request_historical_bars.return_value = []
        discovery = mocker.Mock(spec=ContractDiscovery)
        discovery.to_ib_contract.return_value = Contract()
        storage = HistoricalStorage(tmp_path)
        downloader = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2026, 7, 23, 22, tzinfo=UTC),
            end=datetime(2026, 7, 25, tzinfo=UTC),
        )

        downloader.download([contract])

        requested_ends = [
            call.args[1] for call in client.request_historical_bars.call_args_list
        ]
        assert requested_ends == [datetime(2026, 7, 24, 21, tzinfo=UTC)]
        storage.close()

    def test_session_closes_follow_chicago_daylight_saving_time(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """UTC request times shift while local session close remains 16:00."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            expiry=datetime(2026, 3, 21, 4, 59, 59, tzinfo=UTC),
            time_zone_id="America/Chicago",
        )
        client = mocker.Mock(spec=IBKRClient)
        client.request_head_timestamp.return_value = datetime(2026, 3, 1, tzinfo=UTC)
        client.request_historical_bars.return_value = []
        discovery = mocker.Mock(spec=ContractDiscovery)
        discovery.to_ib_contract.return_value = Contract()
        storage = HistoricalStorage(tmp_path)
        downloader = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2026, 3, 6, tzinfo=UTC),
            end=datetime(2026, 3, 10, tzinfo=UTC),
        )

        downloader.download([contract])

        requested_ends = [
            call.args[1] for call in client.request_historical_bars.call_args_list
        ]
        assert requested_ends == [
            datetime(2026, 3, 10, 21, tzinfo=UTC),
            datetime(2026, 3, 9, 21, tzinfo=UTC),
            datetime(2026, 3, 6, 22, tzinfo=UTC),
        ]
        storage.close()

    def test_legacy_midnight_checkpoint_does_not_block_corrective_download(
        self,
        tmp_path: Path,
        mocker: MockerFixture,
    ) -> None:
        """Old partial-session checkpoints do not suppress aligned requests."""
        contract: FuturesContract = FuturesContractFactory(
            con_id=1000,
            expiry=datetime(2026, 3, 20, 4, 59, 59, tzinfo=UTC),
            time_zone_id="America/Chicago",
        )
        existing: HistoricalBar = HistoricalBarFactory(
            con_id=contract.con_id,
            timestamp=datetime(2026, 1, 6, 12, tzinfo=UTC),
        )
        recovered: HistoricalBar = HistoricalBarFactory(
            con_id=contract.con_id,
            timestamp=datetime(2026, 1, 6, 18, tzinfo=UTC),
        )
        client = mocker.Mock(spec=IBKRClient)
        client.request_head_timestamp.return_value = datetime(2026, 1, 1, tzinfo=UTC)
        client.request_historical_bars.side_effect = [[existing, recovered], []]
        discovery = mocker.Mock(spec=ContractDiscovery)
        discovery.to_ib_contract.return_value = Contract()
        storage = HistoricalStorage(tmp_path)
        storage.register_contract(contract)
        storage.write_bars(contract, [existing])
        legacy_key = RequestKey(
            con_id=contract.con_id,
            end=datetime(2026, 1, 7, 4, 59, 59, tzinfo=UTC),
            filter_start=datetime(2026, 1, 6, 4, 59, 59, tzinfo=UTC),
            filter_end=datetime(2026, 1, 7, 4, 59, 59, tzinfo=UTC),
            duration="1 D",
            bar_size="1 min",
            what_to_show="TRADES",
            use_rth=False,
        )
        storage.begin_request(legacy_key)
        storage.complete_request(legacy_key, 360)
        downloader = self._build_downloader(
            client,
            discovery,
            storage,
            start=datetime(2026, 1, 6, tzinfo=UTC),
            end=datetime(2026, 1, 7, tzinfo=UTC),
        )

        result = downloader.download([contract])[0]

        assert result.requests_skipped == 0
        assert result.bars_written == 1
        assert client.request_historical_bars.call_count == 2
        assert storage.coverage(contract.con_id).bar_count == 2
        storage.close()

    def _build_downloader(
        self,
        client: IBKRClient,
        discovery: ContractDiscovery,
        storage: HistoricalStorage,
        *,
        sleeper: object | None = None,
        start: datetime = datetime(2026, 6, 1, tzinfo=UTC),
        end: datetime | None = datetime(2026, 6, 3, tzinfo=UTC),
        now: datetime = datetime(2026, 6, 4, tzinfo=UTC),
    ) -> HistoricalDownloader:
        """Build a downloader with pacing disabled for tests."""
        sleep_callable = sleeper if callable(sleeper) else lambda seconds: None
        return HistoricalDownloader(
            client=client,
            discovery=discovery,
            storage=storage,
            pacer=RequestPacer(minimum_interval=0, maximum_requests=1000),
            config=DownloadConfig(
                start=start,
                end=end,
                max_retries=1,
            ),
            sleeper=sleep_callable,
            now_provider=lambda: now,
        )
