"""Tests for the official IBKR callback adapter."""

from __future__ import annotations

from datetime import UTC, datetime

from ibapi.common import BarData
from ibapi.contract import Contract, ContractDetails
from pytest_mock import MockerFixture

from ibkr_futures_data.ibkr_client import IBKRClient, IBKRRequestError, IBKRTimeoutError


class CallbackDriver:
    """Synchronously emit representative IBKR callbacks."""

    def __init__(self, client: IBKRClient) -> None:
        """Store the callback receiver."""
        self._client = client

    def contract_request(self, request_id: int, contract: Contract) -> None:
        """Return one contract details object and completion."""
        details = ContractDetails()
        details.contract = contract
        self._client.contractDetails(request_id, details)
        self._client.contractDetailsEnd(request_id)

    def head_request(
        self,
        request_id: int,
        contract: Contract,
        what_to_show: str,
        use_rth: int,
        format_date: int,
    ) -> None:
        """Return a Unix head timestamp."""
        del contract, what_to_show, use_rth, format_date
        self._client.headTimestamp(request_id, "1780310700")

    def historical_request(self, request_id: int, *arguments: object) -> None:
        """Return one valid historical bar and completion."""
        del arguments
        bar = BarData()
        bar.date = "1780310700"
        bar.open = 5300.0
        bar.high = 5302.0
        bar.low = 5299.0
        bar.close = 5301.0
        bar.volume = 100
        bar.average = 5300.5
        bar.barCount = 20
        self._client.historicalData(request_id, bar)
        self._client.historicalDataEnd(request_id, "", "")

    def failed_contract_request(self, request_id: int, contract: Contract) -> None:
        """Return a request-scoped API error."""
        del contract
        self._client.error(request_id, 200, "No security definition")


class TestIBKRClient:
    """Verify callback sequences become bounded synchronous results."""

    def test_contract_details_complete_as_list(self, mocker: MockerFixture) -> None:
        """All details callbacks are returned after the end callback."""
        client = IBKRClient(timeout=0.1)
        driver = CallbackDriver(client)
        mocker.patch.object(client, "reqContractDetails", side_effect=driver.contract_request)
        contract = Contract()
        contract.symbol = "ES"

        details = client.request_contract_details(contract)

        assert len(details) == 1
        assert details[0].contract.symbol == "ES"

    def test_head_timestamp_is_utc_and_cancelled(self, mocker: MockerFixture) -> None:
        """Epoch callbacks are normalized to UTC and cancelled afterward."""
        client = IBKRClient(timeout=0.1)
        driver = CallbackDriver(client)
        request = mocker.patch.object(
            client,
            "reqHeadTimeStamp",
            side_effect=driver.head_request,
        )
        cancel = mocker.patch.object(client, "cancelHeadTimeStamp")

        timestamp = client.request_head_timestamp(Contract())

        assert timestamp == datetime(2026, 6, 1, 10, 45, tzinfo=UTC)
        request_id, _, what_to_show, use_rth, format_date = request.call_args.args
        assert (what_to_show, use_rth, format_date) == ("TRADES", 0, 2)
        cancel.assert_called_once_with(request_id)

    def test_historical_callback_builds_domain_bar(self, mocker: MockerFixture) -> None:
        """Raw BarData is converted to a contract-tagged UTC bar."""
        client = IBKRClient(timeout=0.1)
        driver = CallbackDriver(client)
        request = mocker.patch.object(
            client,
            "reqHistoricalData",
            side_effect=driver.historical_request,
        )
        contract = Contract()
        contract.conId = 456

        bars = client.request_historical_bars(
            contract,
            datetime(2026, 6, 2, tzinfo=UTC),
        )

        assert len(bars) == 1
        assert bars[0].con_id == 456
        assert bars[0].timestamp == datetime(2026, 6, 1, 10, 45, tzinfo=UTC)
        assert (bars[0].open, bars[0].high, bars[0].low, bars[0].close) == (
            5300.0,
            5302.0,
            5299.0,
            5301.0,
        )
        assert (bars[0].volume, bars[0].wap, bars[0].bar_count) == (100, 5300.5, 20)
        (
            _,
            sent_contract,
            end,
            duration,
            bar_size,
            what_to_show,
            use_rth,
            format_date,
            keep_up_to_date,
            chart_options,
        ) = request.call_args.args
        assert sent_contract is contract
        assert (end, duration, bar_size, what_to_show) == (
            "20260602-00:00:00",
            "1 D",
            "1 min",
            "TRADES",
        )
        assert (use_rth, format_date, keep_up_to_date, chart_options) == (0, 2, False, [])

    def test_historical_timeout_cancels_request(self, mocker: MockerFixture) -> None:
        """An incomplete callback sequence is bounded and cancelled."""
        client = IBKRClient(timeout=0)
        request = mocker.patch.object(client, "reqHistoricalData")
        cancel = mocker.patch.object(client, "cancelHistoricalData")
        contract = Contract()
        contract.conId = 456

        try:
            client.request_historical_bars(
                contract,
                datetime(2026, 6, 2, tzinfo=UTC),
            )
        except IBKRTimeoutError:
            pass
        else:
            raise AssertionError("Expected an IBKRTimeoutError")

        request_id = request.call_args.args[0]
        cancel.assert_called_once_with(request_id)

    def test_request_error_is_raised_to_caller(self, mocker: MockerFixture) -> None:
        """Request-scoped errors terminate the synchronous wait."""
        client = IBKRClient(timeout=0.1)
        driver = CallbackDriver(client)
        mocker.patch.object(
            client,
            "reqContractDetails",
            side_effect=driver.failed_contract_request,
        )

        try:
            client.request_contract_details(Contract())
        except IBKRRequestError as exc:
            assert exc.code == 200
            assert exc.retryable is False
        else:
            raise AssertionError("Expected an IBKRRequestError")
