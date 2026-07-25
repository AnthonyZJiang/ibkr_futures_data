"""Synchronous request facade over IBKR's callback-based Python API."""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from itertools import count
from typing import TypeVar, cast

from ibapi.client import EClient
from ibapi.common import BarData
from ibapi.contract import Contract, ContractDetails
from ibapi.wrapper import EWrapper

from .models import HistoricalBar

LOGGER = logging.getLogger(__name__)
T = TypeVar("T")

INFORMATIONAL_ERROR_CODES = {
    2104,
    2106,
    2107,
    2108,
    2158,
}
TRANSIENT_ERROR_CODES = {
    162,
    420,
    527,
    528,
    1100,
    1101,
    1102,
    2103,
    2105,
}


class IBKRRequestError(RuntimeError):
    """An error returned for an IBKR API request."""

    def __init__(self, request_id: int, code: int, message: str) -> None:
        """Initialize the error.

        Args:
            request_id: IBKR request identifier.
            code: IBKR error code.
            message: Human-readable error text.
        """
        super().__init__(f"IBKR request {request_id} failed ({code}): {message}")
        self.request_id = request_id
        self.code = code
        self.message = message

    @property
    def retryable(self) -> bool:
        """Return whether retrying the request can reasonably succeed."""
        return self.code in TRANSIENT_ERROR_CODES and not self.no_data

    @property
    def no_data(self) -> bool:
        """Return whether IBKR explicitly reports an empty historical range."""
        normalized = self.message.casefold()
        return self.code == 165 or (
            self.code == 162
            and ("no data" in normalized or "query returned no data" in normalized)
        )


class IBKRTimeoutError(TimeoutError):
    """Raised when an IBKR callback sequence does not finish in time."""


@dataclass(slots=True)
class _RequestState[T]:
    """Thread-safe completion state for one request."""

    event: threading.Event = field(default_factory=threading.Event)
    values: list[T] = field(default_factory=list)
    error: IBKRRequestError | None = None
    contract_id: int | None = None


class IBKRClient(EWrapper, EClient):  # type: ignore[misc]
    """Official IBKR client with bounded synchronous operations."""

    def __init__(self, timeout: float = 60.0) -> None:
        """Initialize the API client.

        Args:
            timeout: Maximum seconds to wait for each callback sequence.
        """
        EWrapper.__init__(self)
        EClient.__init__(self, self)
        self._timeout = timeout
        self._request_ids = count(1)
        self._states: dict[int, _RequestState[object]] = {}
        self._states_lock = threading.Lock()
        self._connected_event = threading.Event()
        self._network_thread: threading.Thread | None = None

    def connect_and_start(self, host: str, port: int, client_id: int) -> None:
        """Connect to TWS or IB Gateway and start its network loop.

        Args:
            host: TWS or Gateway host.
            port: Configured socket port.
            client_id: Unique API client identifier.

        Raises:
            ConnectionError: If the socket cannot connect.
            IBKRTimeoutError: If TWS does not complete its handshake.
        """
        self.connect(host, port, client_id)
        if not self.isConnected():
            raise ConnectionError(f"Could not connect to IBKR at {host}:{port}")
        self._network_thread = threading.Thread(
            target=self.run,
            name="ibkr-api-network",
            daemon=True,
        )
        self._network_thread.start()
        if not self._connected_event.wait(self._timeout):
            self.disconnect_and_stop()
            raise IBKRTimeoutError("Timed out waiting for the IBKR connection handshake")

    def disconnect_and_stop(self) -> None:
        """Disconnect and briefly wait for the network thread to stop."""
        if self.isConnected():
            self.disconnect()
        if self._network_thread is not None:
            self._network_thread.join(timeout=2.0)
            self._network_thread = None
        self._connected_event.clear()

    def set_market_data_type(self, market_data_type: int) -> None:
        """Select live, frozen, delayed, or delayed-frozen market data.

        Args:
            market_data_type: IBKR market data type number (1 through 4).
        """
        if market_data_type not in {1, 2, 3, 4}:
            raise ValueError("market_data_type must be between 1 and 4")
        self.reqMarketDataType(market_data_type)

    def request_contract_details(self, contract: Contract) -> list[ContractDetails]:
        """Resolve all contract details matching a query.

        Args:
            contract: Partially specified IBKR contract.

        Returns:
            Matching contract details.
        """
        request_id, state = self._new_state(ContractDetails)
        self.reqContractDetails(request_id, contract)
        return self._wait(request_id, state, "contract details")

    def request_head_timestamp(
        self,
        contract: Contract,
        what_to_show: str = "TRADES",
        use_rth: bool = False,
    ) -> datetime:
        """Find the earliest historical timestamp available from IBKR.

        Args:
            contract: Fully resolved IBKR contract.
            what_to_show: Historical data category.
            use_rth: Whether to restrict data to regular trading hours.

        Returns:
            Earliest available timestamp in UTC.
        """
        request_id, state = self._new_state(datetime)
        self.reqHeadTimeStamp(
            request_id,
            contract,
            what_to_show,
            int(use_rth),
            2,
        )
        try:
            values = self._wait(request_id, state, "head timestamp")
        finally:
            self.cancelHeadTimeStamp(request_id)
        if not values:
            raise IBKRRequestError(request_id, 165, "No head timestamp returned")
        return values[0]

    def request_historical_bars(
        self,
        contract: Contract,
        end: datetime,
        duration: str = "1 D",
        bar_size: str = "1 min",
        what_to_show: str = "TRADES",
        use_rth: bool = False,
    ) -> list[HistoricalBar]:
        """Request one bounded historical bar chunk.

        Args:
            contract: Fully resolved IBKR futures contract.
            end: Exclusive-ish request end timestamp in UTC.
            duration: IBKR duration string.
            bar_size: IBKR bar size.
            what_to_show: Historical data category.
            use_rth: Whether to restrict data to regular trading hours.

        Returns:
            Historical bars sorted by timestamp.
        """
        if end.tzinfo is None:
            raise ValueError("end must be timezone-aware")
        request_id, state = self._new_state(HistoricalBar)
        state.contract_id = int(contract.conId)
        end_utc = end.astimezone(UTC).strftime("%Y%m%d-%H:%M:%S")
        self.reqHistoricalData(
            request_id,
            contract,
            end_utc,
            duration,
            bar_size,
            what_to_show,
            int(use_rth),
            2,
            False,
            [],
        )
        try:
            values = self._wait(request_id, state, "historical bars")
        except IBKRTimeoutError:
            self.cancelHistoricalData(request_id)
            raise
        return sorted(values, key=lambda bar: bar.timestamp)

    def nextValidId(self, orderId: int) -> None:  # noqa: N802
        """Receive completion of the connection handshake."""
        del orderId
        self._connected_event.set()

    def contractDetails(self, reqId: int, contractDetails: ContractDetails) -> None:  # noqa: N802
        """Receive one contract-details result."""
        self._append_value(reqId, contractDetails)

    def contractDetailsEnd(self, reqId: int) -> None:  # noqa: N802
        """Complete a contract-details request."""
        self._complete(reqId)

    def headTimestamp(self, reqId: int, headTimestamp: str) -> None:  # noqa: N802
        """Receive the earliest available timestamp."""
        try:
            timestamp = datetime.fromtimestamp(int(headTimestamp), tz=UTC)
        except (TypeError, ValueError, OSError) as exc:
            self._set_error(reqId, IBKRRequestError(reqId, -1, f"Invalid timestamp: {exc}"))
            return
        self._append_value(reqId, timestamp)
        self._complete(reqId)

    def historicalData(self, reqId: int, bar: BarData) -> None:  # noqa: N802
        """Receive one historical bar."""
        try:
            timestamp = datetime.fromtimestamp(int(bar.date), tz=UTC)
            historical_bar = HistoricalBar(
                con_id=self._contract_id_for_request(reqId),
                timestamp=timestamp,
                open=float(bar.open),
                high=float(bar.high),
                low=float(bar.low),
                close=float(bar.close),
                volume=Decimal(str(bar.volume)),
                wap=Decimal(str(bar.average)),
                bar_count=int(bar.barCount),
            )
        except (TypeError, ValueError, OSError) as exc:
            self._set_error(reqId, IBKRRequestError(reqId, -1, f"Invalid bar: {exc}"))
            return
        self._append_value(reqId, historical_bar)

    def historicalDataEnd(self, reqId: int, start: str, end: str) -> None:  # noqa: N802
        """Complete a historical-bars request."""
        del start, end
        self._complete(reqId)

    def error(
        self,
        reqId: int,
        errorCode: int,
        errorString: str,
        advancedOrderRejectJson: str = "",
    ) -> None:
        """Receive an IBKR error or status message."""
        del advancedOrderRejectJson
        if errorCode in INFORMATIONAL_ERROR_CODES:
            LOGGER.info("IBKR status %s: %s", errorCode, errorString)
            return
        error = IBKRRequestError(reqId, errorCode, errorString)
        if reqId >= 0:
            self._set_error(reqId, error)
            return
        LOGGER.warning("%s", error)
        if errorCode in TRANSIENT_ERROR_CODES:
            with self._states_lock:
                states = list(self._states.values())
            for state in states:
                state.error = error
                state.event.set()

    def _new_state(self, value_type: type[T]) -> tuple[int, _RequestState[T]]:
        """Create and register request state."""
        del value_type
        request_id = next(self._request_ids)
        state: _RequestState[T] = _RequestState()
        with self._states_lock:
            self._states[request_id] = cast(_RequestState[object], state)
        return request_id, state

    def _wait(
        self,
        request_id: int,
        state: _RequestState[T],
        operation: str,
    ) -> list[T]:
        """Wait for request completion and unregister its state."""
        completed = state.event.wait(self._timeout)
        with self._states_lock:
            self._states.pop(request_id, None)
        if not completed:
            raise IBKRTimeoutError(f"Timed out waiting for {operation} request {request_id}")
        if state.error is not None:
            raise state.error
        return state.values

    def _append_value(self, request_id: int, value: object) -> None:
        """Append a callback value when the request is still active."""
        with self._states_lock:
            state = self._states.get(request_id)
        if state is not None:
            state.values.append(value)

    def _complete(self, request_id: int) -> None:
        """Signal request completion."""
        with self._states_lock:
            state = self._states.get(request_id)
        if state is not None:
            state.event.set()

    def _set_error(self, request_id: int, error: IBKRRequestError) -> None:
        """Store a request error and release its waiter."""
        with self._states_lock:
            state = self._states.get(request_id)
        if state is not None:
            state.error = error
            state.event.set()

    def _contract_id_for_request(self, request_id: int) -> int:
        """Return the contract ID associated with a historical request."""
        with self._states_lock:
            state = self._states.get(request_id)
        if state is None:
            raise ValueError(f"Unknown historical request {request_id}")
        contract_id = state.contract_id
        if contract_id is None:
            raise ValueError(f"Historical request {request_id} has no contract ID")
        return contract_id
