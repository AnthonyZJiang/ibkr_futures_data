"""Paced, resumable historical futures download orchestration."""

from __future__ import annotations

import calendar
import logging
import time
from collections import deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import TypeVar
from zoneinfo import ZoneInfo

from ibapi.contract import Contract

from .contracts import ContractDiscovery
from .ibkr_client import IBKRClient, IBKRRequestError, IBKRTimeoutError
from .models import DownloadResult, FuturesContract, HistoricalBar
from .storage import HistoricalStorage, RequestKey

LOGGER = logging.getLogger(__name__)
R = TypeVar("R")
CONTRACT_ROLL_OVERLAP = timedelta(days=14)
SESSION_CLOSE_HOUR = 16


@dataclass(frozen=True, slots=True)
class DownloadConfig:
    """Configuration for historical requests."""

    start: datetime | None = None
    end: datetime | None = None
    duration: str = "1 D"
    bar_size: str = "1 min"
    what_to_show: str = "TRADES"
    use_rth: bool = False
    max_retries: int = 3
    retry_base_seconds: float = 15.0

    def __post_init__(self) -> None:
        """Validate downloader configuration."""
        if self.start is not None and self.start.tzinfo is None:
            raise ValueError("start must be timezone-aware")
        if self.end is not None and self.end.tzinfo is None:
            raise ValueError("end must be timezone-aware")
        if self.start is not None and self.end is not None and self.start >= self.end:
            raise ValueError("start must be earlier than end")
        if self.max_retries < 0:
            raise ValueError("max_retries cannot be negative")
        if self.retry_base_seconds < 15:
            raise ValueError("retry_base_seconds must be at least 15")


class RequestPacer:
    """Enforce spacing and a rolling request-window ceiling."""

    def __init__(
        self,
        minimum_interval: float = 11.0,
        maximum_requests: int = 55,
        window_seconds: float = 600.0,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        """Initialize the pacing limiter.

        Args:
            minimum_interval: Minimum seconds between historical requests.
            maximum_requests: Maximum requests allowed in the rolling window.
            window_seconds: Rolling window width in seconds.
            clock: Monotonic time provider.
            sleeper: Blocking sleep operation.
        """
        if minimum_interval < 0:
            raise ValueError("minimum_interval cannot be negative")
        if maximum_requests <= 0:
            raise ValueError("maximum_requests must be positive")
        if window_seconds <= 0:
            raise ValueError("window_seconds must be positive")
        self._minimum_interval = minimum_interval
        self._maximum_requests = maximum_requests
        self._window_seconds = window_seconds
        self._clock = clock
        self._sleeper = sleeper
        self._requests: deque[float] = deque()

    def wait(self) -> None:
        """Wait until one historical request is pacing-safe."""
        now = self._clock()
        self._discard_expired(now)
        delays = [0.0]
        if self._requests:
            delays.append(self._requests[-1] + self._minimum_interval - now)
        if len(self._requests) >= self._maximum_requests:
            delays.append(self._requests[0] + self._window_seconds - now)
        delay = max(delays)
        if delay > 0:
            self._sleeper(delay)
            now = self._clock()
            self._discard_expired(now)
        self._requests.append(now)

    def _discard_expired(self, now: float) -> None:
        """Remove request times outside the rolling window."""
        cutoff = now - self._window_seconds
        while self._requests and self._requests[0] <= cutoff:
            self._requests.popleft()


class HistoricalDownloader:
    """Download each dated futures contract backward in one-day chunks."""

    def __init__(
        self,
        client: IBKRClient,
        discovery: ContractDiscovery,
        storage: HistoricalStorage,
        pacer: RequestPacer,
        config: DownloadConfig,
        sleeper: Callable[[float], None] = time.sleep,
        now_provider: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        """Initialize the downloader and its external boundaries."""
        self._client = client
        self._discovery = discovery
        self._storage = storage
        self._pacer = pacer
        self._config = config
        self._sleeper = sleeper
        self._now_provider = now_provider

    def download(self, contracts: list[FuturesContract]) -> list[DownloadResult]:
        """Download all supplied contracts sequentially.

        Args:
            contracts: Resolved dated futures contracts.

        Returns:
            Per-contract coverage summaries.
        """
        results: list[DownloadResult] = []
        effective_end = self._config.end or self._now_provider()
        for contract in contracts:
            self._storage.register_contract(contract)
            if self._outside_configured_bounds(contract, effective_end):
                LOGGER.info("%s: outside configured bounds; skipping", contract.local_symbol)
                results.append(self._outside_bounds_result(contract))
                continue
            results.append(self._download_contract(contract, effective_end))
        return results

    def _outside_configured_bounds(
        self,
        contract: FuturesContract,
        effective_end: datetime,
    ) -> bool:
        """Return whether a contract's active range misses configured bounds."""
        if self._config.start is not None and contract.expiry <= self._config.start:
            return True
        active_start = self._previous_quarter_expiry(contract) - CONTRACT_ROLL_OVERLAP
        return active_start >= effective_end

    def _outside_bounds_result(self, contract: FuturesContract) -> DownloadResult:
        """Build a result for a contract skipped without an IBKR history request."""
        coverage = self._storage.coverage(contract.con_id)
        return DownloadResult(
            contract=contract,
            requests_completed=0,
            requests_skipped=0,
            bars_written=0,
            earliest_bar=coverage.earliest,
            latest_bar=coverage.latest,
            terminal_reason="outside configured bounds",
        )

    def _download_contract(
        self,
        contract: FuturesContract,
        effective_end: datetime,
    ) -> DownloadResult:
        """Download one contract until its discovered history boundary."""
        ib_contract = self._discovery.to_ib_contract(contract)
        head = self._storage.head(contract.con_id)
        if head is None:
            try:
                head = self._request_head_with_retry(ib_contract)
            except (IBKRRequestError, IBKRTimeoutError) as exc:
                LOGGER.error("%s: cannot discover earliest data: %s", contract.local_symbol, exc)
                coverage = self._storage.coverage(contract.con_id)
                return DownloadResult(
                    contract=contract,
                    requests_completed=0,
                    requests_skipped=0,
                    bars_written=0,
                    earliest_bar=coverage.earliest,
                    latest_bar=coverage.latest,
                    terminal_reason=str(exc),
                )
            self._storage.store_head(contract.con_id, head)

        configured_start = self._config.start or head
        previous_expiry = self._previous_quarter_expiry(contract)
        lower_bounds = [
            head,
            configured_start.astimezone(UTC),
            previous_expiry - CONTRACT_ROLL_OVERLAP,
        ]
        lower_bound = max(lower_bounds)
        upper_bound = min(effective_end.astimezone(UTC), contract.expiry)
        cursor = self._initial_session_close(contract, upper_bound)
        completed = 0
        skipped = 0
        written = 0
        terminal_reason = "earliest available data reached"
        latest_before = self._storage.coverage(contract.con_id).latest
        newest_session = True

        if self._is_expired_and_complete(
            contract,
            effective_end,
            lower_bound,
            upper_bound,
        ):
            LOGGER.info("%s: expired and fully downloaded; skipping", contract.local_symbol)
            coverage = self._storage.coverage(contract.con_id)
            return DownloadResult(
                contract=contract,
                requests_completed=0,
                requests_skipped=0,
                bars_written=0,
                earliest_bar=coverage.earliest,
                latest_bar=coverage.latest,
                terminal_reason="fully downloaded",
            )

        LOGGER.info(
            "%s: downloading from %s back to %s",
            contract.local_symbol,
            cursor.isoformat(),
            lower_bound.isoformat(),
        )
        while cursor > lower_bound:
            previous_cursor = self._previous_session_close(contract, cursor)
            request_start = max(lower_bound, previous_cursor)
            request_end = cursor
            request_filter_end = min(cursor, upper_bound)
            request_duration = self._config.duration
            if (
                newest_session
                and self._config.end is None
                and latest_before is not None
                and contract.expiry > effective_end
                and latest_before >= previous_cursor
                and latest_before < upper_bound
            ):
                request_start = max(latest_before, lower_bound)
                request_end = upper_bound
                request_filter_end = request_end
                request_duration = self._format_duration(request_end - request_start)
            key = RequestKey(
                con_id=contract.con_id,
                end=request_end,
                filter_start=request_start,
                filter_end=request_filter_end,
                duration=request_duration,
                bar_size=self._config.bar_size,
                what_to_show=self._config.what_to_show,
                use_rth=self._config.use_rth,
            )
            if self._storage.is_request_complete(key):
                skipped += 1
                cursor = previous_cursor
                newest_session = False
                continue
            try:
                bars = self._request_bars_with_retry(ib_contract, key)
            except IBKRRequestError as exc:
                if exc.no_data:
                    self._storage.complete_request(key, 0)
                    completed += 1
                    cursor = previous_cursor
                    newest_session = False
                    continue
                terminal_reason = str(exc)
                LOGGER.error("%s: stopping after %s", contract.local_symbol, exc)
                break
            except IBKRTimeoutError as exc:
                terminal_reason = str(exc)
                LOGGER.error("%s: stopping after timeout: %s", contract.local_symbol, exc)
                break
            bounded = self._within_bounds(bars, lower_bound, request_filter_end)
            written += self._storage.write_bars(contract, bounded)
            self._storage.complete_request(key, len(bars))
            completed += 1
            LOGGER.info(
                "%s: request ending %s returned %d bars",
                contract.local_symbol,
                request_end.date().isoformat(),
                len(bars),
            )
            cursor = previous_cursor
            newest_session = False

        coverage = self._storage.coverage(contract.con_id)
        return DownloadResult(
            contract=contract,
            requests_completed=completed,
            requests_skipped=skipped,
            bars_written=written,
            earliest_bar=coverage.earliest,
            latest_bar=coverage.latest,
            terminal_reason=terminal_reason,
        )

    def _iter_expected_keys(
        self,
        contract: FuturesContract,
        upper_bound: datetime,
        lower_bound: datetime,
    ) -> Iterable[RequestKey]:
        """Yield the per-session request keys covering a contract's range."""
        cursor = self._initial_session_close(contract, upper_bound)
        while cursor > lower_bound:
            previous_cursor = self._previous_session_close(contract, cursor)
            yield RequestKey(
                con_id=contract.con_id,
                end=cursor,
                filter_start=max(lower_bound, previous_cursor),
                filter_end=min(cursor, upper_bound),
                duration=self._config.duration,
                bar_size=self._config.bar_size,
                what_to_show=self._config.what_to_show,
                use_rth=self._config.use_rth,
            )
            cursor = previous_cursor

    def _is_expired_and_complete(
        self,
        contract: FuturesContract,
        effective_end: datetime,
        lower_bound: datetime,
        upper_bound: datetime,
    ) -> bool:
        """Return whether an expired contract was already fully downloaded.

        A contract is only considered complete when every session request key
        across its range is persisted as complete (including verified-empty
        sessions) and it has cached bars, so an expired but never-downloaded
        contract is never skipped.
        """
        if contract.expiry > effective_end:
            return False
        coverage = self._storage.coverage(contract.con_id)
        if coverage.latest is None:
            return False
        keys = list(
            self._iter_expected_keys(contract, upper_bound, lower_bound)
        )
        if not keys:
            return False
        return all(self._storage.is_request_complete(key) for key in keys)

    def _previous_quarter_expiry(self, contract: FuturesContract) -> datetime:
        """Return the prior quarterly contract's standard expiration."""
        time_zone = ZoneInfo(contract.time_zone_id)
        localized_expiry = contract.expiry.astimezone(time_zone)
        month_index = localized_expiry.year * 12 + localized_expiry.month - 1 - 3
        year, zero_based_month = divmod(month_index, 12)
        month = zero_based_month + 1
        fridays = [
            week[calendar.FRIDAY]
            for week in calendar.monthcalendar(year, month)
            if week[calendar.FRIDAY] != 0
        ]
        return datetime(
            year,
            month,
            fridays[2],
            23,
            59,
            59,
            tzinfo=time_zone,
        ).astimezone(UTC)

    def _initial_session_close(
        self,
        contract: FuturesContract,
        upper_bound: datetime,
    ) -> datetime:
        """Return a session close that covers the requested upper boundary."""
        time_zone = ZoneInfo(contract.time_zone_id)
        localized_upper = upper_bound.astimezone(time_zone)
        local_date = localized_upper.date()
        if upper_bound == contract.expiry:
            while local_date.weekday() >= 5:
                local_date -= timedelta(days=1)
            return self._session_close(local_date, time_zone)

        candidate = self._session_close(local_date, time_zone)
        if local_date.weekday() >= 5:
            if (
                local_date.weekday() == 6
                and localized_upper.hour >= SESSION_CLOSE_HOUR + 1
            ):
                local_date += timedelta(days=1)
                return self._session_close(local_date, time_zone)
            while local_date.weekday() >= 5:
                local_date -= timedelta(days=1)
            return self._session_close(local_date, time_zone)
        if (
            localized_upper.hour >= SESSION_CLOSE_HOUR + 1
            and local_date.weekday() != calendar.FRIDAY
        ):
            local_date += timedelta(days=1)
            while local_date.weekday() >= 5:
                local_date += timedelta(days=1)
            candidate = self._session_close(local_date, time_zone)
        return candidate

    def _previous_session_close(
        self,
        contract: FuturesContract,
        cursor: datetime,
    ) -> datetime:
        """Return the prior weekday's session close in the contract timezone."""
        time_zone = ZoneInfo(contract.time_zone_id)
        local_date = cursor.astimezone(time_zone).date() - timedelta(days=1)
        while local_date.weekday() >= 5:
            local_date -= timedelta(days=1)
        return self._session_close(local_date, time_zone)

    def _session_close(self, local_date: date, time_zone: ZoneInfo) -> datetime:
        """Build a UTC session-close timestamp from a local calendar date."""
        return datetime(
            local_date.year,
            local_date.month,
            local_date.day,
            SESSION_CLOSE_HOUR,
            tzinfo=time_zone,
        ).astimezone(UTC)

    def _request_head_with_retry(self, contract: Contract) -> datetime:
        """Request a head timestamp with pacing and bounded retry."""
        return self._retry(
            lambda: self._client.request_head_timestamp(
                contract,
                self._config.what_to_show,
                self._config.use_rth,
            ),
            request_key=None,
        )

    def _request_bars_with_retry(
        self,
        contract: Contract,
        key: RequestKey,
    ) -> list[HistoricalBar]:
        """Request one bar chunk with durable attempt tracking."""
        return self._retry(
            lambda: self._client.request_historical_bars(
                contract,
                key.end,
                key.duration,
                key.bar_size,
                key.what_to_show,
                key.use_rth,
            ),
            request_key=key,
        )

    def _retry(
        self,
        operation: Callable[[], R],
        request_key: RequestKey | None,
    ) -> R:
        """Execute a paced request and retry only transient failures."""
        attempts = self._config.max_retries + 1
        for attempt in range(attempts):
            if request_key is not None:
                self._storage.begin_request(request_key)
            self._pacer.wait()
            try:
                return operation()
            except IBKRRequestError as exc:
                if request_key is not None:
                    self._storage.fail_request(request_key, exc.code, exc.message)
                if not exc.retryable or attempt == attempts - 1:
                    raise
                self._sleep_before_retry(attempt, exc)
            except IBKRTimeoutError as exc:
                if request_key is not None:
                    self._storage.fail_request(request_key, None, str(exc))
                if attempt == attempts - 1:
                    raise
                self._sleep_before_retry(attempt, exc)
        raise RuntimeError("unreachable retry state")

    def _sleep_before_retry(self, attempt: int, error: Exception) -> None:
        """Apply the IBKR identical-request delay and exponential backoff."""
        delay = self._config.retry_base_seconds * (2**attempt)
        LOGGER.warning("Retrying after %.1f seconds: %s", delay, error)
        self._sleeper(delay)

    def _within_bounds(
        self,
        bars: list[HistoricalBar],
        lower_bound: datetime,
        upper_bound: datetime,
    ) -> list[HistoricalBar]:
        """Filter IBKR's boundary bars to the requested UTC interval."""
        return [
            bar
            for bar in bars
            if lower_bound <= bar.timestamp < upper_bound
        ]

    def _format_duration(self, span: timedelta) -> str:
        """Format an IBKR duration string for an intraday gap request."""
        seconds = max(int(span.total_seconds()), 60)
        return f"{seconds} S"
