"""Domain models for futures contracts and historical bars."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal


@dataclass(frozen=True, slots=True)
class FuturesContract:
    """A canonical IBKR futures contract.

    Args:
        con_id: IBKR's unique contract identifier.
        symbol: Root symbol, such as ES or NQ.
        local_symbol: Exchange contract symbol, such as ESU6.
        expiry: Contract expiration timestamp in UTC.
        exchange: Exchange used for API requests.
        currency: Contract currency.
        multiplier: Point-value multiplier.
        trading_class: IBKR trading class.
        time_zone_id: Exchange timezone reported by IBKR.
    """

    con_id: int
    symbol: str
    local_symbol: str
    expiry: datetime
    exchange: str
    currency: str
    multiplier: str
    trading_class: str
    time_zone_id: str

    def __post_init__(self) -> None:
        """Validate the contract."""
        if self.con_id <= 0:
            raise ValueError("con_id must be positive")
        if self.expiry.tzinfo is None:
            raise ValueError("expiry must be timezone-aware")


@dataclass(frozen=True, slots=True)
class HistoricalBar:
    """One normalized historical OHLCV bar."""

    con_id: int
    timestamp: datetime
    open: float
    high: float
    low: float
    close: float
    volume: Decimal
    wap: Decimal
    bar_count: int

    def __post_init__(self) -> None:
        """Validate and normalize assumptions at the domain boundary."""
        if self.timestamp.tzinfo is None:
            raise ValueError("timestamp must be timezone-aware")
        if self.timestamp.utcoffset() != UTC.utcoffset(self.timestamp):
            raise ValueError("timestamp must be in UTC")
        if self.high < self.low:
            raise ValueError("bar high cannot be lower than bar low")
        if self.volume < 0:
            raise ValueError("volume cannot be negative")


@dataclass(frozen=True, slots=True)
class DownloadResult:
    """Coverage summary for one downloaded contract."""

    contract: FuturesContract
    requests_completed: int
    requests_skipped: int
    bars_written: int
    earliest_bar: datetime | None
    latest_bar: datetime | None
    terminal_reason: str
