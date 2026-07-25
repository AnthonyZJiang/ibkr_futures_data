"""Shared factories for downloader tests."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import factory

from ibkr_future_data.models import FutureContract, HistoricalBar


class FutureContractFactory(factory.Factory[FutureContract]):
    """Build valid futures contracts for tests."""

    class Meta:
        """Configure the produced model."""

        model = FutureContract

    con_id = factory.Sequence(lambda number: 1000 + number)
    symbol = "ES"
    local_symbol = factory.Sequence(lambda number: f"ESM{number}")
    expiry = factory.LazyFunction(lambda: datetime(2026, 6, 19, 23, 59, tzinfo=UTC))
    exchange = "CME"
    currency = "USD"
    multiplier = "50"
    trading_class = "ES"
    time_zone_id = "US/Central"


class HistoricalBarFactory(factory.Factory[HistoricalBar]):
    """Build valid one-minute historical bars for tests."""

    class Meta:
        """Configure the produced model."""

        model = HistoricalBar

    con_id = 1000
    timestamp = factory.LazyFunction(lambda: datetime(2026, 6, 1, 14, 45, tzinfo=UTC))
    open = 5300.0
    high = 5302.0
    low = 5299.0
    close = 5301.0
    volume = Decimal("100")
    wap = Decimal("5300.5")
    bar_count = 42
