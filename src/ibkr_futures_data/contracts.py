"""Futures contract discovery and IBKR contract conversion."""

from __future__ import annotations

import calendar
import logging
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from ibapi.contract import Contract, ContractDetails

from .ibkr_client import IBKRClient, IBKRRequestError
from .models import FuturesContract

EXPECTED_MULTIPLIERS = {"ES": "50", "NQ": "20"}
CONTRACT_ROLL_OVERLAP = timedelta(days=14)
LOGGER = logging.getLogger(__name__)


class ContractDiscovery:
    """Resolve dated ES and NQ futures through IBKR contract details."""

    def __init__(
        self,
        client: IBKRClient,
        exchange: str = "CME",
        now_provider: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        """Initialize contract discovery.

        Args:
            client: Connected IBKR API client.
            exchange: Exchange filter used for contract queries.
            now_provider: Current UTC time provider.
        """
        self._client = client
        self._exchange = exchange
        self._now_provider = now_provider

    def discover(
        self,
        symbols: tuple[str, ...],
        cached: Mapping[str, list[FuturesContract]] | None = None,
        refresh: bool = False,
    ) -> list[FuturesContract]:
        """Discover dated futures, reusing already-cached contract details.

        Args:
            symbols: Futures root symbols.
            cached: Contracts already persisted, keyed by upper-cased root.
            refresh: Re-query IBKR for every contract, including cached ones.

        Returns:
            Unique dated contracts ordered by symbol and expiration.
        """
        cached = cached or {}
        result: dict[int, FuturesContract] = {}
        for raw_symbol in symbols:
            symbol = raw_symbol.upper()
            known = cached.get(symbol, [])
            if refresh:
                known_by_id = {c.con_id: c for c in known}
                for found in self._discover_symbol(symbol):
                    known_by_id[found.con_id] = found
                result.update(known_by_id)
            elif known:
                known_by_id = {c.con_id: c for c in known}
                known_expiries = {c.expiry for c in known}
                if self._needs_new_contract(known):
                    newest = max(known, key=lambda c: c.expiry)
                    for found in self._discover_next(symbol, newest.expiry):
                        if found.expiry not in known_expiries:
                            known_by_id.setdefault(found.con_id, found)
                            known_expiries.add(found.expiry)
                result.update(known_by_id)
            else:
                result.update({c.con_id: c for c in self._discover_symbol(symbol)})
        return sorted(result.values(), key=lambda item: (item.symbol, item.expiry))

    def _discover_symbol(self, symbol: str) -> list[FuturesContract]:
        """Discover every dated contract IBKR holds for one symbol."""
        contracts: dict[int, FuturesContract] = {}
        try:
            self._add_matches(contracts, symbol, self._contract_query(symbol))
        except IBKRRequestError as exc:
            if exc.code not in {166, 200}:
                raise
            LOGGER.warning("%s broad contract query failed: %s", symbol, exc)
        for contract_month in self._candidate_contract_months():
            try:
                self._add_matches(
                    contracts,
                    symbol,
                    self._contract_query(symbol, contract_month),
                )
            except IBKRRequestError as exc:
                if exc.code not in {166, 200}:
                    raise
                LOGGER.warning(
                    "%s %s could not be resolved: %s",
                    symbol,
                    contract_month,
                    exc,
                )
        return list(contracts.values())

    def _needs_new_contract(self, known: list[FuturesContract]) -> bool:
        """Return whether the front contract is near expiry and a new quarter
        should be probed for.

        A symbol needs its next quarterly contract once its newest cached
        contract approaches the roll window, since the next contract's data
        overlaps the tail of the front contract.
        """
        newest_expiry = max(c.expiry for c in known)
        return newest_expiry - CONTRACT_ROLL_OVERLAP <= self._now_provider()

    def _discover_next(
        self,
        symbol: str,
        after_expiry: datetime,
    ) -> list[FuturesContract]:
        """Discover the single contract expiring just after a given date."""
        contracts: dict[int, FuturesContract] = {}
        contract_month = self._next_quarter_month(after_expiry)
        try:
            self._add_matches(
                contracts,
                symbol,
                self._contract_query(symbol, contract_month),
            )
        except IBKRRequestError as exc:
            if exc.code not in {166, 200}:
                raise
            LOGGER.warning(
                "%s %s could not be resolved: %s",
                symbol,
                contract_month,
                exc,
            )
        return list(contracts.values())

    def _next_quarter_month(self, after: datetime) -> str:
        """Return the first quarterly contract month strictly after a date."""
        month_index = after.year * 12 + after.month - 1 + 1
        for candidate in range(month_index, month_index + 12):
            year, zero_based_month = divmod(candidate, 12)
            month = zero_based_month + 1
            if month in {3, 6, 9, 12}:
                return f"{year:04d}{month:02d}"
        raise AssertionError("no quarterly month found")

    def to_ib_contract(self, contract: FuturesContract) -> Contract:
        """Convert the domain contract to a fully qualified IBKR contract.

        Args:
            contract: Canonical futures contract.

        Returns:
            IBKR API contract suitable for historical requests.
        """
        ib_contract = Contract()
        ib_contract.conId = contract.con_id
        ib_contract.symbol = contract.symbol
        ib_contract.localSymbol = contract.local_symbol
        ib_contract.secType = "FUT"
        ib_contract.exchange = contract.exchange
        ib_contract.currency = contract.currency
        ib_contract.multiplier = contract.multiplier
        ib_contract.tradingClass = contract.trading_class
        ib_contract.includeExpired = True
        return ib_contract

    def _from_details(self, details: ContractDetails) -> FuturesContract | None:
        """Normalize and filter one IBKR contract-details result."""
        contract = details.contract
        if contract.secType != "FUT" or not contract.localSymbol:
            return None
        expected_multiplier = EXPECTED_MULTIPLIERS.get(contract.symbol)
        if expected_multiplier is None or str(contract.multiplier) != expected_multiplier:
            return None
        expiry_text = details.realExpirationDate or contract.lastTradeDateOrContractMonth
        if not expiry_text:
            return None
        timezone_id = details.timeZoneId or "US/Central"
        expiry = self._parse_expiry(expiry_text, timezone_id)
        return FuturesContract(
            con_id=int(contract.conId),
            symbol=str(contract.symbol),
            local_symbol=str(contract.localSymbol),
            expiry=expiry,
            exchange=str(contract.exchange or self._exchange),
            currency=str(contract.currency or "USD"),
            multiplier=str(contract.multiplier),
            trading_class=str(contract.tradingClass),
            time_zone_id=timezone_id,
        )

    def _add_matches(
        self,
        contracts: dict[int, FuturesContract],
        symbol: str,
        query: Contract,
    ) -> None:
        """Add canonical contracts returned for one details query."""
        for details in self._client.request_contract_details(query):
            resolved = self._from_details(details)
            if resolved is not None and resolved.symbol == symbol:
                contracts[resolved.con_id] = resolved

    def _contract_query(self, symbol: str, contract_month: str = "") -> Contract:
        """Build one dated or broad futures details query."""
        query = Contract()
        query.symbol = symbol
        query.secType = "FUT"
        query.exchange = self._exchange
        query.currency = "USD"
        query.includeExpired = True
        query.lastTradeDateOrContractMonth = contract_month
        return query

    def _candidate_contract_months(self) -> list[str]:
        """Return quarterly months spanning IBKR's contract retention."""
        now = self._now_provider().astimezone(UTC)
        first_month_index = now.year * 12 + now.month - 1 - 27
        last_month_index = now.year * 12 + now.month - 1 + 15
        months: list[str] = []
        for month_index in range(first_month_index, last_month_index + 1):
            year, zero_based_month = divmod(month_index, 12)
            month = zero_based_month + 1
            if month in {3, 6, 9, 12}:
                months.append(f"{year:04d}{month:02d}")
        return months

    def _parse_expiry(self, value: str, timezone_id: str) -> datetime:
        """Parse an IBKR contract month or expiration date into UTC."""
        date_part = value.strip().split()[0]
        if len(date_part) >= 8:
            year = int(date_part[:4])
            month = int(date_part[4:6])
            day = int(date_part[6:8])
        elif len(date_part) == 6:
            year = int(date_part[:4])
            month = int(date_part[4:6])
            day = calendar.monthrange(year, month)[1]
        else:
            raise ValueError(f"Unsupported IBKR expiration value: {value}")
        try:
            timezone = ZoneInfo(timezone_id)
        except ZoneInfoNotFoundError:
            timezone = ZoneInfo("America/Chicago")
        return datetime(year, month, day, 23, 59, 59, tzinfo=timezone).astimezone(UTC)
