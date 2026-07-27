"""Behavior tests for IBKR futures contract discovery."""

from __future__ import annotations

from datetime import UTC, datetime

from ibapi.contract import Contract, ContractDetails
from pytest_mock import MockerFixture

from ibkr_futures_data.contracts import ContractDiscovery
from ibkr_futures_data.ibkr_client import IBKRClient


class ContractDetailsFactory:
    """Build IBKR contract-details callback objects."""

    @classmethod
    def build(
        cls,
        *,
        con_id: int = 123,
        symbol: str = "ES",
        local_symbol: str = "ESM6",
        multiplier: str = "50",
        expiry: str = "20260619",
    ) -> ContractDetails:
        """Build one fully populated details object."""
        details = ContractDetails()
        details.contract = Contract()
        details.contract.conId = con_id
        details.contract.symbol = symbol
        details.contract.localSymbol = local_symbol
        details.contract.secType = "FUT"
        details.contract.exchange = "CME"
        details.contract.currency = "USD"
        details.contract.multiplier = multiplier
        details.contract.tradingClass = symbol
        details.realExpirationDate = expiry
        details.timeZoneId = "US/Central"
        return details


class TestContractDiscovery:
    """Verify discovery filters and normalized output."""

    def test_discovers_only_expected_es_contract(self, mocker: MockerFixture) -> None:
        """Wrong multipliers are excluded from the canonical contract list."""
        client = mocker.Mock(spec=IBKRClient)
        client.request_contract_details.return_value = [
            ContractDetailsFactory.build(),
            ContractDetailsFactory.build(
                con_id=999,
                local_symbol="MESM6",
                multiplier="5",
            ),
        ]
        discovery = ContractDiscovery(
            client,
            now_provider=lambda: datetime(2026, 7, 24, tzinfo=UTC),
        )

        contracts = discovery.discover(("es",))

        assert len(contracts) == 1
        assert contracts[0].local_symbol == "ESM6"
        assert contracts[0].expiry.tzinfo is UTC
        query = client.request_contract_details.call_args.args[0]
        assert query.includeExpired is True
        queried_months = {
            call.args[0].lastTradeDateOrContractMonth
            for call in client.request_contract_details.call_args_list
        }
        assert "202406" in queried_months

    def test_converts_resolved_contract_for_history(self, mocker: MockerFixture) -> None:
        """Historical requests use conId and include expired contracts."""
        client = mocker.Mock(spec=IBKRClient)
        client.request_contract_details.return_value = [ContractDetailsFactory.build()]
        discovery = ContractDiscovery(
            client,
            now_provider=lambda: datetime(2026, 7, 24, tzinfo=UTC),
        )
        resolved = discovery.discover(("ES",))[0]

        contract = discovery.to_ib_contract(resolved)

        assert contract.conId == 123
        assert contract.secType == "FUT"
        assert contract.includeExpired is True
