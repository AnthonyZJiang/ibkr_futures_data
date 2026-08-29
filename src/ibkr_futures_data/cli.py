"""Command-line entry point for the IBKR futures downloader."""

from __future__ import annotations

import argparse
import logging
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

from .contracts import ContractDiscovery
from .downloader import DownloadConfig, HistoricalDownloader, RequestPacer
from .ibkr_client import IBKRClient, IBKRRequestError
from .models import DownloadResult, FuturesContract
from .storage import HistoricalStorage

LOGGER = logging.getLogger(__name__)
MARKET_DATA_TYPES = {
    "live": 1,
    "frozen": 2,
    "delayed": 3,
    "delayed-frozen": 4,
}


def _group_by_symbol(
    contracts: Sequence[FuturesContract],
) -> dict[str, list[FuturesContract]]:
    """Group cached contracts by upper-cased root symbol."""
    grouped: dict[str, list[FuturesContract]] = {}
    for contract in contracts:
        grouped.setdefault(contract.symbol.upper(), []).append(contract)
    return grouped


class DownloaderApplication:
    """Parse CLI configuration and coordinate downloader resources."""

    def run(self, arguments: Sequence[str] | None = None) -> int:
        """Run the command-line application.

        Args:
            arguments: Optional argument sequence for tests or embedding.

        Returns:
            Process exit status.
        """
        parser = self._build_parser()
        options = parser.parse_args(arguments)
        self._configure_logging(options.verbose)
        try:
            config = DownloadConfig(
                start=self._parse_timestamp(options.start),
                end=self._parse_timestamp(options.end),
                max_retries=options.max_retries,
                retry_base_seconds=options.retry_base_seconds,
            )
        except ValueError as exc:
            parser.error(str(exc))

        if options.check:
            LOGGER.info("Configuration is valid; no IBKR connection was attempted")
            return 0

        storage = HistoricalStorage(options.output)
        client = IBKRClient(timeout=options.timeout)
        try:
            client.connect_and_start(options.host, options.port, options.client_id)
            client.set_market_data_type(MARKET_DATA_TYPES[options.market_data])
            discovery = ContractDiscovery(client)
            cached_contracts = storage.list_contracts(tuple(options.symbols))
            cached = _group_by_symbol(cached_contracts)
            contracts = discovery.discover(
                tuple(options.symbols),
                cached=cached,
                refresh=options.refresh_contracts,
            )
            if not contracts:
                LOGGER.error("IBKR returned no matching ES/NQ futures contracts")
                return 2
            LOGGER.info("Discovered %d dated futures contracts", len(contracts))
            for contract in contracts:
                storage.register_contract(contract)
                LOGGER.info(
                    "%s conId=%d expires=%s",
                    contract.local_symbol,
                    contract.con_id,
                    contract.expiry.isoformat(),
                )
            if options.discover_only:
                return 0
            downloader = HistoricalDownloader(
                client=client,
                discovery=discovery,
                storage=storage,
                pacer=RequestPacer(
                    minimum_interval=options.pace_seconds,
                    maximum_requests=options.max_requests_per_window,
                ),
                config=config,
            )
            results = downloader.download(contracts)
            self._log_results(results)
            return 0
        except (ConnectionError, TimeoutError, OSError, IBKRRequestError) as exc:
            LOGGER.error("%s", exc)
            return 1
        finally:
            client.disconnect_and_stop()
            storage.close()

    def _build_parser(self) -> argparse.ArgumentParser:
        """Create the command-line parser."""
        parser = argparse.ArgumentParser(
            prog="ibkr-futures-download",
            description=(
                "Download maximum practical one-minute ES and NQ dated-futures "
                "history from IBKR."
            ),
        )
        parser.add_argument("--host", default="127.0.0.1")
        parser.add_argument("--port", type=int, default=7497)
        parser.add_argument("--client-id", type=int, default=17)
        parser.add_argument("--symbols", nargs="+", default=["ES", "NQ"])
        parser.add_argument("--output", type=Path, default=Path("data"))
        parser.add_argument(
            "--start",
            help="Inclusive ISO-8601 UTC bound; defaults to IBKR's earliest timestamp",
        )
        parser.add_argument(
            "--end",
            help="Exclusive ISO-8601 UTC bound; defaults to now",
        )
        parser.add_argument(
            "--market-data",
            choices=MARKET_DATA_TYPES,
            default="live",
        )
        parser.add_argument("--timeout", type=float, default=60.0)
        parser.add_argument("--pace-seconds", type=float, default=11.0)
        parser.add_argument("--max-requests-per-window", type=int, default=55)
        parser.add_argument("--max-retries", type=int, default=3)
        parser.add_argument("--retry-base-seconds", type=float, default=15.0)
        parser.add_argument(
            "--discover-only",
            action="store_true",
            help="Resolve and record contracts without requesting historical bars",
        )
        parser.add_argument(
            "--refresh-contracts",
            action="store_true",
            help=(
                "Re-query IBKR for all cached contract details instead of "
                "reusing the database cache"
            ),
        )
        parser.add_argument(
            "--check",
            action="store_true",
            help="Validate local configuration without connecting to IBKR",
        )
        parser.add_argument("-v", "--verbose", action="store_true")
        return parser

    def _parse_timestamp(self, value: str | None) -> datetime | None:
        """Parse an ISO timestamp, treating a bare date as UTC."""
        if value is None:
            return None
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC)

    def _configure_logging(self, verbose: bool) -> None:
        """Configure concise process logging."""
        logging.basicConfig(
            level=logging.DEBUG if verbose else logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        )

    def _log_results(self, results: list[DownloadResult]) -> None:
        """Log final persisted coverage for each contract."""
        for result in results:
            LOGGER.info(
                (
                    "%s complete=%d skipped=%d new_bars=%d coverage=%s..%s "
                    "reason=%s"
                ),
                result.contract.local_symbol,
                result.requests_completed,
                result.requests_skipped,
                result.bars_written,
                result.earliest_bar.isoformat() if result.earliest_bar else "none",
                result.latest_bar.isoformat() if result.latest_bar else "none",
                result.terminal_reason,
            )


def main(arguments: Sequence[str] | None = None) -> int:
    """Run the downloader CLI.

    Args:
        arguments: Optional arguments for tests.

    Returns:
        Process exit status.
    """
    return DownloaderApplication().run(arguments)
