"""Prune inactive futures history while preserving storage consistency."""

from __future__ import annotations

import argparse
import calendar
import logging
import os
import shutil
import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

LOGGER = logging.getLogger(__name__)
DEFAULT_OVERLAP_DAYS = 14


@dataclass(frozen=True, slots=True)
class ContractRetention:
    """Retention boundary for one dated futures contract."""

    con_id: int
    symbol: str
    local_symbol: str
    keep_from: datetime


@dataclass(frozen=True, slots=True)
class PartitionCleanup:
    """Planned cleanup for one Parquet partition."""

    retention: ContractRetention
    path: Path
    rows_before: int
    rows_after: int


@dataclass(frozen=True, slots=True)
class CleanupSummary:
    """Aggregate result of a cleanup planning or application run."""

    contracts_considered: int
    files_considered: int
    files_rewritten: int
    files_deleted: int
    bars_deleted: int
    requests_deleted: int
    applied: bool
    backup_path: Path | None


class InactiveDataCleaner:
    """Remove bars before each contract's active-range overlap."""

    def __init__(self, root: Path, overlap_days: int = DEFAULT_OVERLAP_DAYS) -> None:
        """Initialize the cleaner.

        Args:
            root: Downloader data directory containing raw data and checkpoints.
            overlap_days: Days retained before the preceding contract expires.

        Raises:
            ValueError: If overlap_days is negative.
        """
        if overlap_days < 0:
            raise ValueError("overlap_days cannot be negative")
        self._root = root.expanduser().resolve()
        self._raw_root = self._root / "raw"
        self._database_path = self._root / "checkpoints.sqlite3"
        self._overlap = timedelta(days=overlap_days)

    def run(self, apply: bool = False) -> CleanupSummary:
        """Plan or apply inactive-data cleanup.

        Args:
            apply: Whether to modify Parquet files and checkpoints.

        Returns:
            Aggregate cleanup counts.

        Raises:
            FileNotFoundError: If the checkpoint database does not exist.
        """
        if not self._database_path.exists():
            raise FileNotFoundError(f"Checkpoint database not found: {self._database_path}")

        connection = self._connect(read_only=not apply)
        try:
            retentions = self._load_retentions(connection)
            plans = self._plan_partitions(retentions)
            files_considered = sum(
                len(self._partition_paths(retention)) for retention in retentions
            )
            request_counts: dict[int, int] = {}
            for retention in retentions:
                paths = self._partition_paths(retention)
                request_count = self._request_count_before(connection, retention)
                request_counts[retention.con_id] = request_count
                contract_plans = [
                    plan for plan in plans if plan.retention.con_id == retention.con_id
                ]
                if paths or request_count:
                    LOGGER.info(
                        "%s keep_from=%s files=%d bars_to_delete=%d requests_to_delete=%d",
                        retention.local_symbol,
                        retention.keep_from.isoformat(),
                        len(paths),
                        sum(plan.rows_before - plan.rows_after for plan in contract_plans),
                        request_count,
                    )

            backup_path = None
            if apply and (plans or any(request_counts.values())):
                backup_path = self._create_backup(
                    connection,
                    [plan.path for plan in plans],
                )
                LOGGER.info("Backup created at %s", backup_path)
                for plan in plans:
                    table = pq.read_table(plan.path)
                    retained = self._retain_from(table, plan.retention.keep_from)
                    if retained.num_rows == 0:
                        plan.path.unlink()
                    else:
                        self._replace_partition(plan.path, retained)
                for retention in retentions:
                    if request_counts[retention.con_id]:
                        self._delete_requests_before(connection, retention)
                    if any(
                        plan.retention.con_id == retention.con_id for plan in plans
                    ):
                        self._recalculate_coverage(connection, retention)
                connection.commit()

            return CleanupSummary(
                contracts_considered=len(retentions),
                files_considered=files_considered,
                files_rewritten=sum(plan.rows_after > 0 for plan in plans),
                files_deleted=sum(plan.rows_after == 0 for plan in plans),
                bars_deleted=sum(plan.rows_before - plan.rows_after for plan in plans),
                requests_deleted=sum(request_counts.values()),
                applied=apply,
                backup_path=backup_path,
            )
        finally:
            connection.close()

    def _connect(self, read_only: bool) -> sqlite3.Connection:
        """Open the checkpoint database in the requested mode."""
        if read_only:
            uri = f"{self._database_path.as_uri()}?mode=ro"
            return sqlite3.connect(uri, uri=True)
        return sqlite3.connect(self._database_path)

    def _load_retentions(self, connection: sqlite3.Connection) -> list[ContractRetention]:
        """Build retention boundaries from each contract's prior quarter."""
        rows = connection.execute(
            """
            SELECT con_id, symbol, local_symbol, expiry, time_zone_id
            FROM contracts
            ORDER BY symbol, expiry
            """
        ).fetchall()
        retentions: list[ContractRetention] = []
        for con_id, symbol, local_symbol, expiry_text, time_zone_id in rows:
            expiry = datetime.fromisoformat(str(expiry_text)).astimezone(UTC)
            previous_expiry = self._previous_quarter_expiry(
                expiry,
                ZoneInfo(str(time_zone_id)),
            )
            retentions.append(
                ContractRetention(
                    con_id=int(con_id),
                    symbol=str(symbol),
                    local_symbol=str(local_symbol),
                    keep_from=previous_expiry - self._overlap,
                )
            )
        return retentions

    def _previous_quarter_expiry(
        self,
        expiry: datetime,
        time_zone: ZoneInfo,
    ) -> datetime:
        """Return the prior quarterly contract's standard expiration."""
        localized_expiry = expiry.astimezone(time_zone)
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

    def _plan_partitions(
        self,
        retentions: list[ContractRetention],
    ) -> list[PartitionCleanup]:
        """Identify partitions containing bars before retention boundaries."""
        plans: list[PartitionCleanup] = []
        for retention in retentions:
            for path in self._partition_paths(retention):
                table = pq.read_table(path)
                retained = self._retain_from(table, retention.keep_from)
                if retained.num_rows != table.num_rows:
                    plans.append(
                        PartitionCleanup(
                            retention=retention,
                            path=path,
                            rows_before=table.num_rows,
                            rows_after=retained.num_rows,
                        )
                    )
        return plans

    def _partition_paths(self, retention: ContractRetention) -> list[Path]:
        """Return all monthly partitions for a contract."""
        contract_root = self._raw_root / retention.symbol / retention.local_symbol
        return sorted(contract_root.glob("*/*.parquet"))

    def _retain_from(self, table: pa.Table, keep_from: datetime) -> pa.Table:
        """Filter a partition to timestamps at or after the retention boundary."""
        timestamps = table.column("timestamp").to_pylist()
        mask = pa.array([timestamp.astimezone(UTC) >= keep_from for timestamp in timestamps])
        return table.filter(mask)

    def _replace_partition(self, path: Path, table: pa.Table) -> None:
        """Atomically replace a Parquet partition."""
        temporary = path.with_suffix(f"{path.suffix}.cleanup.tmp")
        pq.write_table(table, temporary, compression="zstd")
        os.replace(temporary, path)

    def _create_backup(
        self,
        connection: sqlite3.Connection,
        partition_paths: list[Path],
    ) -> Path:
        """Back up affected partitions and the checkpoint database."""
        timestamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S.%fZ")
        backup_root = self._root / "backups" / f"cleanup-{timestamp}"
        backup_root.mkdir(parents=True)
        for path in partition_paths:
            destination = backup_root / path.relative_to(self._root)
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, destination)
        backup_database = sqlite3.connect(backup_root / "checkpoints.sqlite3")
        try:
            connection.backup(backup_database)
        finally:
            backup_database.close()
        return backup_root

    def _request_count_before(
        self,
        connection: sqlite3.Connection,
        retention: ContractRetention,
    ) -> int:
        """Count request checkpoints wholly before a retention boundary."""
        row = connection.execute(
            "SELECT COUNT(*) FROM requests WHERE con_id=? AND end_time<=?",
            (retention.con_id, retention.keep_from.isoformat()),
        ).fetchone()
        return int(row[0])

    def _delete_requests_before(
        self,
        connection: sqlite3.Connection,
        retention: ContractRetention,
    ) -> None:
        """Delete request checkpoints wholly before a retention boundary."""
        connection.execute(
            "DELETE FROM requests WHERE con_id=? AND end_time<=?",
            (retention.con_id, retention.keep_from.isoformat()),
        )

    def _recalculate_coverage(
        self,
        connection: sqlite3.Connection,
        retention: ContractRetention,
    ) -> None:
        """Recalculate aggregate coverage from retained Parquet partitions."""
        timestamps: list[datetime] = []
        bar_count = 0
        for path in self._partition_paths(retention):
            table = pq.read_table(path, columns=["timestamp"])
            bar_count += table.num_rows
            timestamps.extend(table.column("timestamp").to_pylist())
        if not timestamps:
            connection.execute("DELETE FROM coverage WHERE con_id=?", (retention.con_id,))
            return
        connection.execute(
            """
            INSERT INTO coverage (con_id, bar_count, earliest, latest)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(con_id) DO UPDATE SET
                bar_count=excluded.bar_count,
                earliest=excluded.earliest,
                latest=excluded.latest
            """,
            (
                retention.con_id,
                bar_count,
                min(timestamps).astimezone(UTC).isoformat(),
                max(timestamps).astimezone(UTC).isoformat(),
            ),
        )


class CleanupApplication:
    """Parse cleanup options and report the result."""

    def run(self, arguments: Sequence[str] | None = None) -> int:
        """Run the cleanup command.

        Args:
            arguments: Optional command-line arguments.

        Returns:
            Process exit status.
        """
        parser = self._build_parser()
        options = parser.parse_args(arguments)
        logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
        try:
            summary = InactiveDataCleaner(
                root=options.output,
                overlap_days=options.overlap_days,
            ).run(apply=options.apply)
        except (FileNotFoundError, OSError, sqlite3.Error, ValueError) as exc:
            LOGGER.error("%s", exc)
            return 1
        mode = "APPLIED" if summary.applied else "DRY RUN"
        LOGGER.info(
            (
                "%s: contracts=%d files=%d rewrite=%d remove=%d "
                "bars_to_delete=%d requests_to_delete=%d"
            ),
            mode,
            summary.contracts_considered,
            summary.files_considered,
            summary.files_rewritten,
            summary.files_deleted,
            summary.bars_deleted,
            summary.requests_deleted,
        )
        if summary.backup_path is not None:
            LOGGER.info("Backup: %s", summary.backup_path)
        if not summary.applied:
            LOGGER.info(
                "No files or checkpoints were changed; use --apply after stopping downloads"
            )
        return 0

    def _build_parser(self) -> argparse.ArgumentParser:
        """Create the cleanup argument parser."""
        parser = argparse.ArgumentParser(
            prog="ibkr-futures-cleanup",
            description="Prune inactive dated-futures history; defaults to a dry run.",
        )
        parser.add_argument("--output", type=Path, default=Path("data"))
        parser.add_argument("--overlap-days", type=int, default=DEFAULT_OVERLAP_DAYS)
        parser.add_argument(
            "--apply",
            action="store_true",
            help="Apply cleanup; stop all downloaders before using this option",
        )
        return parser


def main(arguments: Sequence[str] | None = None) -> int:
    """Run the cleanup CLI.

    Args:
        arguments: Optional command-line arguments.

    Returns:
        Process exit status.
    """
    return CleanupApplication().run(arguments)


if __name__ == "__main__":
    raise SystemExit(main())
