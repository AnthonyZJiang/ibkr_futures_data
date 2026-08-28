"""Durable checkpoints and atomic Parquet storage."""

from __future__ import annotations

import os
import sqlite3
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .models import FuturesContract, HistoricalBar

BAR_SCHEMA = pa.schema(
    [
        pa.field("con_id", pa.int64(), nullable=False),
        pa.field("timestamp", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("open", pa.float64(), nullable=False),
        pa.field("high", pa.float64(), nullable=False),
        pa.field("low", pa.float64(), nullable=False),
        pa.field("close", pa.float64(), nullable=False),
        pa.field("volume", pa.int64(), nullable=False),
        pa.field("wap", pa.float64(), nullable=False),
        pa.field("bar_count", pa.int32(), nullable=False),
    ]
)


@dataclass(frozen=True, slots=True)
class RequestKey:
    """Stable identity for one historical data request."""

    con_id: int
    end: datetime
    filter_start: datetime
    filter_end: datetime
    duration: str
    bar_size: str
    what_to_show: str
    use_rth: bool

    @property
    def end_iso(self) -> str:
        """Return the request end normalized to an ISO UTC string."""
        return self.end.astimezone(UTC).isoformat()

    @property
    def filter_start_iso(self) -> str:
        """Return the persisted interval start as an ISO UTC string."""
        return self.filter_start.astimezone(UTC).isoformat()

    @property
    def filter_end_iso(self) -> str:
        """Return the persisted interval end as an ISO UTC string."""
        return self.filter_end.astimezone(UTC).isoformat()


@dataclass(frozen=True, slots=True)
class StoredCoverage:
    """Persisted bar coverage for a contract."""

    bar_count: int
    earliest: datetime | None
    latest: datetime | None


class HistoricalStorage:
    """Persist request state in SQLite and bars in Parquet."""

    def __init__(self, root: Path) -> None:
        """Open storage rooted at a data directory.

        Args:
            root: Data output directory.
        """
        self._root = root.expanduser().resolve()
        self._raw_root = self._root / "raw"
        self._raw_root.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(self._root / "checkpoints.sqlite3")
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA journal_mode=WAL")
        self._connection.execute("PRAGMA synchronous=FULL")
        self._create_schema()

    def close(self) -> None:
        """Close the checkpoint database."""
        self._connection.close()

    def register_contract(self, contract: FuturesContract) -> None:
        """Record the canonical metadata for a discovered contract.

        Args:
            contract: Contract metadata to persist.
        """
        self._connection.execute(
            """
            INSERT INTO contracts (
                con_id, symbol, local_symbol, expiry, exchange, currency,
                multiplier, trading_class, time_zone_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(con_id) DO UPDATE SET
                symbol=excluded.symbol,
                local_symbol=excluded.local_symbol,
                expiry=excluded.expiry,
                exchange=excluded.exchange,
                currency=excluded.currency,
                multiplier=excluded.multiplier,
                trading_class=excluded.trading_class,
                time_zone_id=excluded.time_zone_id
            """,
            (
                contract.con_id,
                contract.symbol,
                contract.local_symbol,
                contract.expiry.isoformat(),
                contract.exchange,
                contract.currency,
                contract.multiplier,
                contract.trading_class,
                contract.time_zone_id,
            ),
        )
        self._connection.commit()

    def list_contracts(self, symbols: Iterable[str] | None = None) -> list[FuturesContract]:
        """Return cached contracts, optionally filtered to root symbols.

        Args:
            symbols: Restrict results to these root symbols (case-insensitive).
                If omitted, every cached contract is returned.

        Returns:
            Canonical contracts ordered by symbol then expiration.
        """
        if symbols is None:
            rows = self._connection.execute(
                "SELECT * FROM contracts ORDER BY symbol, expiry"
            ).fetchall()
        else:
            placeholders = ",".join("?" for _ in symbols)
            rows = self._connection.execute(
                f"SELECT * FROM contracts WHERE symbol IN ({placeholders}) "
                "ORDER BY symbol, expiry",
                tuple(symbol.upper() for symbol in symbols),
            ).fetchall()
        return [
            FuturesContract(
                con_id=int(row["con_id"]),
                symbol=str(row["symbol"]),
                local_symbol=str(row["local_symbol"]),
                expiry=datetime.fromisoformat(str(row["expiry"])).astimezone(UTC),
                exchange=str(row["exchange"]),
                currency=str(row["currency"]),
                multiplier=str(row["multiplier"]),
                trading_class=str(row["trading_class"]),
                time_zone_id=str(row["time_zone_id"]),
            )
            for row in rows
        ]

    def head(self, con_id: int) -> datetime | None:
        """Return the persisted earliest-data timestamp for a contract, if any.

        Args:
            con_id: IBKR contract identifier.

        Returns:
            The head timestamp recorded the last time it was discovered, or None.
        """
        row = self._connection.execute(
            "SELECT head FROM contract_heads WHERE con_id=?",
            (con_id,),
        ).fetchone()
        if row is None or row[0] is None:
            return None
        return datetime.fromisoformat(row[0])

    def store_head(self, con_id: int, head: datetime) -> None:
        """Persist the earliest-data timestamp for a contract.

        Args:
            con_id: IBKR contract identifier.
            head: Earliest available timestamp in UTC.
        """
        self._connection.execute(
            """
            INSERT INTO contract_heads (con_id, head) VALUES (?, ?)
            ON CONFLICT(con_id) DO UPDATE SET head=excluded.head
            """,
            (con_id, head.astimezone(UTC).isoformat()),
        )
        self._connection.commit()

    def is_request_complete(self, key: RequestKey) -> bool:
        """Return whether a request has already been persisted successfully.

        Args:
            key: Historical request identity.

        Returns:
            True only for a completed request.
        """
        row = self._connection.execute(
            """
            SELECT status FROM requests
            WHERE con_id=? AND end_time=? AND filter_start=? AND filter_end=?
              AND duration=? AND bar_size=? AND what_to_show=? AND use_rth=?
            """,
            self._key_parameters(key),
        ).fetchone()
        return row is not None and row[0] == "complete"

    def begin_request(self, key: RequestKey) -> None:
        """Mark a request as running before contacting IBKR.

        Args:
            key: Historical request identity.
        """
        now = datetime.now(UTC).isoformat()
        self._connection.execute(
            """
            INSERT INTO requests (
                con_id, end_time, filter_start, filter_end, duration, bar_size,
                what_to_show, use_rth, status, attempts, updated_at, error_code,
                error_message
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'running', 1, ?, NULL, NULL)
            ON CONFLICT(
                con_id, end_time, filter_start, filter_end, duration, bar_size,
                what_to_show, use_rth
            )
            DO UPDATE SET
                status='running',
                attempts=requests.attempts + 1,
                updated_at=excluded.updated_at,
                error_code=NULL,
                error_message=NULL
            """,
            (*self._key_parameters(key), now),
        )
        self._connection.commit()

    def complete_request(self, key: RequestKey, bar_count: int) -> None:
        """Mark a request complete after its bars are durable.

        Args:
            key: Historical request identity.
            bar_count: Number of bars returned by IBKR.
        """
        self._connection.execute(
            """
            UPDATE requests
            SET status='complete', bar_count=?, updated_at=?
            WHERE con_id=? AND end_time=? AND filter_start=? AND filter_end=?
              AND duration=? AND bar_size=? AND what_to_show=? AND use_rth=?
            """,
            (
                bar_count,
                datetime.now(UTC).isoformat(),
                *self._key_parameters(key),
            ),
        )
        self._connection.commit()

    def fail_request(
        self,
        key: RequestKey,
        error_code: int | None,
        error_message: str,
    ) -> None:
        """Record a terminal or retryable request failure.

        Args:
            key: Historical request identity.
            error_code: IBKR error code, if available.
            error_message: Failure description.
        """
        self._connection.execute(
            """
            UPDATE requests
            SET status='failed', error_code=?, error_message=?, updated_at=?
            WHERE con_id=? AND end_time=? AND filter_start=? AND filter_end=?
              AND duration=? AND bar_size=? AND what_to_show=? AND use_rth=?
            """,
            (
                error_code,
                error_message,
                datetime.now(UTC).isoformat(),
                *self._key_parameters(key),
            ),
        )
        self._connection.commit()

    def write_bars(
        self,
        contract: FuturesContract,
        bars: Iterable[HistoricalBar],
    ) -> int:
        """Merge bars into monthly Parquet partitions atomically.

        Args:
            contract: Owning futures contract.
            bars: Normalized bars to persist.

        Returns:
            Number of timestamps not already present.
        """
        grouped: dict[tuple[int, int], list[HistoricalBar]] = defaultdict(list)
        for bar in bars:
            if bar.con_id != contract.con_id:
                raise ValueError("bar con_id does not match contract")
            grouped[(bar.timestamp.year, bar.timestamp.month)].append(bar)

        inserted = 0
        for (year, month), monthly_bars in grouped.items():
            path = self._partition_path(contract, year, month)
            path.parent.mkdir(parents=True, exist_ok=True)
            existing = self._read_partition(path)
            merged = {bar.timestamp: bar for bar in existing}
            before = len(merged)
            merged.update({bar.timestamp: bar for bar in monthly_bars})
            inserted += len(merged) - before
            ordered = sorted(merged.values(), key=lambda bar: bar.timestamp)
            table = self._to_table(ordered)
            temporary = path.with_suffix(f"{path.suffix}.tmp")
            pq.write_table(table, temporary, compression="zstd")
            os.replace(temporary, path)

        if grouped:
            self._update_coverage(contract.con_id, inserted, grouped)
        return inserted

    def coverage(self, con_id: int) -> StoredCoverage:
        """Return persisted coverage metadata for a contract.

        Args:
            con_id: IBKR contract identifier.

        Returns:
            Stored bar count and timestamp range.
        """
        row = self._connection.execute(
            "SELECT bar_count, earliest, latest FROM coverage WHERE con_id=?",
            (con_id,),
        ).fetchone()
        if row is None:
            return StoredCoverage(0, None, None)
        return StoredCoverage(
            bar_count=int(row[0]),
            earliest=datetime.fromisoformat(row[1]) if row[1] else None,
            latest=datetime.fromisoformat(row[2]) if row[2] else None,
        )

    def _create_schema(self) -> None:
        """Create checkpoint tables when absent."""
        request_columns = {
            str(row[1])
            for row in self._connection.execute("PRAGMA table_info(requests)")
        }
        if request_columns and not {"filter_start", "filter_end"} <= request_columns:
            self._connection.execute("DROP TABLE requests")
        self._connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS contracts (
                con_id INTEGER PRIMARY KEY,
                symbol TEXT NOT NULL,
                local_symbol TEXT NOT NULL,
                expiry TEXT NOT NULL,
                exchange TEXT NOT NULL,
                currency TEXT NOT NULL,
                multiplier TEXT NOT NULL,
                trading_class TEXT NOT NULL,
                time_zone_id TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS requests (
                con_id INTEGER NOT NULL,
                end_time TEXT NOT NULL,
                filter_start TEXT NOT NULL,
                filter_end TEXT NOT NULL,
                duration TEXT NOT NULL,
                bar_size TEXT NOT NULL,
                what_to_show TEXT NOT NULL,
                use_rth INTEGER NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                bar_count INTEGER,
                error_code INTEGER,
                error_message TEXT,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (
                    con_id, end_time, filter_start, filter_end, duration,
                    bar_size, what_to_show, use_rth
                )
            );

            CREATE TABLE IF NOT EXISTS coverage (
                con_id INTEGER PRIMARY KEY,
                bar_count INTEGER NOT NULL,
                earliest TEXT,
                latest TEXT
            );

            CREATE TABLE IF NOT EXISTS contract_heads (
                con_id INTEGER PRIMARY KEY,
                head TEXT NOT NULL
            );
            """
        )
        self._connection.commit()

    def _key_parameters(self, key: RequestKey) -> tuple[object, ...]:
        """Return key fields in SQL column order."""
        return (
            key.con_id,
            key.end_iso,
            key.filter_start_iso,
            key.filter_end_iso,
            key.duration,
            key.bar_size,
            key.what_to_show,
            int(key.use_rth),
        )

    def _partition_path(self, contract: FuturesContract, year: int, month: int) -> Path:
        """Build the monthly Parquet partition path."""
        return (
            self._raw_root
            / contract.symbol
            / contract.local_symbol
            / f"{year:04d}"
            / f"{month:02d}.parquet"
        )

    def _read_partition(self, path: Path) -> list[HistoricalBar]:
        """Read a monthly partition if it already exists."""
        if not path.exists():
            return []
        rows = pq.read_table(path, schema=BAR_SCHEMA).to_pylist()
        return [
            HistoricalBar(
                con_id=int(row["con_id"]),
                timestamp=row["timestamp"].astimezone(UTC),
                open=float(row["open"]),
                high=float(row["high"]),
                low=float(row["low"]),
                close=float(row["close"]),
                volume=Decimal(int(row["volume"])),
                wap=Decimal(str(row["wap"])),
                bar_count=int(row["bar_count"]),
            )
            for row in rows
        ]

    def _to_table(self, bars: list[HistoricalBar]) -> pa.Table:
        """Convert bars to the stable Parquet schema."""
        return pa.Table.from_pylist(
            [
                {
                    "con_id": bar.con_id,
                    "timestamp": bar.timestamp,
                    "open": bar.open,
                    "high": bar.high,
                    "low": bar.low,
                    "close": bar.close,
                    "volume": int(bar.volume),
                    "wap": float(bar.wap),
                    "bar_count": bar.bar_count,
                }
                for bar in bars
            ],
            schema=BAR_SCHEMA,
        )

    def _update_coverage(
        self,
        con_id: int,
        inserted: int,
        grouped: dict[tuple[int, int], list[HistoricalBar]],
    ) -> None:
        """Update aggregate coverage after durable partition writes."""
        all_bars = [bar for bars in grouped.values() for bar in bars]
        earliest = min(bar.timestamp for bar in all_bars).isoformat()
        latest = max(bar.timestamp for bar in all_bars).isoformat()
        self._connection.execute(
            """
            INSERT INTO coverage (con_id, bar_count, earliest, latest)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(con_id) DO UPDATE SET
                bar_count=coverage.bar_count + excluded.bar_count,
                earliest=MIN(coverage.earliest, excluded.earliest),
                latest=MAX(coverage.latest, excluded.latest)
            """,
            (con_id, inserted, earliest, latest),
        )
        self._connection.commit()
