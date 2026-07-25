"""Display downloaded IBKR futures bars as a candlestick chart."""

from __future__ import annotations

import argparse
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import matplotlib.pyplot as plt
import pyarrow.parquet as pq
from matplotlib.axes import Axes
from matplotlib.figure import Figure
from matplotlib.patches import Rectangle

LOGGER = logging.getLogger(__name__)
REQUIRED_COLUMNS = ("con_id", "timestamp", "open", "high", "low", "close", "volume")


@dataclass(frozen=True, slots=True)
class Candle:
    """One price-and-volume candle."""

    con_id: int
    timestamp: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int


class CandlestickVisualizer:
    """Load one contract's Parquet partitions and draw a candlestick chart."""

    def __init__(
        self,
        source: Path,
        start: datetime | None,
        end: datetime | None,
        limit: int,
    ) -> None:
        """Initialize chart options.

        Args:
            source: A Parquet file or contract directory containing Parquet files.
            start: Optional inclusive UTC start time.
            end: Optional exclusive UTC end time.
            limit: Maximum number of most-recent matching bars to draw.

        Raises:
            ValueError: If the date range or limit is invalid.
        """
        if start is not None and end is not None and start >= end:
            raise ValueError("--start must be earlier than --end")
        if limit <= 0:
            raise ValueError("--limit must be positive")
        self._source = source.expanduser().resolve()
        self._start = start
        self._end = end
        self._limit = limit

    def load(self) -> list[Candle]:
        """Load, filter, deduplicate, and sort candles.

        Returns:
            At most ``limit`` candles in timestamp order.

        Raises:
            FileNotFoundError: If no matching Parquet files exist.
            ValueError: If no bars match or the source contains multiple contracts.
        """
        paths = self._partition_paths()
        candles_by_timestamp: dict[datetime, Candle] = {}
        contract_ids: set[int] = set()
        for path in paths:
            rows = pq.read_table(path, columns=list(REQUIRED_COLUMNS)).to_pylist()
            for row in rows:
                timestamp = row["timestamp"].astimezone(UTC)
                if self._start is not None and timestamp < self._start:
                    continue
                if self._end is not None and timestamp >= self._end:
                    continue
                candle = Candle(
                    con_id=int(row["con_id"]),
                    timestamp=timestamp,
                    open=float(row["open"]),
                    high=float(row["high"]),
                    low=float(row["low"]),
                    close=float(row["close"]),
                    volume=int(row["volume"]),
                )
                contract_ids.add(candle.con_id)
                candles_by_timestamp[timestamp] = candle

        if not candles_by_timestamp:
            raise ValueError("No bars matched the requested source and time range")
        if len(contract_ids) != 1:
            raise ValueError(
                "The source contains multiple contracts; select one contract directory"
            )
        ordered = sorted(candles_by_timestamp.values(), key=lambda candle: candle.timestamp)
        return ordered[-self._limit :]

    def draw(self, candles: list[Candle], output: Path | None) -> None:
        """Draw candles and either show or save the resulting figure.

        Args:
            candles: Ordered candles to draw.
            output: Optional image path. If omitted, open an interactive window.
        """
        figure, (price_axis, volume_axis) = plt.subplots(
            2,
            1,
            figsize=(15, 8),
            sharex=True,
            gridspec_kw={"height_ratios": (4, 1), "hspace": 0.05},
        )
        self._draw_prices(price_axis, candles)
        self._draw_volume(volume_axis, candles)
        self._format_axes(figure, price_axis, volume_axis, candles)

        if output is None:
            plt.show()
        else:
            destination = output.expanduser().resolve()
            destination.parent.mkdir(parents=True, exist_ok=True)
            figure.savefig(destination, dpi=160, bbox_inches="tight")
            LOGGER.info("Chart saved to %s", destination)
        plt.close(figure)

    def _partition_paths(self) -> list[Path]:
        """Resolve source input to sorted Parquet files."""
        if self._source.is_file():
            if self._source.suffix != ".parquet":
                raise ValueError(f"Expected a .parquet file: {self._source}")
            return [self._source]
        if not self._source.is_dir():
            raise FileNotFoundError(f"Source does not exist: {self._source}")
        paths = sorted(self._source.glob("*/*.parquet"))
        if not paths:
            paths = sorted(self._source.glob("*.parquet"))
        if not paths:
            raise FileNotFoundError(f"No Parquet files found under: {self._source}")
        return paths

    def _draw_prices(self, axis: Axes, candles: list[Candle]) -> None:
        """Draw OHLC wicks and bodies."""
        lowest_price = min(candle.low for candle in candles)
        highest_price = max(candle.high for candle in candles)
        price_range = highest_price - lowest_price
        for index, candle in enumerate(candles):
            color = "#16a085" if candle.close >= candle.open else "#e74c3c"
            axis.vlines(index, candle.low, candle.high, color=color, linewidth=0.8)
            body_bottom = min(candle.open, candle.close)
            body_height = abs(candle.close - candle.open)
            if body_height == 0:
                axis.hlines(candle.close, index - 0.35, index + 0.35, color=color)
            else:
                axis.add_patch(
                    Rectangle(
                        (index - 0.35, body_bottom),
                        0.7,
                        body_height,
                        facecolor=color,
                        edgecolor=color,
                        linewidth=0.6,
                    )
                )
        midpoint = (lowest_price + highest_price) / 2
        padding = max(price_range * 0.05, abs(midpoint) * 0.0001, 1e-6)
        axis.set_ylim(lowest_price - padding, highest_price + padding)

    def _draw_volume(self, axis: Axes, candles: list[Candle]) -> None:
        """Draw volume bars using the candle direction colors."""
        colors = [
            "#16a085" if candle.close >= candle.open else "#e74c3c"
            for candle in candles
        ]
        axis.bar(
            range(len(candles)),
            [candle.volume for candle in candles],
            color=colors,
            width=0.7,
        )

    def _format_axes(
        self,
        figure: Figure,
        price_axis: Axes,
        volume_axis: Axes,
        candles: list[Candle],
    ) -> None:
        """Apply chart labels, ticks, and grid styling."""
        tick_count = min(10, len(candles))
        tick_positions = sorted(
            {
                round(index * (len(candles) - 1) / max(tick_count - 1, 1))
                for index in range(tick_count)
            }
        )
        volume_axis.set_xticks(tick_positions)
        volume_axis.set_xticklabels(
            [candles[index].timestamp.strftime("%Y-%m-%d\n%H:%M UTC") for index in tick_positions]
        )
        price_axis.set_ylabel("Price")
        volume_axis.set_ylabel("Volume")
        price_axis.grid(alpha=0.2)
        volume_axis.grid(axis="y", alpha=0.2)
        price_axis.set_xlim(-1, len(candles))
        figure.suptitle(
            f"{self._source.name} · {len(candles)} bars · "
            f"{candles[0].timestamp:%Y-%m-%d %H:%M} to "
            f"{candles[-1].timestamp:%Y-%m-%d %H:%M} UTC"
        )


class VisualizationApplication:
    """Parse command-line options and run the candlestick visualizer."""

    def run(self, arguments: Sequence[str] | None = None) -> int:
        """Run the visualization command.

        Args:
            arguments: Optional command-line arguments.

        Returns:
            Process exit status.
        """
        options = self._build_parser().parse_args(arguments)
        logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
        try:
            visualizer = CandlestickVisualizer(
                source=options.source,
                start=self._parse_timestamp(options.start),
                end=self._parse_timestamp(options.end),
                limit=options.limit,
            )
            candles = visualizer.load()
            visualizer.draw(candles, options.output)
        except (FileNotFoundError, OSError, ValueError) as exc:
            LOGGER.error("%s", exc)
            return 1
        return 0

    def _build_parser(self) -> argparse.ArgumentParser:
        """Create the argument parser."""
        parser = argparse.ArgumentParser(
            description="Display downloaded futures Parquet data as a candlestick chart."
        )
        parser.add_argument(
            "source",
            type=Path,
            help="Parquet file or one contract directory, e.g. data/raw/ES/ESU6",
        )
        parser.add_argument("--start", help="Inclusive ISO-8601 timestamp")
        parser.add_argument("--end", help="Exclusive ISO-8601 timestamp")
        parser.add_argument(
            "--limit",
            type=int,
            default=300,
            help="Maximum number of most-recent bars to draw (default: 300)",
        )
        parser.add_argument(
            "--output",
            type=Path,
            help="Save an image instead of opening an interactive window",
        )
        return parser

    def _parse_timestamp(self, value: str | None) -> datetime | None:
        """Parse an ISO-8601 timestamp and normalize it to UTC."""
        if value is None:
            return None
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError("Timestamps must include a timezone, such as Z or +00:00")
        return parsed.astimezone(UTC)


def main(arguments: Sequence[str] | None = None) -> int:
    """Run the visualization application."""
    return VisualizationApplication().run(arguments)


if __name__ == "__main__":
    raise SystemExit(main())
