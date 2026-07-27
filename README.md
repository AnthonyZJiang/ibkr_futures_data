# IBKR Futures History Downloader

Downloads one-minute `TRADES` history for dated ES and NQ futures contracts
through the official IBKR TWS API. Each contract starts 14 days before the
previous same-symbol contract's expiry, preserving the roll overlap while
avoiding mostly illiquid early history. Data includes the full Globex session
(`useRTH=0`), is normalized to UTC, and is kept contract-by-contract so no hidden
roll rule changes the source prices.

## IBKR limitations

- Individual expired futures data is normally unavailable more than two years
  after expiration. The program reports the actual head timestamp returned by
  IBKR and does not claim unavailable history.
- One-minute history is requested in one-day chunks aligned to the `16:00`
  America/Chicago Globex session close.
- Historical requests are paced below 60 requests per rolling 10 minutes.
- Market-data permissions still apply. Use delayed mode if your account has
  delayed, but not live, CME data.

These limits mean IBKR is not a source of unlimited historical intraday futures
data. A separate data vendor is required if the iOS trainer needs older
one-minute contracts than IBKR retains.

## Setup

1. Install and log in to TWS or IB Gateway.
2. In **Global Configuration > API > Settings**, enable socket clients and note
   the socket port. Defaults are TWS live `7496`, TWS paper `7497`, Gateway live
   `4001`, and Gateway paper `4002`.
3. Confirm the account has CME market-data permission, or select delayed data.
4. Create and install this project:

```shell
cd /Users/user/future_trader3_ws/ibkr_futures_data
PYENV_VERSION=3.12.12 pyenv exec python -m venv .venv
.venv/bin/python -m pip install -e ".[dev]"
```

The `ibapi` dependency is IBKR's Python API distribution. For exact parity with
your installed TWS API release, download the API bundle from IBKR and replace it
with the bundled source:

```shell
.venv/bin/python -m pip install --force-reinstall ~/IBJts/source/pythonclient
```

## Usage

Validate the local CLI without contacting TWS:

```shell
.venv/bin/ibkr-futures-download --check
```

Inspect contracts returned by a paper TWS session:

```shell
.venv/bin/ibkr-futures-download --discover-only
```

Download the active ranges of all available ES and NQ contracts:

```shell
.venv/bin/ibkr-futures-download
```

Use delayed data through IB Gateway paper trading and set explicit bounds:

```shell
.venv/bin/ibkr-futures-download \
  --port 7496 \
  --market-data delayed \
  --start 2024-01-01T00:00:00Z \
  --end 2026-07-24T00:00:00Z
```

Run `--help` for host, client ID, symbol, output, timeout, retry, and pacing
options. Bounds are UTC; `--start` is inclusive and `--end` is exclusive.
Contracts whose active ranges do not intersect those bounds are skipped before
any historical-data request.
Interrupted runs are safe to restart with the same arguments.

## Candlestick preview

Install the visualization dependency, then point the test script at one contract
directory or one monthly Parquet file:

```shell
.venv/bin/python -m pip install -e ".[visualization]"
.venv/bin/python scripts/visualize_candles.py data/raw/ES/ESU4 --limit 300
```

Use UTC bounds to inspect a specific interval, or save the chart without opening
an interactive window:

```shell
.venv/bin/python scripts/visualize_candles.py data/raw/ES/ESU4 \
  --start 2024-05-24T12:00:00Z \
  --end 2024-05-24T21:00:00Z \
  --output artifacts/esu4.png
```

Preview removal of far-month bars that precede the prior contract's expiration
by more than the retained 14-day rollover overlap:

```shell
.venv/bin/ibkr-futures-cleanup
```

The cleanup command is a dry run by default. Stop every active downloader before
applying the reported changes to Parquet files and checkpoint metadata. Before
changing anything, an applied cleanup backs up every affected Parquet partition
and the complete checkpoint database under `data/backups/`:

```shell
.venv/bin/ibkr-futures-cleanup --apply
```

## Output

Monthly Parquet files:

```text
data/raw/ES/ESU6/2026/07.parquet
data/raw/NQ/NQU6/2026/07.parquet
```

Columns are `con_id`, UTC `timestamp`, `open`, `high`, `low`, `close`, `volume`,
`wap`, and `bar_count`. `data/checkpoints.sqlite3` records contracts, request
attempts, errors, and aggregate coverage. Parquet updates use atomic replacement
and deduplicate `(con_id, timestamp)`.

The one-minute files are the canonical input for later resampling into 5-minute,
15-minute, 30-minute, hourly, four-hour, daily, and weekly ICT views.

## Development checks

```shell
.venv/bin/python -m ruff check .
.venv/bin/python -m mypy
.venv/bin/python -m pytest
```
