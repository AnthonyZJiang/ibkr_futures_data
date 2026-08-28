# Using this project with uv

This project is a standard PEP 621 package (hatchling build backend), so it
works with [uv](https://docs.astral.sh/uv/) with no configuration changes.
`uv` replaces `pyenv` + `venv` + `pip`: it can install Python itself, create
the virtual environment, and install dependencies — all much faster.

## Prerequisites

Install uv if you don't have it:

```shell
curl -LsSf https://astral.sh/uv/install.sh | sh
```

Verify:

```shell
uv --version
```

## Setup

From the project root (`ibkr_futures_data/`):

```shell
uv venv --python 3.12
uv pip install -e ".[dev]"
```

That's it. `uv venv` creates `.venv/` and downloads a CPython 3.12
interpreter automatically if none is available (the project requires
`>=3.12,<3.13`). The second command installs the package in editable mode
with the `dev` extras (pytest, ruff, mypy, pytest-cov, pytest-mock,
factory-boy).

If you also want the candlestick-preview dependency:

```shell
uv pip install -e ".[dev,visualization]"
```

### Optional: exact-parity IBKR API

The `ibapi` dependency on PyPI is IBKR's Python API distribution. For exact
parity with your installed TWS API release, replace it with the bundled
source:

```shell
uv pip install --force-reinstall ~/IBJts/source/pythonclient
```

## Running commands

Either activate the environment:

```shell
source .venv/bin/activate
ibkr-futures-download --check
```

or skip activation entirely with `uv run`:

```shell
uv run ibkr-futures-download --check
uv run ibkr-futures-download --discover-only
uv run ibkr-futures-download
```

Note: `uv run` only auto-syncs project environments managed via
`uv sync` / a lockfile. With the `uv venv` + `uv pip install` workflow shown
here it simply executes inside `.venv`; if dependencies change, re-run the
`uv pip install` command.

All CLI usage from the main README applies unchanged:

```shell
# Delayed data with explicit UTC bounds
uv run ibkr-futures-download \
  --port 7496 \
  --market-data delayed \
  --start 2024-01-01T00:00:00Z \
  --end 2026-07-24T00:00:00Z

# Candlestick preview
uv run python scripts/visualize_candles.py data/raw/ES/ESU4 --limit 300

# Cleanup (dry run by default; --apply to commit)
uv run ibkr-futures-cleanup
```

## Development checks

```shell
uv run ruff check .
uv run mypy
uv run pytest
```

## Updating dependencies

Upgrade everything to the latest versions allowed by `pyproject.toml`:

```shell
uv pip install -e ".[dev]" --upgrade
```

Or upgrade a single package:

```shell
uv pip install --upgrade pyarrow
```

## Alternative: uv-managed project workflow (optional)

If you prefer uv to fully manage the environment and a lockfile, you can also
use the project workflow instead of `uv venv` + `uv pip`:

```shell
uv sync --extra dev --extra visualization   # creates .venv + uv.lock, installs everything
uv run pytest
```

This generates a `uv.lock` file. Both workflows are supported; pick one and
stick with it. The `uv venv`/`uv pip` workflow above matches the existing
README most closely and does not add new files to the repo.

## Troubleshooting

- **Wrong Python version**: force it with `uv venv --python 3.12` (uv will
  download that interpreter if missing). Recreate the env with
  `rm -rf .venv && uv venv --python 3.12` if an older interpreter was picked.
- **Stale console scripts**: reinstall with `uv pip install -e .` after
  changing `[project.scripts]` in `pyproject.toml`.
- **Tests fail with `ModuleNotFoundError: No module named 'tzdata'`** (or
  `ZoneInfoNotFoundError`): `tzdata` is a project dependency precisely
  because uv's standalone Python builds can miss the system timezone
  database. Re-run `uv pip install -e ".[dev]"` to pick it up.
- **`uv run` says the environment is out of sync**: you are likely mixing
  `uv sync` and `uv pip` workflows; re-run `uv pip install -e ".[dev]"`.
