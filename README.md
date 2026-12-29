# Nexus

Nexus is a Python platform for automated trading, built as event-driven services that talk through Redis Streams.
Today it collects market data and news and scores news sentiment. Strategies, risk checks, order execution and a
dashboard are planned and not built yet; see the [roadmap](#roadmap).

![Preview of the planned Nexus dashboard: a matrix of trading signals per asset and horizon](nexus.gif)

*Design preview of the target dashboard. It is not built yet.*

## What works today

Three packages in one `uv` workspace:

| Package | What it does |
|---|---|
| `nexus-common` | Pydantic event schemas (`MarketEvent`, payload models, `HealthAlert`), structured logging, Redis client |
| `nexus-ingestion` | Streams ticker, order book, trades and 1-minute candles from an exchange (ccxt.pro WebSocket) and polls RSS feeds. Publishes to Redis Streams and stores every event in TimescaleDB. `/health` on port 8080 |
| `nexus-sentiment` | Reads news from Redis, scores it with VADER or FinBERT, matches articles to assets through `data/asset_dictionary.yaml`, and publishes one score per matched asset. `/health` on port 8081 |

```mermaid
flowchart LR
    WS["Exchange WebSocket<br/>(ccxt.pro)"] --> ING[nexus-ingestion]
    RSS[RSS feeds] --> ING
    ING --> ME[["nexus:market-events"]]
    ING --> NE[["nexus:news-events"]]
    ING --> IH[["nexus:ingestion-health-events"]]
    ING --> DB[("TimescaleDB<br/>market_events")]
    NE --> SEN["nexus-sentiment<br/>VADER or FinBERT"]
    SEN --> SE[["nexus:sentiment-events"]]
    SEN --> SH[["nexus:sentiment-health-events"]]
    SEN --> DB2[("TimescaleDB<br/>sentiment_scores")]
    ING -.- H1["/health :8080"]
    SEN -.- H2["/health :8081"]
```

Nothing in this repository reads `nexus:market-events` or `nexus:sentiment-events` yet; the strategy layer will.
[docs/events.md](docs/events.md) describes every stream, event and alert, and the delivery guarantees.

Engineering highlights:

- **Isolated adapters.** Each data source runs as its own task. A crashed adapter is restarted with exponential
  backoff and does not stop the others.
- **Pinned wire format.** Events are flat string maps in Redis. Snapshot tests (syrupy) fail on any change of the format.
- **Tests at several levels.** Unit tests, property-based tests (Hypothesis), contract tests, integration and pipeline
  tests against real Redis and TimescaleDB started by testcontainers, and a smoke test that builds the images, starts
  the Compose stack and follows an article from a local RSS feed to the database. CI requires 85 % coverage.
- **Static checks.** ruff, mypy in strict mode, bandit and detect-secrets run in pre-commit and in CI. CodeQL runs on
  every pull request and weekly.
- **Supply chain.** Dependencies are locked in `uv.lock` and the lock is audited with `pip-audit` in CI. Both images
  are built from the lock file, run as a non-root user, and are scanned with Trivy.
- **Delivery.** If Redis is unavailable, the ingestion publishers keep events in a bounded buffer and send them when it
  is back; when the buffer is full the oldest events are dropped. The ingestion service does not start if one of its
  stream keys holds something other than a stream; if that happens while it runs, the events Redis refuses are dropped
  and reported. The sentiment service uses a consumer group and writes the scores of an article and its acknowledgement
  in one transaction; an unfinished article is scored again, up to a configurable limit. Some edge cases are still
  open, so treat delivery as best effort for now.

## Quick start

You need Docker (with Compose). For development you also need [uv](https://docs.astral.sh/uv/). Outside Docker the
services need a Unix system: the ingestion service does not start on Windows.

```bash
git clone https://github.com/kamil-kolodziej/nexus.git && cd nexus
cp config.example.toml config.toml
cp .env.example .env
docker compose up --build
```

By default the exchange adapter runs against the Binance sandbox and needs no API keys. In another terminal:

```bash
curl localhost:8080/health      # nexus-ingestion
curl localhost:8081/health      # nexus-sentiment
docker compose exec redis redis-cli XLEN nexus:market-events
docker compose exec timescaledb psql -U nexus -c "SELECT event_type, count(*) FROM market_events GROUP BY 1"
```

The example config has no news sources, so nothing reaches the sentiment service. To see scores, add a feed to
`config.toml` (the example file has a commented template) and restart ingestion, then check
`XLEN nexus:sentiment-events` or `SELECT count(*) FROM sentiment_scores`.

Ways to run it:

| Goal | Command |
|---|---|
| Full stack, VADER (default) | `docker compose up --build` |
| Full stack, FinBERT | `NEXUS_PROCESSOR_TYPE=finbert docker compose up --build` |
| One service and its Redis and TimescaleDB | `docker compose up --build nexus-sentiment` |
| Only Redis and TimescaleDB, services on the host | `docker compose -f docker-compose.dev.yml up -d`, then `uv run python -m nexus_ingestion.main` and `uv run python -m nexus_sentiment.main` (after `uv sync`, see below) |

FinBERT makes the image large (transformers and torch) and downloads the `ProsusAI/finbert` model on first start. Its
weights are licensed CC BY-NC-SA 4.0 (non-commercial) according to their Hugging Face page. For a host run with
FinBERT add `--extra finbert` to `uv sync`.

Both services read the same `config.toml`, and environment variables override it. Set `NEXUS_LOG_ENV=development` for
readable console logs instead of JSON. Stop everything with `docker compose down` (add `-v` to delete the data).

## Development

```bash
uv sync --all-packages --extra dev      # creates .venv from uv.lock
uv run pre-commit install               # once per clone: ruff, mypy, bandit, detect-secrets
uv run pre-commit run --all-files

# unit tests with coverage (threshold 85 %)
uv run pytest packages/nexus-common/tests packages/nexus-ingestion/tests/unit packages/nexus-sentiment/tests/unit --cov
# contract tests (snapshots of the Redis wire format)
uv run pytest packages/nexus-ingestion/tests/contract packages/nexus-sentiment/tests/contract --snapshot-warn-unused
# integration and pipeline tests: need a Docker daemon, start their own containers, not the compose stack
uv run pytest packages/nexus-ingestion/tests/integration packages/nexus-sentiment/tests/integration tests/pipeline
# smoke test: needs Docker with Compose 2.24 or newer; builds the images and starts the whole stack
uv run pytest tests/smoke -p no:randomly

# dependency audit, as in CI
uv export --locked --all-packages --all-extras --all-groups --no-emit-workspace --output-file requirements.lock.txt
uv run pip-audit --requirement requirements.lock.txt --no-deps --disable-pip
```

Python 3.12 or newer is required. After changing dependencies run `uv lock` and commit `uv.lock`. More notes for
contributors are in [CLAUDE.md](CLAUDE.md).

## Configuration

Highest priority first: arguments to the settings class, `NEXUS_*` environment variables, `config.toml`
(`NEXUS_CONFIG_FILE` changes the path), defaults. Exchange API keys are read only from `NEXUS_EXCHANGE_API_KEY` and
`NEXUS_EXCHANGE_API_SECRET`, for example in `.env`, which `docker compose` loads. Keys in `config.toml` are ignored.
All options are in [config.example.toml](config.example.toml).

## Roadmap

None of this exists yet. The order is the build order.

1. `nexus-strategies`: a strategy interface and one simple example strategy, such as RSI. Every strategy will emit a
   direction (buy, sell, hold) with a confidence, scoped to a trading horizon (scalp, intraday, swing, position), so
   signals on different horizons can coexist for the same asset.
2. `nexus-aggregator` combines signals into trade intents. `nexus-risk` checks each intent in layers and runs a state
   machine: NORMAL, CAUTIOUS, RESTRICTED, HALTED, EMERGENCY.
3. `nexus-executor`: paper trading first, then real orders through ccxt and ib_insync.
4. `nexus-api` and the dashboard (React, TypeScript), as in the preview above.
5. `nexus-backtest`: replays history through the same strategy and risk code with a simulated executor. Live, paper
   and backtest runs will share one code path.

Later: more exchanges and ML-based strategies.

## Tech stack

Python 3.12, asyncio, pydantic, ccxt.pro, feedparser, FastAPI and uvicorn (health endpoints), VADER and FinBERT
(transformers, optional), Redis Streams, TimescaleDB (asyncpg), structlog, uv, Docker Compose, GitHub Actions.

## License

[GNU AGPL v3.0](LICENSE)
