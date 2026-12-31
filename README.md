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
  is back; when the buffer is full the oldest events are dropped. Neither service starts if a stream key it writes to
  holds something other than a stream; if that happens to an ingestion stream while the service runs, the events Redis
  refuses are dropped and reported. The sentiment service uses a consumer group and writes the scores of an article and its acknowledgement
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

FinBERT makes the image much larger (about 1.4 GB against 180 MB for VADER: transformers and the CPU build of torch;
no GPU is used) and downloads the `ProsusAI/finbert` model (about 440 MB) on first start. Its weights are licensed
CC BY-NC-SA 4.0 (non-commercial) according to their Hugging Face page. Compose keeps the download in the
`huggingface-cache` volume, so a recreated container does not download the model again (without network access it
loads from the volume after about 50 s of retries). `docker compose down -v` removes the volume too. For a host run
with FinBERT add `--extra finbert` to `uv sync`.

`NEXUS_PROCESSOR_TYPE=finbert` without `--build` reuses an existing VADER image: the service then logs
`finbert_dependencies_missing` and exits, and Docker restarts it, with growing pauses, until you run
`NEXUS_PROCESSOR_TYPE=finbert docker compose up --build nexus-sentiment`.

Both services read the same `config.toml`, and environment variables override it. Set `NEXUS_LOG_ENV=development` for
readable console logs instead of JSON. Stop everything with `docker compose down` (add `-v` to delete the data).

### Redis persistence

Both Compose files run Redis with an append-only file, so streams and consumer groups survive a crash of Redis (a
power failure can still cost about the last second). A new installation needs nothing more.

**Migrate a `redis-data` volume written without it once, before the first `docker compose up` with the new file.**
Redis otherwise starts empty, ignoring the old snapshot `dump.rdb`. **Already started it and Redis is empty? Do not
stop it: see "If Redis came up empty" below.**

Run everything in the repository directory. If you use `docker-compose.dev.yml`, first
`export COMPOSE_FILE=docker-compose.dev.yml`; if you use `-p`, also `export COMPOSE_PROJECT_NAME=<name>`.

```bash
docker compose stop
docker rm -f nexus-redis-migrate
docker compose run --rm redis ls /data /data/appendonlydir
```

Go on only if this lists `dump.rdb` and no `appendonlydir`. Without `dump.rdb` there is nothing to migrate (or check
the directory and project name). With `appendonly.aof.manifest` the volume is already migrated: stop, or you replace
it with older data. An `appendonlydir` without the manifest is an interrupted attempt: remove it with
`docker compose run --rm redis rm -r /data/appendonlydir`. Then back up the snapshot and load it into a temporary
Redis without `--appendonly`, which writes the file:

```bash
docker compose run --rm -T redis cat /data/dump.rdb > ~/redis-dump-$(date +%F-%H%M%S).rdb </dev/null
ls -l ~/redis-dump-*.rdb
docker compose run -d --name nexus-redis-migrate redis redis-server
until docker exec nexus-redis-migrate redis-cli PING | grep -q PONG; do sleep 1; done
docker exec nexus-redis-migrate redis-cli CONFIG SET appendonly yes
docker exec nexus-redis-migrate redis-cli --scan
docker exec nexus-redis-migrate redis-cli INFO persistence
```

`CONFIG SET` must answer `OK` and `--scan` must list your streams (if `PING` keeps failing, press Ctrl+C and read
`docker logs nexus-redis-migrate`). Repeat the last command until it shows `aof_enabled:1`,
`aof_rewrite_in_progress:0`, `aof_rewrite_scheduled:0` and `aof_last_bgrewrite_status:ok`. Only then:

```bash
docker stop nexus-redis-migrate && docker rm nexus-redis-migrate && docker compose up -d
docker compose exec redis redis-cli --scan
unset COMPOSE_FILE COMPOSE_PROJECT_NAME
```

**If Redis came up empty**, set the same variables and run `docker compose kill redis` at once (not `stop`, `down` or
`up`). This helps only until `dump.rdb` is overwritten: by the next snapshot, 1 minute to 1 hour after the start, or
by a normal stop. Run `docker compose run --rm redis rm -r /data/appendonlydir` (drops what was written since the
switch) and follow the steps above. If `dump.rdb` is already overwritten but you have a backup, put it back first:

```bash
docker compose run --rm -T redis sh -c 'cat > /data/dump.rdb' < ~/redis-dump-<date>.rdb
```

Going back to a file without `--appendonly` loses data too: what Redis writes then is missing from the append-only
file once you switch forward again.

### Data retention

A new database compresses `market_events` after 7 days and `sentiment_scores` after 30 days, and **deletes
`market_events` older than 90 days** (never `sentiment_scores`). The first deletion comes one day after the database
is created, then daily. The policies work on 7-day chunks, so a row can stay up to a week longer. To keep more, change
the interval in [docker/timescaledb/policies.sql](docker/timescaledb/policies.sql) before the first `docker compose up`.

An existing `timescaledb-data` volume does not get the policies from `docker compose up`: nothing is compressed or
deleted until you apply them.

**Warning: a retention policy permanently deletes data older than its interval, also data collected before the policy
existed.** Go in this order, in the repository directory. If you use `docker-compose.dev.yml`, first
`export COMPOSE_FILE=docker-compose.dev.yml`; if you use `-p`, also `export COMPOSE_PROJECT_NAME=<name>`.

1. Check the size, the oldest row and how many rows (approximately) a 90-day limit would delete:

   ```bash
   docker compose up -d --wait timescaledb
   docker compose exec -T timescaledb psql -U nexus -d nexus -c "SELECT pg_size_pretty(hypertable_size('market_events')) AS size, min(time) AS oldest, count(*) AS rows, count(*) FILTER (WHERE time < now() - INTERVAL '90 days') AS over_90_days FROM market_events"
   ```

   Go on only if `rows` and `oldest` match your data. An empty table means another project name or directory: you are
   looking at a new, empty volume.

2. Back up. Warnings about circular foreign keys are normal; the last command reads the whole file and must print `backup OK`:

   ```bash
   backup=~/nexus-db-$(date +%F-%H%M%S).dump
   docker compose exec -T timescaledb pg_dump -U nexus -Fc nexus > "$backup"
   docker compose exec -T timescaledb pg_restore -f /dev/null < "$backup" && echo "backup OK"
   ```

3. Apply compression only. It deletes nothing and runs in the background:

   ```bash
   grep -v add_retention_policy docker/timescaledb/policies.sql | docker compose exec -T timescaledb psql -U nexus -d nexus -v ON_ERROR_STOP=1
   ```

4. Only if you want old data deleted: choose the interval and add the policy. The first deletion comes a day later.

   ```bash
   docker compose exec -T timescaledb psql -U nexus -d nexus -c "SELECT add_retention_policy('market_events', drop_after => INTERVAL '90 days', initial_start => now() + INTERVAL '1 day')"
   ```

Steps 3 and 4 in one command, with the 90 days of the file (deletes data):

```bash
docker compose exec -T timescaledb psql -U nexus -d nexus -v ON_ERROR_STOP=1 < docker/timescaledb/policies.sql
```

To stop the deletion, or before adding a policy with another interval (applying the file again does not change an
existing policy):

```bash
docker compose exec -T timescaledb psql -U nexus -d nexus -c "SELECT remove_retention_policy('market_events', if_exists => TRUE)"
```

`SELECT * FROM timescaledb_information.jobs` lists the active policies. To restore a backup, follow the
[TimescaleDB instructions](https://www.tigerdata.com/docs/deploy/self-hosted/backup-and-restore/logical-backup), and
**run the command above in the restored database (`-d`) right after the restore, before any restart**. Otherwise the
policy of a new volume, or one saved in the backup, deletes the restored old rows; one from a backup does so at the
next restart, without the one-day delay.

### Unused table in older databases

`init.sql` no longer creates the `health_alerts` table, which no service ever wrote. A database created earlier keeps
it until you drop it once (with `docker-compose.dev.yml`, add `-f docker-compose.dev.yml` after `compose`):

```bash
docker compose exec timescaledb psql -U nexus -d nexus -c 'DROP TABLE IF EXISTS health_alerts;'
```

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
sed -i -E 's/^(torch==[^ +]+)\+cpu /\1 /' requirements.lock.txt   # PyPI does not know the +cpu label (GNU sed)
uv run pip-audit --requirement requirements.lock.txt --no-deps --disable-pip --strict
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
