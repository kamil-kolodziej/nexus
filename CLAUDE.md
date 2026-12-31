# CLAUDE.md

Guidance for Claude Code and contributors working in this repository.

## What this is

Python monorepo for an automated trading platform. Three packages exist:

| Package | Contents |
|---|---|
| `packages/nexus-common` | Pydantic schemas (`MarketEvent` + payload models, `HealthAlert`, enums), config helpers, `configure_logging`, `create_redis_client`, `HealthPublisher`, `HealthEndpoint` (`nexus_common.monitoring`), `BatchWriter` (`nexus_common.persistence`); the last two need the optional extra `service` |
| `packages/nexus-ingestion` | Service: ccxt.pro exchange adapter + RSS news adapter → Redis Streams and TimescaleDB; `/health` on :8080 |
| `packages/nexus-sentiment` | Service: scores news from Redis with VADER or FinBERT, fans out one score per matched asset; `/health` on :8081 |

## Data flow

```
exchange (ccxt.pro WS: ticker, order book, trades, 1m OHLCV) ─┐
RSS feeds (polled) ────────────────────────────────────────────┴→ nexus-ingestion
    ├→ nexus:market-events            (TICK, ORDER_BOOK_UPDATE, TRADE, CANDLE)
    ├→ nexus:news-events              (NEWS_ARTICLE)
    ├→ nexus:ingestion-health-events  (HealthAlert)
    └→ TimescaleDB market_events      (every event, payload as JSONB)

nexus:news-events → nexus-sentiment (consumer group nexus-sentiment-group, data/asset_dictionary.yaml)
    ├→ nexus:sentiment-events         (SENTIMENT_SCORE per matched asset, or asset=None)
    ├→ nexus:sentiment-health-events
    └→ TimescaleDB sentiment_scores
```

All `nexus:*` names are Redis Streams, configurable in `config.example.toml`. Nothing in this repo consumes
`nexus:market-events` or `nexus:sentiment-events`. Health alerts are published only to the two `nexus:*-health-events`
streams (each capped, lengths configurable) and logged (alert type and adapter, not the message); they are not
persisted in TimescaleDB, and there is no metrics endpoint.

## Commands

Python 3.12+ and [uv](https://docs.astral.sh/uv/). `uv.lock` is committed; CI and the images install from it.

```bash
uv sync --all-packages --extra dev                     # .venv with all three packages, test tools and pre-commit
uv sync --all-packages --extra dev --extra finbert     # optional: transformers + torch (CPU build on Linux)
uv run pre-commit install                              # once per clone
uv run pre-commit run --all-files                      # ruff, ruff-format, mypy, bandit, detect-secrets

uv run pytest                                          # all testpaths, including integration; not tests/smoke
uv run pytest packages/nexus-common/tests packages/nexus-ingestion/tests/unit packages/nexus-sentiment/tests/unit   # no Docker
uv run pytest tests/pipeline packages/nexus-ingestion/tests/integration packages/nexus-sentiment/tests/integration   # Docker daemon
uv run pytest tests/smoke -p no:randomly             # builds and starts the whole Compose stack, needs Docker
uv run pytest packages/nexus-ingestion/tests/contract packages/nexus-sentiment/tests/contract --snapshot-update      # intended format change
uv run pytest "packages/nexus-ingestion/tests/unit/test_exchange_adapter.py::TestTickNormalization::test_valid_ticker_produces_tick_event"
uv lock                                                # after any dependency change; CI runs `uv lock --check`
```

Tests run in a random order (`pytest-randomly`), locally and in CI (except `tests/smoke`, whose steps depend on each other). The header prints the seed (`-q` hides it):
`--randomly-seed=<n>` (or `last`) repeats that order, `-p no:randomly` keeps the order of the files.

CI (`.github/workflows/ci.yml`) installs with `uv sync --locked`: `uv lock --check` and pre-commit, unit tests with
`--cov` (fails under 85 %), contract tests with `--snapshot-warn-unused`, integration and pipeline tests, the smoke
test (its own job), `pip-audit` on the exported lock (all packages, extras and groups, including `[finbert]`; torch's
`+cpu` label is stripped first, and `--strict` fails on any skipped dependency), Trivy scan of both images. CodeQL has
its own workflow. CI runs for `main` and pull requests to it, so run the smoke test locally before merging a change to a
Dockerfile, a Compose file, configuration loading, `main.py`, `init.sql`, `policies.sql` or stream names.

```bash
cp config.example.toml config.toml                     # read by both services; NEXUS_CONFIG_FILE overrides the path
docker compose -f docker-compose.dev.yml up -d         # Redis :6379 + TimescaleDB :5432 only
uv run python -m nexus_ingestion.main
uv run python -m nexus_sentiment.main

cp .env.example .env                                   # docker-compose.yml loads it as env_file
docker compose up --build                              # infra + both services
NEXUS_PROCESSOR_TYPE=finbert docker compose up --build nexus-sentiment   # image with transformers + torch
```

`NEXUS_LOG_ENV=development` gives console logs instead of JSON.

MCP: `.mcp.json` provides a Postgres server (restricted, read-only) and a Redis server for the local stack. They need
`docker-compose.dev.yml` running. Keep only the dev credentials of the compose file there, never real ones.

## Conventions and invariants

- **`MarketEvent`** (`nexus_common.schemas`) is the envelope for everything on the wire: `source`,
  `asset: str | None`, `timestamp` (naive values are taken as UTC, aware values are converted to UTC;
  `HealthAlert.timestamp` and `NewsArticle.published_at` likewise), `event_type: EventType`, `schema_version` (`X.Y.Z`),
  `payload: dict`. The envelope does **not** validate the payload: consumers call `event.validated_payload()` or
  `Model.model_validate(event.payload)`. Payload models enforce finite numbers (no `NaN` or `Infinity`); `Tick`
  ask ≥ bid > 0; `OrderBookUpdate` bids descending, asks ascending; `Candle` high/low bounds; `NewsArticle` http(s)
  URL without whitespace or control characters, at most 2048 characters, and `body_summary` ≤ 1000 chars;
  `SentimentScore` score in [-1, 1], confidence in [0, 1], `asset` `None` or non-empty, `model_id` without `/`.
- **Wire format**: `to_redis_fields()` / `from_redis_fields()` give a flat `str` map (`asset=None` ↔ `""`, payload
  as JSON). Syrupy snapshots in `tests/contract/__snapshots__/` pin it; a snapshot diff is a breaking change.
- **Adapters** subclass `BaseAdapter` (`connect / subscribe / run / stop`) and reach the rest of the service only
  through the injected `event_callback`, `health_callback` and `malformed_callback`. Report dropped events through
  `record_malformed(reason)` / `record_stale()`; the `malformed_callback` reaches the `GapDetector`, which sends one
  `MALFORMED_SPIKE` per spike (it ends after a minute at or below the threshold). Each drop reason is logged at
  WARNING at most once a minute; the detector's periodic check runs `flush_drop_logs()` to report held-back counts.
  Emit with `await self._emit_event(event)` (validates the payload against its model (an invalid event is counted as
  malformed and dropped), counts the event, accepts sync or async callbacks). Adapters never import publishers or
  writers; `main.py` wires everything (and registers no exchange adapter when `subscribed_assets` is empty).
- **Data gaps**: `main.py` registers every subscribed stream with `GapDetector.expect` (from
  `ExchangeAdapter.expected_streams()`), so one that never delivers is reported too. A stream is adapter + asset +
  event type; its threshold is `gap_threshold` times 1 (ticker, order book), 3 (1m candles) or 5 (trades). Other event
  types (news, sentiment) are not monitored. Each gap gives one `DATA_GAP` and, when events resume, one
  `DATA_GAP_RESOLVED`.
- **Task isolation**: long-running work is `asyncio.create_task` + `add_done_callback`, never `TaskGroup`, so one
  failure does not cancel siblings. `IngestionService` restarts a crashed adapter with exponential backoff
  (`[supervisor]`); the attempt counter resets after `restart_reset_after` seconds of stable running, and a `run()`
  that returns while the service is running is treated as a crash. `ExchangeAdapter.run()` waits on its watch tasks
  with `asyncio.wait(..., ALL_COMPLETED)` and cancels and awaits them in a `finally`. A watch task that crashes is
  logged at once (`watch_task_failed`); `run()` raises its exception only after all the others have ended.
  Adapters ignore the fetch and watch errors caused by `stop()`.
  `asyncio.gather(..., return_exceptions=True)` is used only on shutdown.
- **Exchange adapter status**: `ExchangeAdapter` counts consecutive failures per stream (`<method>:<asset>`). Any
  exception from a `watch_*` call counts and sets that stream's backoff, also a `CancelledError` that ccxt causes by
  closing a connection itself (a watch loop ends only when its own task is cancelled or the adapter is stopping); a
  success clears the count; an error while processing an update does not count. The status is derived: `DOWN` when a stream reaches `max_reconnect_attempts`,
  `RECONNECTING` while any stream fails or nothing has been received yet, otherwise `CONNECTED`. A quiet stream is not
  a failure. Alerts are sent only when the status changes; the first `CONNECTED` after `connect()` is silent unless an
  earlier alert is still open.
  The count of a failed stream is cleared only by its next update, so a stream that failed on a rarely traded asset
  keeps the adapter unhealthy until data arrives.
- **Feed parsing**: feedparser runs only in a child process (`adapters/feed_parser.py`, started as a script), because
  its regular expressions can hold the GIL for minutes on a small hostile body. The child is killed after 60 s
  (`parse_timeout`, includes its start) and on cancellation; a timeout is a source failure like a failed fetch. Tests
  replace `news_adapter.parse_feed`; a patch of `feedparser` does not reach the child. The child
  returns at most 500 entries (`rss_feed_cut` is logged when a feed has more) with every field cut, because parsing can
  multiply the size of a feed, and its address space is limited to 512 MB. The dedup stores hold SHA-256 digests. A
  link counts as published only once its article was handed to `event_callback`. Broken entries with a usable link are
  kept in a second store of the same size (link digest → input digest), so each is counted once and normalized again
  only when its texts change or its date becomes usable or unusable.
- **Redis**: Streams only (`XADD` with approximate `MAXLEN`); no Pub/Sub, no key/value state. Ingestion's
  `RedisPublisher` buffers in a bounded deque on failure and when a `publish` call is cancelled. While a backlog
  exists, `publish` only appends to it; a background task drains it oldest first, in pipelines of at most 500
  commands, every 5 s and once more (at most 5 s) on stop. Order is kept per publisher, except between concurrent
  `publish` calls that race the start of an outage and for a command that fails alone inside a pipeline (the ones
  accepted after it are not sent again, so it is written behind them). A `WRONGTYPE` reply is permanent: the event
  is dropped, logged (`redis_events_refused`) and one `REDIS_PUBLISH_REFUSED` alert is sent until Redis accepts an
  event again. Every other failure is retried. `IngestionService.start()` fails when one of its three stream keys
  is not a stream. So does `SentimentService.start()` for its output and health keys. While Redis refuses the market
  events, `/health` says so instead of "disconnected".
  Overflow drops the oldest events; it is logged and counted (`dropped_total`), and one `REDIS_BUFFER_OVERFLOW`
  alert is sent after recovery. Delivery is at-least-once: a chunk whose reply was lost is sent again. Events still
  buffered after the last attempt are lost (`redis_buffer_discarded_on_stop`). `HealthPublisher` never buffers.
  `create_redis_client` always sets explicit socket timeouts (the redis-py default differs between 7 and 8) and uses the
  asyncio `Retry` class, so a command may be retried after the server executed it: publishes are at-least-once and a
  timed-out or retried `XADD` may leave a duplicate entry. Ingestion uses a 5 s timeout and one retry. Sentiment uses no
  retries, `encoding_errors="replace"` (an entry with invalid UTF-8 would otherwise block the sweep) and derives
  `socket_timeout` from `block_timeout` (`block_timeout / 1000 + 5` s; `block_timeout` must be > 0) so a blocking
  `XREADGROUP` never outlasts the socket timeout.
- **Sentiment delivery**: `nexus-sentiment` does not buffer. `ScorePublisher` writes all scores of one article and the
  `XACK` of its input message in one `MULTI/EXEC`. If inference fails or Redis does not apply the transaction, the
  message stays pending and the `XAUTOCLAIM` sweep (at start, then every `claim_sweep_interval` s; entries idle for
  `pending_claim_threshold` s) scores it again, up to `max_deliveries` deliveries; then it is ACKed with a
  `DEAD_LETTER_CLAIMED` alert. Pending entries trimmed from the stream are reported by one `PENDING_NEWS_TRIMMED` alert
  per sweep, except the message being scored; an unpublished count goes into the next alert, and `stop()` reports what
  is left. The sweep claims one entry per call, because every claim counts as a delivery. Two
  failures are not retried, because the message is already ACKed: a command that fails while `EXEC` runs (see
  Pitfalls), and a reply to `EXEC` that is lost after Redis applied it. In the second case the scores are in the
  output stream, but their TimescaleDB rows are never queued. Malformed messages (envelope, payload, or a schema
  major other than 1) are ACKed at once, counted and reported with at most one `MALFORMED_EVENT` alert per 60 s;
  the alert is sent when its 60 s window ends, or on `stop()`; if it cannot be published, the count carries over to the next window. Messages are processed one at a time. `stop()` waits up to `shutdown_timeout` s for the message in progress; one that does not
  finish stays pending. The TimescaleDB rows are queued after `EXEC` and are lost if the process dies before the
  writer flushes them. One replica is the supported setup.
- **TimescaleDB**: the writer is `nexus_common.persistence.batch_writer.BatchWriter`; each service passes table,
  columns and a `to_record` function through its `TimescaleWriter` subclass. It batches through a bounded
  `asyncio.Queue` into `copy_records_to_table`; a batch is retried 3 times, then dropped with a `PERSISTENCE_ERROR` alert.
  `docker/timescaledb/policies.sql` compresses `market_events` after 7 days and `sentiment_scores` after 30, and deletes
  `market_events` after 90 days; the intervals are defined only there. Keep its `add_retention_policy` call on one line:
  the README drops that line with `grep` to apply compression only.
- **Logging**: structlog only, `structlog.get_logger()` at module level or `.bind(adapter_id=...)` per object.
  Snake_case event name plus keyword args, no format strings: `logger.warning("redis_publish_failed", error=str(exc))`.
  Only `main.py` calls `configure_logging(env=config.log_env)`, right after loading config; stdlib loggers
  (uvicorn, asyncpg, ccxt) go through the same renderer.
- **Config** (`IngestionConfig`, `SentimentConfig`; pydantic-settings, prefix `NEXUS_`), highest wins: init kwargs →
  `NEXUS_*` env vars → TOML (`NEXUS_CONFIG_FILE`, default `./config.toml`) → defaults. An explicit
  `NEXUS_CONFIG_FILE` must be an existing file; only the default `./config.toml` may be absent. List variables
  (`NEXUS_SUBSCRIBED_ASSETS`, `NEXUS_ACTIVE_ASSETS`) accept CSV or JSON (`nexus_common.config.StrList`). Ingestion
  maps TOML through the `_TOML_FIELDS` table (section → key → field), sentiment through `_TOML_KEYS` (the keys of
  `[sentiment]`); both warn about names they do not know. A new field needs an entry there, a non-default value in the
  service's `tests/fixtures/config_all_fields.toml` and an assertion in `test_toml_all_sections_map_correctly`.
  `[sentiment] redis_url`, `timescaledb_dsn` and `input_stream` fall back to `[redis] url`, `[timescaledb] dsn` and
  `[redis] news_events_stream`. `NEXUS_NEWS_EVENTS_STREAM` also sets sentiment's `input_stream` (above TOML, below
  `NEXUS_INPUT_STREAM`). `active_assets` must not be empty.
- **Secrets**: exchange keys only via `NEXUS_EXCHANGE_API_KEY` / `NEXUS_EXCHANGE_API_SECRET`, held as `SecretStr`;
  keys in TOML are ignored with a `toml_credentials_ignored` warning. Python never reads `.env`, only `docker compose`
  does. The Redis URL and the database DSN are `SecretStr` too (`.get_secret_value()` where they are used); special characters in their passwords must be percent-encoded, or startup fails. Redis URLs
  are logged without credentials or query string. Log lines never contain a feed URL (it can carry an API token): log
  `source_name`, and for a failed fetch or parse the exception type and status, never its text (aiohttp quotes the URL
  in it). For the same reason `NewsSourceConfig.url` is left out of the `repr`, and relative entry links are resolved
  against the feed URL without its user info and query; the same values are removed from links that got them from the
  document's `xml:base`. The same holds for an exchange or adapter failure: log `error_type`, never the text or
  `exc_info`, because ccxt quotes the signed request URL. Handle such an error after leaving its `except` block: an
  exception raised inside it is chained to the first one, and its traceback quotes both. Mark deliberate dev
  credentials `# pragma: allowlist secret` (detect-secrets, `.secrets.baseline`). An unknown key
  in a news source is named in the error only when it looks like a setting name (`nexus_common.config.loggable_name`).
- **Tests** per package: `tests/unit/` (mocked), `tests/contract/` (syrupy), `tests/integration/` (testcontainers
  starts its own containers; the compose stack is not needed). `tests/pipeline/` in the repository root runs both
  services together: RSS document → Redis → score → TimescaleDB. TimescaleDB tests take the `schema_dsn` fixture of
  the root `conftest.py` (image of `docker-compose.yml`, schema of `init.sql`). pytest settings live in the root
  `pyproject.toml` only: a `[tool.pytest.ini_options]` table in a package would hide the root `conftest.py`.
  Wiring tests (`unit/test_main.py`) replace `configure_logging`: the real one caches loggers, and
  `structlog.testing.capture_logs()` then sees nothing in later tests. Test the health app with `httpx.AsyncClient` and
  `ASGITransport`, not `fastapi.testclient` (Starlette deprecates its `httpx` transport). Ruff relaxes `S`, `B`, `ASYNC`
  in tests.
- **Pipeline and smoke tests**: `tests/pipeline` runs the services in one process and covers every change to the data
  path. `tests/smoke` runs the real images with `docker-compose.yml` and stays one scenario; details and edge cases
  belong in the other tests. A change to data passed between services extends `tests/pipeline`. A new service is added
  to `tests/pipeline` (its output is asserted) and to `tests/smoke` (its container, its `/health` and one output).

## Pitfalls

- Integration tests skip only when `testcontainers` cannot be imported, not when Docker is unavailable.
- `processor_type = "finbert"` without the `[finbert]` extra logs `finbert_dependencies_missing` and exits with code 1
  (under Compose it is restarted until the image is built with `NEXUS_PROCESSOR_TYPE=finbert`). The first FinBERT run
  downloads `ProsusAI/finbert` from Hugging Face; Compose keeps it in the `huggingface-cache` volume. Unit tests
  mock the pipeline; some skip depending on whether `transformers` is installed.
- `SentimentScore.confidence` differs by model: VADER's is `abs(compound)` (sentiment strength, near 0 for neutral
  text), FinBERT's is the class probability. Do not filter both with one threshold.
- The sentiment consumer group is created at `$`: news published before the group first exists is never scored.
- `ExchangeAdapter` drops any event whose timestamp is more than `timestamp_tolerance` s from now. Such events are
  counted as stale, not malformed, and logged at WARNING (rate-limited).
  Candles get an extra 60 s into the past, because their timestamp is the start of the interval.
  An order book without a timestamp (binance spot, straight after the REST snapshot) gets the receive time.
- `init.sql` and `policies.sql` run only on an empty TimescaleDB volume; the README ("Data retention") describes
  applying the policies to an existing one, which can delete data. `schema_dsn` runs only `init.sql`: the policy tests
  apply `policies.sql` in a transaction that is rolled back, because committed jobs would delete the old rows other tests
  insert.
- Both Compose files run Redis with `--appendonly yes`. A `redis-data` volume written without it must be migrated
  before the first `docker compose up` with that setting: Redis then loads only the append-only file, starts empty,
  and overwrites `dump.rdb` with its next snapshot or on a normal stop. Going back to no append-only file and forward
  again loses what was written in between. Steps: README, "Redis persistence".
- The smoke test has its own `tests/smoke/config.toml`; a new required setting must be added there too.
- Both services share the `NEXUS_` prefix and field names (`health_port`, `redis_url`, `batch_size`, `log_env`, ...);
  an exported variable affects both when run from one shell.
- `HealthEndpoint.start()` raises `OSError` when the health port is busy, so the service fails at startup.
- Redis transactions do not roll back: if one command fails while `EXEC` runs, the others, including the `XACK`, are
  still applied. The sentiment service therefore refuses to start when the output key is not a stream. Its Redis client
  must keep `max_retries=0`: a retried `EXEC` would publish the scores twice.
- `HealthPublisher`, `HealthEndpoint` and the TimescaleDB writer exist once, in `nexus-common`. `RedisPublisher`
  exists only in ingestion.
- CI's ruff and mypy are the versions pinned in `.pre-commit-config.yaml`; newer local versions report extra
  findings. mypy (strict) checks `packages/*/nexus_*` only, not tests.

## Documentation

- `docs/events.md` is the public description of streams, payloads, alerts and delivery. Update it in the same change as
  the code.
- When a feature is delivered, move it from "Roadmap" to "What works today" in `README.md` in the same change.
