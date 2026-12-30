# Events

What the two services write to Redis Streams, and what a consumer can rely on. The models are in
`packages/nexus-common/nexus_common/schemas/`.

## Streams

| Stream (default name) | Written by | Entries | Max length |
|---|---|---|---|
| `nexus:market-events` | `nexus-ingestion` | `TICK`, `ORDER_BOOK_UPDATE`, `TRADE`, `CANDLE` | 100,000 |
| `nexus:news-events` | `nexus-ingestion` | `NEWS_ARTICLE` | 10,000 |
| `nexus:ingestion-health-events` | `nexus-ingestion` | health alerts | 5,000 |
| `nexus:sentiment-events` | `nexus-sentiment` | `SENTIMENT_SCORE` | 50,000 |
| `nexus:sentiment-health-events` | `nexus-sentiment` | health alerts | 5,000 |

Names and lengths can be changed in the configuration (`config.example.toml`). Redis trims the oldest entries at
approximately the maximum length (`MAXLEN ~`), whether or not a consumer has read them.

The only consumer in this repository is `nexus-sentiment`, which reads `nexus:news-events` through the consumer group
`nexus-sentiment-group`. Nothing reads the other four streams yet.

## Event envelope

Every entry in the market, news and sentiment streams is a `MarketEvent` with six string fields:

| Field | Content |
|---|---|
| `source` | Producer: `<exchange id>:exchange`, `<news source name>:news`, `nexus-sentiment:vader` or `nexus-sentiment:finbert` |
| `asset` | Asset such as `BTC/USDT`; an empty string means no asset |
| `timestamp` | ISO 8601 in UTC, for example `2026-03-22T14:30:00.123000+00:00`. The fraction is missing when it is zero |
| `event_type` | One of the types below |
| `schema_version` | `X.Y.Z`; all events are `1.0.0` today |
| `payload` | JSON object; non-ASCII characters are written as `\uXXXX` |

In Python, `MarketEvent.from_redis_fields(fields)` reads an entry (the Redis client must decode responses) and
`event.validated_payload()` returns the payload model. Reading the envelope does not validate the payload.

## Market events

`nexus-ingestion` watches four streams per subscribed asset through ccxt.pro. `timestamp` is the exchange's time. All
numbers are finite, and a whole number can appear without a decimal point.

**`TICK`**: best bid and ask.

| Field | Content |
|---|---|
| `bid`, `ask`, `last` | Prices > 0, `ask` ≥ `bid` |
| `volume_24h` | ≥ 0: volume in the quote currency. Without the exchange's quote volume it is the base volume times the volume-weighted average price, or times `last` when there is none; 0 if the exchange sends no volume |

**`ORDER_BOOK_UPDATE`**: a snapshot of the top of the book, not a delta.

| Field | Content |
|---|---|
| `bids`, `asks` | Up to 10 `[price, quantity]` pairs each, best price first. One side can be empty |
| `depth` | Number of levels on the longer side |

A book without an exchange time gets the time it was received.

**`TRADE`**: one executed trade.

| Field | Content |
|---|---|
| `trade_id` | The exchange's ID, not empty |
| `price`, `amount` | > 0 |
| `side` | `buy` or `sell` |
| `taker_or_maker` | `taker`, `maker` or `null` |

**`CANDLE`**: a one-minute candle.

| Field | Content |
|---|---|
| `open`, `high`, `low`, `close` | Prices > 0; `high` and `low` enclose `open` and `close` |
| `volume` | ≥ 0 |
| `timeframe` | Always `1m` |

`timestamp` is the start of the minute. An open candle is sent again whenever it changes, with the same `timestamp`,
and nothing marks the final version.

Events with a timestamp more than 60 s (`timestamp_tolerance`) from the current time are dropped; candles may be 60 s
older than that.

## News events

**`NEWS_ARTICLE`**: one entry of an RSS or Atom feed. `asset` is empty and `timestamp` is the time of processing.

| Field | Content |
|---|---|
| `headline` | Plain text, 1 to 500 characters |
| `body_summary` | Plain text, up to 1,000 characters, can be empty |
| `url` | Absolute `http` or `https` URL, up to 2,048 characters |
| `source_name` | Name of the source in the configuration |
| `published_at` | Publication time from the feed in UTC; the time of processing if the feed gives none |
| `related_assets` | Always `[]` today |

Limits of each poll (every 300 s by default):

- The download may take 30 s and be 5 MB large. A child process parses the feed and is killed after 60 s. Beyond any
  of these limits the poll fails and `NEWS_SOURCE_DOWN` is sent.
- Only the first 500 entries of a feed are read. The rest is skipped with a log line, without an alert.
- An entry without a title or a usable link, or with a link over 2,048 characters, is dropped as malformed.
  It is counted once, not on every poll. A broken entry with a usable link is published if a later poll finds it
  fixed.
- Headline and summary are cut between words. A field whose raw value reaches 16 times its limit is cut there before
  the markup is removed; if the remaining text is within the limit, its last word is dropped.

Each source publishes a link once. It remembers, in memory, the last 10,000 links it published (entries without a
usable link take places in the same memory). A link counts as published once the article was handed to the
publisher, also when the publisher only buffers it; if handing it over fails, the next poll tries again, which can
duplicate the `market_events` row. Events dropped by a full buffer or lost on stop are not sent again. After a
restart of the service the articles still in the feed are published again.

## Sentiment events

**`SENTIMENT_SCORE`**: the score of one article for one asset. `timestamp` is the time of scoring, not of publication.

| Field | Content |
|---|---|
| `article_url` | `url` of the article |
| `asset` | Same as in the envelope, but `null` instead of an empty string |
| `score` | -1 (negative) to 1 (positive) |
| `confidence` | 0 to 1; the meaning depends on the model |
| `sentiment_label` | `positive`, `negative` or `neutral` |
| `model_id` | `vader:<version of vaderSentiment>` or `finbert:<version of transformers>` |

| | VADER | FinBERT |
|---|---|---|
| `score` | VADER's compound value | P(positive) - P(negative) |
| `confidence` | Absolute value of `score`: strength, not certainty | Probability of the most likely class |
| `sentiment_label` | `positive` from 0.05, `negative` from -0.05 | Most likely class; `neutral` on a tie |

Do not apply one confidence threshold to both models.

The model scores headline and summary once per article. The service then writes one event per matched asset, all with
the same score. An asset matches when the text contains one of its terms from `data/asset_dictionary.yaml` or when it
is in `related_assets`, and only if it is listed in `active_assets` (default `BTC/USDT`). The dictionary also has IDs
such as `sector:crypto` and `company:COIN`. At most 50 assets (`max_fan_out`) are used. An article without a match
gives one event without an asset.

## Health alerts

Entries in the two health streams are not `MarketEvent`s. They have six string fields: `alert_type`, `adapter_id` (the
component concerned), `asset` (set only for the two data gap alerts, otherwise empty), `severity` (`HIGH`, `MEDIUM` or
`LOW`), `timestamp` (as above) and `message` (text for people; do not parse it).

### `nexus:ingestion-health-events`

| Alert type | Severity | `adapter_id` | Sent when |
|---|---|---|---|
| `ADAPTER_RECONNECTING` | MEDIUM | `<exchange id>:exchange` | The first exchange stream fails. Further failures before the recovery do not repeat it |
| `ADAPTER_DOWN` | HIGH | `<exchange id>:exchange` | One stream has failed 10 times in a row. Retries continue. Can be sent again before the recovery |
| `ADAPTER_RECOVERED` | LOW | `<exchange id>:exchange` | No stream is failing any more |
| `DATA_GAP` | HIGH | `<exchange id>:exchange` | One event type of one asset has been silent for too long, also if it never started. Sent once per gap |
| `DATA_GAP_RESOLVED` | LOW | `<exchange id>:exchange` | Its events are back. The duration in the message counts from the last event before the gap; for a stream that never delivered, from the start of the watch |
| `NEWS_SOURCE_DOWN` | LOW | `<news source name>:news` | A poll failed: network, HTTP status other than 200, a download or parsing limit, or a response that is not a feed. Sent once per outage |
| `NEWS_SOURCE_RECOVERED` | LOW | `<news source name>:news` | The next successful poll |
| `MALFORMED_SPIKE` | LOW | Any adapter | More than 2 malformed events (`malformed_rate_threshold`) were dropped within 60 s. Not repeated until the rate has stayed at or below the limit for a minute |
| `PERSISTENCE_ERROR` | MEDIUM | `timescale-writer` | A batch could not be written to TimescaleDB in 4 attempts and is lost there |
| `PERSISTENCE_ERROR` | MEDIUM | `source` of the event | The queue to TimescaleDB is full. Sent for every dropped event |
| `REDIS_BUFFER_OVERFLOW` | HIGH | `redis-publisher:<stream>` | Redis is back after an outage in which the buffer overflowed. The message has the number of lost events |
| `REDIS_PUBLISH_REFUSED` | HIGH | `redis-publisher:<stream>` | Events are being dropped because the key is not a stream. Sent once until Redis accepts an event again |

A gap is 60 s (`gap_threshold`) without an event for `TICK` and `ORDER_BOOK_UPDATE`, three times that for `CANDLE` and
five times for `TRADE`. Gaps and malformed events are checked every 10 s. Events dropped for their timestamp's age do
not count as malformed.

### `nexus:sentiment-health-events`

`adapter_id` is always `nexus-sentiment`.

| Alert type | Severity | Sent when |
|---|---|---|
| `MODEL_INFERENCE_ERROR` | HIGH | The model failed on an article. Sent for every failed attempt |
| `DEAD_LETTER_CLAIMED` | MEDIUM | An article was given up after 3 deliveries (`max_deliveries`). There is no dead-letter stream |
| `PENDING_NEWS_TRIMMED` | MEDIUM | Redis trimmed pending news entries before they were scored. At most one alert per sweep, with the number of entries and the latest message id |
| `MALFORMED_EVENT` | LOW | News entries were dropped because the envelope or payload is invalid or the major schema version is not 1. At most one alert per 60 s, with the number of entries |
| `PERSISTENCE_ERROR` | MEDIUM | A batch of scores could not be written to TimescaleDB in 4 attempts and is lost there |

## Delivery

Treat delivery as best effort: a consumer must tolerate duplicates and gaps.

**Market and news events**

- While Redis is unavailable, each of the two streams has a buffer in memory for 10,000 events (`buffer_max`). When it
  is full, the oldest events are dropped. The service tries to send it every 5 s and for up to 5 s on shutdown; what
  is left then, or when the process crashes, is lost.
- An event can appear twice when Redis wrote it but the reply was lost.
- Events are normally in the order in which the service produced them. Around a Redis failure the order can change.

**Sentiment scores**

- All scores of an article and the acknowledgement of its news entry are written in one Redis transaction. If scoring
  or the transaction is not applied, the entry stays pending. A sweep at start and every 60 s scores pending entries
  again when their last attempt is at least 300 s old.
- Redis does not roll back a command that fails inside the transaction: the entry can be acknowledged while a score
  is not written, and that score is lost.
- A news entry published twice is scored twice.
- News published before the consumer group was first created is never scored. The same holds for entries that Redis
  trims before they are scored: those that were pending are reported by `PENDING_NEWS_TRIMMED`, those the group never
  read are not detected.

**Health alerts** are not buffered. An alert that cannot be written to Redis is only logged, so an alert sent during a
Redis outage is lost. The exceptions are `MALFORMED_EVENT` and `PENDING_NEWS_TRIMMED`, whose counts are added to the
next alert.

## TimescaleDB

`nexus-ingestion` stores every market and news event in `market_events`, independently of Redis: an event lost in one
place can exist in the other. `nexus-sentiment` stores scores in `sentiment_scores` after publishing them. Rows are
written as soon as the writer is free, in batches when events queue up; while a write is retried they are delayed.
No service stores health alerts.
