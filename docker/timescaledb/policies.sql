-- TimescaleDB compression (columnstore) and retention policies.
-- WARNING: market_events rows older than 90 days are DELETED. sentiment_scores are never deleted.
-- Docker Compose runs this file by itself on a fresh volume only, never on an existing one (see README).
-- All statements are idempotent. With `if_not_exists`, a changed interval has no effect on an existing
-- policy: remove the policy first (remove_columnstore_policy, remove_retention_policy).
-- A policy works on whole 7-day chunks, so rows live up to a week longer than its interval.
-- The writers insert recent rows, which go to chunks not yet converted; a late row is still accepted
-- by a converted chunk, only slower.

ALTER TABLE market_events SET (
    timescaledb.enable_columnstore,
    timescaledb.segmentby = 'asset, event_type',
    timescaledb.orderby = 'time DESC'
);

ALTER TABLE sentiment_scores SET (
    timescaledb.enable_columnstore,
    timescaledb.segmentby = 'asset',
    timescaledb.orderby = 'time DESC'
);

CALL add_columnstore_policy('market_events', after => INTERVAL '7 days', if_not_exists => TRUE);
CALL add_columnstore_policy('sentiment_scores', after => INTERVAL '30 days', if_not_exists => TRUE);

-- Keep the retention call on one line of its own: to apply compression only, the README drops it with grep.
-- initial_start: without it the first run, which deletes, starts within seconds.
SELECT add_retention_policy('market_events', drop_after => INTERVAL '90 days', initial_start => now() + INTERVAL '1 day', if_not_exists => TRUE);
