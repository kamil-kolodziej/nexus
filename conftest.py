"""Fixtures for tests that need TimescaleDB with the schema that production uses.

The image and the schema come from `docker-compose.yml` and `docker/timescaledb/init.sql`, so
tests cannot drift from what runs.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).parent
INIT_SQL = ROOT / "docker" / "timescaledb" / "init.sql"
COMPOSE_FILE = ROOT / "docker-compose.yml"


@pytest.fixture(scope="session")
def timescaledb_container() -> Iterator[Any]:
    """One TimescaleDB container for the whole run, on the image pinned in the Compose file."""
    postgres = pytest.importorskip("testcontainers.community.postgres")
    import yaml

    image = yaml.safe_load(COMPOSE_FILE.read_text())["services"]["timescaledb"]["image"]
    with postgres.PostgresContainer(
        image,
        username="nexus",
        password="nexus_test",  # noqa: S106  # pragma: allowlist secret
        dbname="nexus_test",
    ) as container:
        yield container


@pytest.fixture
async def schema_dsn(timescaledb_container: Any) -> str:
    """asyncpg DSN of a database with the schema of `init.sql` and empty tables."""
    import asyncpg

    dsn: str = timescaledb_container.get_connection_url(driver=None)
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(INIT_SQL.read_text())  # idempotent
        await conn.execute("TRUNCATE market_events, sentiment_scores")
    finally:
        await conn.close()
    return dsn
