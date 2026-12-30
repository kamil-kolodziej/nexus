"""Smoke test: the real images and `docker-compose.yml`, with a local RSS feed.

One scenario: an article becomes a score on Redis and rows in TimescaleDB. It needs Docker with
Compose 2.24 or newer. Run it with `uv run pytest tests/smoke -p no:randomly` (the steps depend on
each other); a plain `uv run pytest` does not.

`SMOKE_PREFIX` is put in front of the Compose project name, so that two checkouts can run the
test at the same time.

To add a service:
1. add it to `docker-compose.smoke.yml` (no ports, mounts, health check, `restart: "no"`);
2. add its section to `config.toml` in this directory;
3. add it to `SERVICES` below, which checks its health and its exit code;
4. assert one of its outputs.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).parents[2]
PROJECT = os.environ.get("SMOKE_PREFIX", "") + "nexus-smoke"
# `--env-file /dev/null`: the developer's .env must not reach the variable substitution.
COMPOSE = [
    "docker",
    "compose",
    "-p",
    PROJECT,
    "--env-file",
    os.devnull,
    "-f",
    "docker-compose.yml",
    "-f",
    "tests/smoke/docker-compose.smoke.yml",
]
# An exported `finbert` would start the build of the large image.
ENV = {**os.environ, "NEXUS_PROCESSOR_TYPE": "vader"}

# Service -> health port and the accepted `status` values of `/health`.
SERVICES = {
    # "degraded": the exchange is unreachable without internet access.
    "nexus-ingestion": (8080, {"ok", "degraded"}),
    "nexus-sentiment": (8081, {"ok"}),
}
BTC_URL = "https://news.example/btc-1"
MACRO_URL = "https://news.example/macro-1"


def _compose(*args: str, timeout: float = 60) -> str:
    result = subprocess.run(
        [*COMPOSE, *args], cwd=ROOT, env=ENV, capture_output=True, text=True, timeout=timeout
    )
    if result.returncode:
        raise AssertionError(
            f"docker compose {' '.join(args)} exited with {result.returncode}:\n{result.stderr}"
        )
    return result.stdout


def _print_logs() -> None:
    print(_compose("logs", "--no-color", "--tail", "200"))


@pytest.fixture(scope="module")
def stack() -> Iterator[None]:
    _compose("down", "-v", "--remove-orphans", timeout=120)
    try:
        try:
            # The timeout covers the build of both images; `--wait-timeout` only the start.
            _compose("up", "-d", "--build", "--wait", "--wait-timeout", "180", timeout=600)
        except BaseException:
            _print_logs()
            raise
        yield
    finally:
        _compose("down", "-v", "--remove-orphans", timeout=120)


@pytest.fixture(autouse=True)
def _logs_on_failure(stack: None, request: pytest.FixtureRequest) -> Iterator[None]:
    failed_before = request.session.testsfailed
    yield
    if request.session.testsfailed > failed_before:
        _print_logs()


def _containers() -> dict[str, dict[str, Any]]:
    """`docker compose ps` of every container, stopped ones too, by service name."""
    lines = _compose("ps", "--all", "--format", "json").splitlines()
    return {container["Service"]: container for container in map(json.loads, lines)}


def _health(service: str, port: int) -> dict[str, Any]:
    """Body of `/health`; `urlopen` raises for any status code that is not a success."""
    probe = (
        "import urllib.request;"
        f"print(urllib.request.urlopen('http://localhost:{port}/health').read().decode())"
    )
    body: dict[str, Any] = json.loads(_compose("exec", "-T", service, "python", "-c", probe))
    return body


def _redis(*command: str) -> Any:
    reply = _compose("exec", "-T", "redis", "redis-cli", "--json", *command)
    try:
        return json.loads(reply)
    except json.JSONDecodeError:  # an error reply is not JSON: keep it for the failure message
        return reply.strip()


def _sql(query: str) -> list[str]:
    psql = ["psql", "-U", "nexus", "-At", "-c", query]
    return _compose("exec", "-T", "timescaledb", *psql).splitlines()


def _pipeline_state() -> dict[str, Any]:
    scores = []
    for _id, flat in _redis("XRANGE", "nexus:sentiment-events", "-", "+"):
        fields = dict(zip(flat[::2], flat[1::2], strict=True))
        scores.append((json.loads(fields["payload"])["article_url"], fields["asset"]))
    pending = _redis("XPENDING", "nexus:news-events", "nexus-sentiment-group")
    return {
        "news events": _redis("XLEN", "nexus:news-events"),
        "scores (url, asset)": sorted(scores),
        # An error reply (no such group) is not a list.
        "pending messages": pending[0] if isinstance(pending, list) else pending,
        "market_events": _sql("SELECT event_type, payload->>'url' FROM market_events ORDER BY 2"),
        "sentiment_scores": _sql(
            "SELECT article_url, asset FROM sentiment_scores ORDER BY article_url"
        ),
    }


def _poll(probe: Callable[[], dict[str, Any]], expected: dict[str, Any]) -> None:
    deadline = time.monotonic() + 30
    while (actual := probe()) != expected and time.monotonic() < deadline:
        time.sleep(0.5)
    assert actual == expected


def test_services_are_healthy() -> None:
    containers = _containers()
    for service, (port, statuses) in SERVICES.items():
        assert containers[service]["Health"] == "healthy", service
        assert _health(service, port)["status"] in statuses, service


def test_article_becomes_score_and_rows() -> None:
    _poll(
        _pipeline_state,
        {
            "news events": 2,
            "scores (url, asset)": [(BTC_URL, "BTC/USDT"), (MACRO_URL, "")],
            "pending messages": 0,
            "market_events": [f"NEWS_ARTICLE|{BTC_URL}", f"NEWS_ARTICLE|{MACRO_URL}"],
            "sentiment_scores": [f"{BTC_URL}|BTC/USDT", f"{MACRO_URL}|"],
        },
    )


def test_data_policies_are_installed() -> None:
    jobs = _sql(
        "SELECT hypertable_name, proc_name FROM timescaledb_information.jobs "
        "WHERE hypertable_name IS NOT NULL ORDER BY 1, 2"
    )
    assert jobs == [
        "market_events|policy_compression",
        "market_events|policy_retention",
        "sentiment_scores|policy_compression",
    ]


# Keep this test last: it stops the services.
def test_services_stop_cleanly() -> None:
    started = time.monotonic()
    _compose("stop", *SERVICES, timeout=120)
    assert time.monotonic() - started < 30

    containers = _containers()
    states = {name: (containers[name]["State"], containers[name]["ExitCode"]) for name in SERVICES}
    assert states == dict.fromkeys(SERVICES, ("exited", 0))
