"""Fixtures shared by all ingestion tests."""

from __future__ import annotations

import os
from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def _isolated_config(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Keep the developer's `config.toml` and `NEXUS_*` variables out of `IngestionConfig()`."""
    for key in [k for k in os.environ if k.upper().startswith("NEXUS_")]:
        monkeypatch.delenv(key)
    monkeypatch.chdir(tmp_path)  # no ./config.toml
