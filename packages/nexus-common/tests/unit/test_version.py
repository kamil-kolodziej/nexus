"""Unit tests for package_version."""

from __future__ import annotations

from importlib import metadata

import pytest
from nexus_common.monitoring.version import package_version


@pytest.fixture(autouse=True)
def fresh_cache():
    package_version.cache_clear()
    yield
    package_version.cache_clear()


class TestPackageVersion:
    def test_package_version_cached(self, monkeypatch):
        calls = []

        def fake_version(name):
            calls.append(name)
            return "1.2.3"

        monkeypatch.setattr(metadata, "version", fake_version)

        assert package_version("some-dist") == "1.2.3"
        assert package_version("some-dist") == "1.2.3"
        assert calls == ["some-dist"]

    def test_unknown_when_not_installed(self):
        assert package_version("nexus-no-such-distribution") == "unknown"
