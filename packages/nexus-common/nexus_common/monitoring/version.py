"""Installed package version for health bodies."""

from __future__ import annotations

import functools
from importlib import metadata


@functools.cache
def package_version(distribution: str) -> str:
    """Installed version of `distribution`, or "unknown". Looked up once per process."""
    try:
        return metadata.version(distribution)
    except metadata.PackageNotFoundError:
        return "unknown"
