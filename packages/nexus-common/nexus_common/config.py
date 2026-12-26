"""Helpers shared by the service configuration classes."""

from __future__ import annotations

import json
import os
from collections.abc import Collection, Mapping
from pathlib import Path
from typing import Annotated, Any

import structlog
from pydantic import BeforeValidator
from pydantic_settings import NoDecode

logger = structlog.get_logger()


def parse_str_list(value: Any) -> Any:
    """Accept a list, a JSON list ('["a","b"]') or a comma separated string ('a,b')."""
    if isinstance(value, str):
        text = value.strip()
        value = json.loads(text) if text.startswith("[") else text.split(",")
    if isinstance(value, list | tuple):
        # Only strings are cleaned; anything else is left for pydantic to reject.
        items = [v.strip() if isinstance(v, str) else v for v in value]
        return [v for v in items if v != ""]
    return value


# NoDecode stops pydantic-settings from JSON-decoding the env value before our validator.
StrList = Annotated[list[str], NoDecode, BeforeValidator(parse_str_list)]


def resolve_config_path() -> Path | None:
    """Return the TOML file to read, or None when there is none.

    Without ``NEXUS_CONFIG_FILE`` (or with an empty one) ``./config.toml`` is used if it is a
    file. An explicit ``NEXUS_CONFIG_FILE`` must be a file, otherwise ``ValueError`` is raised.
    """
    explicit = os.getenv("NEXUS_CONFIG_FILE")
    path = Path(explicit or "config.toml")
    if path.is_file():
        return path
    if explicit:
        raise ValueError(
            f"NEXUS_CONFIG_FILE is set to {explicit!r}, which is not a file. "
            "Docker creates a directory there when a bind-mounted host file is missing."
        )
    return None


def warn_unknown_toml_keys(
    raw: Mapping[str, Any],
    *,
    owned: Mapping[str, Collection[str]],
    foreign_sections: Collection[str],
) -> None:
    """Warn about TOML names this service does not know and owned sections that are not tables.

    ``owned`` maps each section this service reads to its known keys. Sections in
    ``foreign_sections`` are read by another service and are skipped.
    """
    for section, content in raw.items():
        if section in foreign_sections:
            continue
        if section not in owned:
            logger.warning("toml_unknown_section", section=section)
        elif not isinstance(content, Mapping):
            # The value is not logged: it can be a URL or a password.
            logger.warning("toml_section_not_a_table", section=section)
        else:
            for key in content:
                if key not in owned[section]:
                    logger.warning("toml_unknown_key", section=section, key=key)
