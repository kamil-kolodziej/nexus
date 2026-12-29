"""Helpers shared by the service configuration classes."""

from __future__ import annotations

import json
import os
import re
from collections.abc import Collection, Mapping
from pathlib import Path
from typing import Annotated, Any
from urllib.parse import urlsplit

import structlog
from pydantic import BeforeValidator
from pydantic_settings import NoDecode

logger = structlog.get_logger()

# What a misspelled key looks like. Anything else (a key or token typed as a name) is not logged.
_PLAIN_NAME_RE = re.compile(r"[a-z][a-z0-9_-]{0,29}")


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


def check_url_encoding(url: str) -> None:
    """Reject a URL with an unescaped special character in its user name or password.

    The client libraries fail on such a URL with an error that quotes the start of the password,
    so the URL is checked here and the message never repeats any part of it.
    """
    message = (
        "not a usable URL: percent-encode special characters in the user name and password "
        "(%2F for /, %23 for #, %3F for ?; %40 for @ in a path)"
    )
    try:
        parts = urlsplit(url)
        # A PostgreSQL DSN can list several hosts, separated by commas
        for host in parts.netloc.rpartition("@")[2].split(","):
            _ = urlsplit(f"//{host}").port  # raises on a port that is not a number up to 65535
    except ValueError:
        raise ValueError(message) from None
    # A "/", "#" or "?" ends the host part early and leaves the "@" behind it
    before_at, at, _rest = parts.query.partition("@")
    if "@" in parts.path + parts.fragment or (at and "=" not in before_at):
        raise ValueError(message)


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


def loggable_name(name: str) -> str:
    """The name as it may be shown in a log or an error: `<hidden>` unless it looks like one."""
    return name if _PLAIN_NAME_RE.fullmatch(name) else "<hidden>"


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
            logger.warning("toml_unknown_section", section=loggable_name(section))
        elif not isinstance(content, Mapping):
            # The value is not logged: it can be a URL or a password.
            logger.warning("toml_section_not_a_table", section=section)
        else:
            for key in content:
                if key not in owned[section]:
                    logger.warning("toml_unknown_key", section=section, key=loggable_name(key))
