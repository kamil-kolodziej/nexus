"""Dictionary/regex asset extraction from article text."""

from __future__ import annotations

import re
from pathlib import Path

import structlog
import yaml

logger = structlog.get_logger()

_QUOTING_HINT = "(YAML reads ON, NO, Y, 1 ... as booleans or numbers: put the value in quotes)"


def _strings(canonical_id: str, values: object, kind: str) -> list[str]:
    """The terms of one dictionary entry. Not coerced: ``ON`` would silently match "True"."""
    if values is None:
        return []
    if not isinstance(values, list):
        msg = f"{kind} of '{canonical_id}' must be a list"
        raise ValueError(msg)
    for value in values:
        if not isinstance(value, str):
            msg = f"{kind} of '{canonical_id}': {value!r} is not a string {_QUOTING_HINT}"
            raise ValueError(msg)
        # An empty term compiles to a pattern that matches any text with a word in it.
        if not value.strip():
            msg = f"{kind} of '{canonical_id}': empty or blank term"
            raise ValueError(msg)
    return values


class AssetExtractor:
    """Extracts asset and sector mentions from text using a versioned dictionary."""

    def __init__(
        self,
        dictionary_path: str,
        active_assets: set[str] | None = None,
    ) -> None:
        self._active_assets = active_assets or set()
        self._patterns: list[tuple[str, re.Pattern[str]]] = []
        self._load_dictionary(dictionary_path)

    def _load_dictionary(self, dictionary_path: str) -> None:
        """Load and compile regex patterns from YAML dictionary."""
        path = Path(dictionary_path)
        if not path.exists():
            msg = f"Asset dictionary not found: {dictionary_path}"
            raise FileNotFoundError(msg)

        try:
            with path.open() as f:
                data = yaml.safe_load(f)
        except Exception as e:
            msg = f"Malformed asset dictionary: {e}"
            raise ValueError(msg) from e

        if not isinstance(data, dict) or "version" not in data:
            msg = "Asset dictionary must have a 'version' field"
            raise ValueError(msg)

        # (section, list of terms): assets and companies ("company:COIN") have aliases,
        # sectors have keywords
        for section, kind in (
            ("assets", "aliases"),
            ("sectors", "keywords"),
            ("companies", "aliases"),
        ):
            entries = data.get(section, {})
            if not isinstance(entries, dict):
                continue
            for canonical_id, info in entries.items():
                if not isinstance(canonical_id, str):
                    msg = f"id {canonical_id!r} in {section} is not a string {_QUOTING_HINT}"
                    raise ValueError(msg)
                if not isinstance(info, dict):
                    continue
                for term in _strings(canonical_id, info.get(kind, []), kind):
                    pattern = re.compile(rf"\b{re.escape(term)}\b", re.IGNORECASE)
                    self._patterns.append((canonical_id, pattern))

        logger.info(
            "asset_dictionary_loaded",
            path=dictionary_path,
            version=data.get("version"),
            pattern_count=len(self._patterns),
        )

    def extract(self, text: str) -> list[str]:
        """Extract asset/sector identifiers from text.

        Returns deduplicated list of canonical IDs that match. When active_assets
        was provided, matches not in that set are suppressed.
        """
        seen: set[str] = set()
        result: list[str] = []

        for canonical_id, pattern in self._patterns:
            if canonical_id in seen:
                continue
            if self._active_assets and canonical_id not in self._active_assets:
                continue
            if pattern.search(text):
                seen.add(canonical_id)
                result.append(canonical_id)

        return result
