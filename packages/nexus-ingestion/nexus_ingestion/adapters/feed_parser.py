"""Parse a feed in a child process that is killed after a deadline.

feedparser has regular expressions with quadratic run time that hold the GIL, so a small hostile
body would stop the whole event loop, also from a thread. This file is both sides: `parse_feed`
runs it as a script.
"""

from __future__ import annotations

import asyncio
import io
import json
import math
import re
import signal
import sys
from types import SimpleNamespace
from typing import Any

_CHAR_REF_RE = re.compile(rb"&#(?:[xX]([0-9A-Fa-f]{1,8})|([0-9]{1,10}));")
# The entry fields the adapter reads.
_TEXT_FIELDS = ("title", "summary", "link", "id")


class FeedParseError(Exception):
    """The child process could not parse the body; `error_type` names the cause."""

    def __init__(self, error_type: str) -> None:
        super().__init__(error_type)
        self.error_type = error_type


async def parse_feed(raw: bytes, content_type: str, *, timeout: float) -> SimpleNamespace:  # noqa: ASYNC109
    """Return the feed's `version` and `entries`.

    Raises `TimeoutError` after `timeout` seconds and `FeedParseError` when the parser fails.
    The child is gone when this returns, raises or is cancelled.
    """
    # -I keeps the working directory and PYTHON* variables out of the child's import path. Its own
    # session keeps a Ctrl+C in the terminal from reaching it before the service begins to stop.
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-I",
        __file__,
        content_type,
        str(math.ceil(timeout) + 1),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        start_new_session=True,
    )
    try:
        async with asyncio.timeout(timeout):
            stdout, _ = await process.communicate(raw)
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
    if process.returncode != 0:
        raise FeedParseError(f"exit code {process.returncode}")
    result = json.loads(stdout)
    if "error" in result:
        raise FeedParseError(result["error"])
    return SimpleNamespace(
        version=result["version"],
        entries=[SimpleNamespace(**entry) for entry in result["entries"]],
    )


def _xml_char_ok(cp: int) -> bool:
    """Whether a code point is a legal XML 1.0 character."""
    return (
        cp in (0x9, 0xA, 0xD)
        or 0x20 <= cp <= 0xD7FF
        or 0xE000 <= cp <= 0xFFFD
        or 0x10000 <= cp <= 0x10FFFF
    )


def strip_invalid_char_refs(raw: bytes) -> bytes:
    """Remove numeric character references to code points that XML 1.0 does not allow."""

    def repl(m: re.Match[bytes]) -> bytes:
        cp = int(m.group(1), 16) if m.group(1) else int(m.group(2))
        return m.group(0) if _xml_char_ok(cp) else b""

    return _CHAR_REF_RE.sub(repl, raw)


def _entry_fields(entry: Any) -> dict[str, Any]:
    fields = {name: getattr(entry, name) for name in _TEXT_FIELDS if hasattr(entry, name)}
    if hasattr(entry, "content"):
        fields["content"] = [{"value": part.get("value", "")} for part in entry.content]
    if getattr(entry, "published_parsed", None):
        fields["published_parsed"] = list(entry.published_parsed)
    return fields


def _parse(raw: bytes, content_type: str) -> dict[str, Any]:
    import feedparser  # only the child needs it

    # A file-like object makes feedparser read the encoding from the HTTP header or the XML
    # declaration and never treat the body as a URL or a path.
    feed = feedparser.parse(
        io.BytesIO(strip_invalid_char_refs(raw)), response_headers={"content-type": content_type}
    )
    return {"version": feed.version, "entries": [_entry_fields(e) for e in feed.entries]}


def _child_main() -> None:
    content_type, max_seconds = sys.argv[1:]
    # The parent kills this process at its deadline; the alarm ends it when the parent died first.
    signal.alarm(int(max_seconds))
    try:
        result = _parse(sys.stdin.buffer.read(), content_type)
    except Exception as e:
        result = {"error": type(e).__name__}
    sys.stdout.write(json.dumps(result))


if __name__ == "__main__":
    _child_main()
