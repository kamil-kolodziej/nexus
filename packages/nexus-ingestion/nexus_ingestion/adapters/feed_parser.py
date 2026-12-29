"""Parse a feed in a child process that is killed after a deadline.

feedparser has regular expressions with quadratic run time that hold the GIL, so a small hostile
body would stop the whole event loop, also from a thread. This file is both sides: `parse_feed`
runs it as a script.
"""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import math
import re
import resource
import signal
import sys
from types import SimpleNamespace
from typing import Any

_CHAR_REF_RE = re.compile(rb"&#(?:[xX]([0-9A-Fa-f]{1,8})|([0-9]{1,10}));")
MAX_ENTRIES = 500
# Parsing can multiply the size of a feed (a long xml:base is repeated in every relative link), so
# the child cuts what it returns. The adapter reads no more than this of a text, and takes a text
# of this length for a cut one.
_MAX_TEXT_CHARS = 16_000
# One more than the longest article URL, so the adapter still rejects a link that was cut.
_MAX_LINK_CHARS = 2049
# A feed of 5 MB, the adapter's default limit, needs up to about 160 MB.
_MAX_CHILD_MEMORY = 512 * 1024 * 1024


class FeedParseError(Exception):
    """The child process could not parse the body; `error_type` names the cause."""

    def __init__(self, error_type: str) -> None:
        super().__init__(error_type)
        self.error_type = error_type


async def parse_feed(raw: bytes, content_type: str, *, timeout: float) -> SimpleNamespace:  # noqa: ASYNC109
    """Return the feed's `version`, its first `MAX_ENTRIES` `entries` and the full `entry_count`.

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
        entry_count=result["entry_count"],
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


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8", "surrogatepass")).hexdigest()


def _cut_link(value: str) -> str:
    """Cut a link or id; the digest at its end keeps two long ones apart."""
    value = value.strip()
    if len(value) <= _MAX_LINK_CHARS:
        return value
    digest = _digest(value)
    return value[: _MAX_LINK_CHARS - len(digest)] + digest


def _entry_fields(entry: Any) -> dict[str, Any]:
    """The fields the adapter reads, each of a bounded size."""
    fields: dict[str, Any] = {
        name: _cut_link(getattr(entry, name)) for name in ("link", "id") if hasattr(entry, name)
    }
    texts = {name: getattr(entry, name) for name in ("title", "summary") if hasattr(entry, name)}
    fields |= {name: text[:_MAX_TEXT_CHARS] for name, text in texts.items()}
    contents = [part.get("value", "") for part in getattr(entry, "content", [])]
    if contents:
        fields["content"] = [{"value": contents[0][:_MAX_TEXT_CHARS]}]
    # What was left out still tells entries without a link and id apart.
    full = [*texts.values(), *contents]
    if any(contents[1:]) or any(len(text) > _MAX_TEXT_CHARS for text in full):
        fields["texts_digest"] = _digest("".join(map(_digest, full)))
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
    return {
        "version": feed.version,
        "entry_count": len(feed.entries),
        "entries": [_entry_fields(e) for e in feed.entries[:MAX_ENTRIES]],
    }


def _child_main() -> None:
    content_type, max_seconds = sys.argv[1:]
    # The parent kills this process at its deadline; the alarm ends it when the parent died first.
    signal.alarm(int(max_seconds))
    resource.setrlimit(resource.RLIMIT_AS, (_MAX_CHILD_MEMORY, _MAX_CHILD_MEMORY))
    try:
        result = _parse(sys.stdin.buffer.read(), content_type)
    except Exception as e:
        result = {"error": type(e).__name__}
    sys.stdout.write(json.dumps(result))


if __name__ == "__main__":
    _child_main()
