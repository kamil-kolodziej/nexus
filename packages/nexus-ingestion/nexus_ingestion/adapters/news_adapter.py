"""News adapter for RSS/NewsAPI polling."""

from __future__ import annotations

import asyncio
import hashlib
import re
from calendar import timegm
from collections import OrderedDict, deque
from collections.abc import Callable
from datetime import UTC, datetime
from html.parser import HTMLParser
from typing import Any
from urllib.parse import urljoin, urlsplit, urlunsplit

import aiohttp
import structlog
from nexus_common.schemas.enums import EventType, Severity
from nexus_common.schemas.health_alert import HealthAlert
from nexus_common.schemas.market_event import MAX_ARTICLE_URL_CHARS, MarketEvent

from nexus_ingestion.adapters.base import BaseAdapter
from nexus_ingestion.adapters.feed_parser import MAX_ENTRIES, parse_feed
from nexus_ingestion.config import NewsSourceType

_HTML_TAG_RE = re.compile(r"<[^>]+>")
_WHITESPACE_RE = re.compile(r"\s+")
_LAST_WORD_RE = re.compile(r"\W\w*\Z")
_MAX_HEADLINE_CHARS = 500
_MAX_SUMMARY_CHARS = 1000  # the NewsArticle limit
# Elements that separate words; inline formatting (b, i, em, strong, a, span) adds no separator.
_BLOCK_TAGS = frozenset(
    "p br div li ul ol tr td th table thead tbody tfoot caption blockquote hr img pre "
    "section article header footer figure figcaption dl dt dd h1 h2 h3 h4 h5 h6".split()
)
_CONTROL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f\ud800-\udfff]")
_CONTROL_OR_SPACE_RE = re.compile(r"[\s\x00-\x1f\x7f]")
# Raw characters parsed per kept character: markup is cut before parsing so a hostile field costs
# a bounded amount of event-loop time, whatever the Python version's HTML parser does with it.
_RAW_CHARS_PER_KEPT_CHAR = 16
# A comment, or a tag with its quoted attribute values, from "<" to its end; an `open_` group
# matches when the string ends first. Comments end where HTMLParser ends them: "<!-->" and "<!--->"
# are complete only when no "-->" or "--!>" follows. The scan stays linear: past the lookahead the
# one search that can fail, for the end of a comment, fails at most twice in a string.
_MARKUP_RE = re.compile(
    r"""<(?=[A-Za-z/!?]|\Z)
    (?: !--(?: [\s\S]*?--!?> | -?> | (?P<open_comment>[\s\S]*+) )
      | (?: [^>=]++ | =\s*+(?: "[^"]*+"?+ | '[^']*+'?+ )?+ )*+ (?: > | (?P<open_tag>\Z) )
    )""",
    re.VERBOSE,
)
# A character reference without its ";", matched at the last "&" of a string.
_OPEN_CHAR_REF_RE = re.compile(r"&(?:#[xX]?[0-9a-fA-F]*|[A-Za-z][A-Za-z0-9]*)?")
_SKIPPED_TAGS = frozenset({"script", "style"})
_DEFAULT_MAX_FEED_BYTES = 5 * 1024 * 1024
_READ_CHUNK_BYTES = 64 * 1024
_DEFAULT_PARSE_TIMEOUT = 60.0  # seconds, including the start of the parser process


def _digest(value: str) -> bytes:
    return hashlib.sha256(value.encode("utf-8", "surrogatepass")).digest()


def _feed_date(entry: Any) -> datetime | None:
    """The publication date the feed gives, `None` if it gives none; raises on an unusable one."""
    parsed = getattr(entry, "published_parsed", None)
    return datetime.fromtimestamp(timegm(parsed), tz=UTC) if parsed else None


def _input_digest(entry: Any) -> bytes:
    """Digest of what decides whether an entry with a usable link can be normalized.

    Of the date only whether it is usable counts: some feeds stamp a broken entry anew on every
    request.
    """
    try:
        _feed_date(entry)
        date_is_usable = True
    except Exception:
        date_is_usable = False
    content = getattr(entry, "content", None)
    values = [getattr(entry, name, None) for name in ("title", "summary", "texts_digest")]
    values.append(content[0] if isinstance(content, list) and content else None)
    return _digest(repr((values, date_is_usable)))


class _FeedTooLarge(Exception):
    """The response body is larger than the configured limit."""


async def _read_limited(resp: aiohttp.ClientResponse, limit: int) -> bytes:
    """Read the response body, raising `_FeedTooLarge` as soon as it exceeds `limit` bytes."""
    if resp.content_length is not None and resp.content_length > limit:
        raise _FeedTooLarge(f"content-length {resp.content_length} exceeds {limit}")
    chunks: list[bytes] = []
    total = 0
    async for chunk in resp.content.iter_chunked(_READ_CHUNK_BYTES):
        total += len(chunk)
        if total > limit:
            raise _FeedTooLarge(f"body exceeds {limit} bytes")
        chunks.append(chunk)
    return b"".join(chunks)


def _error_fields(exc: Exception) -> dict[str, Any]:
    """Log fields for a failed fetch or parse: the exception type, never its text.

    aiohttp puts the requested URL into several of its messages, and a feed URL can carry a token.
    """
    fields: dict[str, Any] = {"error_type": getattr(exc, "error_type", type(exc).__name__)}
    status = getattr(exc, "status", None)
    if status:
        fields["status"] = status
    return fields


def _link_base(feed_url: str) -> str:
    """The base for relative entry links: the feed URL without what can hold its secrets.

    User info and query are dropped, so no article URL inherits them.
    """
    parts = urlsplit(feed_url)
    return urlunsplit((parts.scheme, parts.netloc.rpartition("@")[2], parts.path, "", ""))


class _TextExtractor(HTMLParser):
    """Collect the text of an HTML fragment: no tags, decoded entities, no script or style."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self._skip = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in _SKIPPED_TAGS:
            self._skip += 1
        if tag in _BLOCK_TAGS:
            self.parts.append(" ")

    def handle_endtag(self, tag: str) -> None:
        if tag in _SKIPPED_TAGS and self._skip:
            self._skip -= 1
        if tag in _BLOCK_TAGS:
            self.parts.append(" ")

    def handle_data(self, data: str) -> None:
        if not self._skip:
            self.parts.append(data)


def _cut_at_word(text: str, max_chars: int) -> str:
    """Truncate without leaving a part of a word: "solar" cut to "sol" would name an asset."""
    cut = text[:max_chars]
    if not re.match(r"\w", text[max_chars : max_chars + 1]):
        return cut
    last_word = _LAST_WORD_RE.search(cut)
    return (cut[: last_word.start()] if last_word else "") or cut


def _drop_unfinished_markup(cut: str) -> str:
    """Remove a tag or character reference that the end of a cut string left unfinished."""
    last = deque(_MARKUP_RE.finditer(cut), maxlen=1)
    if last and last[0].lastgroup:
        return cut[: last[0].start()]
    amp = cut.rfind("&")
    if amp >= 0 and _OPEN_CHAR_REF_RE.fullmatch(cut, amp):
        return cut[:amp]
    return cut


def _clean_text(value: str | None, max_chars: int) -> str:
    """Strip markup, decode entities once, drop control characters, collapse spaces, truncate."""
    if not value:
        return ""
    raw_limit = max_chars * _RAW_CHARS_PER_KEPT_CHAR
    # A value as long as the limit counts as cut: the parser process cuts long texts to exactly
    # the raw limit of a summary.
    raw_cut = len(value) >= raw_limit
    value = value[:raw_limit]
    if raw_cut:
        value = _drop_unfinished_markup(value)
    extractor = _TextExtractor()
    try:
        extractor.feed(value)
        extractor.close()
        text = "".join(extractor.parts)
    except Exception:
        text = _HTML_TAG_RE.sub(" ", value)
    text = _CONTROL_RE.sub("", text)
    text = _WHITESPACE_RE.sub(" ", text).strip()
    if raw_cut and len(text) <= max_chars:
        # The last word may go on beyond the raw cut, also across inline tags.
        last_word = _LAST_WORD_RE.search(text)
        return text[: last_word.start()].rstrip() if last_word else ""
    return _cut_at_word(text, max_chars)


class NewsAdapter(BaseAdapter):
    """Adapter for news articles from RSS feeds and NewsAPI."""

    def __init__(
        self,
        source_name: str,
        source_url: str,
        source_type: NewsSourceType = NewsSourceType.RSS,
        *,
        poll_interval: int = 300,
        max_feed_bytes: int = _DEFAULT_MAX_FEED_BYTES,
        parse_timeout: float = _DEFAULT_PARSE_TIMEOUT,
        event_callback: Callable[[MarketEvent], Any] | None = None,
        health_callback: Callable[[HealthAlert], Any] | None = None,
        malformed_callback: Callable[[str, str], None] | None = None,
    ) -> None:
        super().__init__(
            adapter_id=f"{source_name}:news",
            adapter_type="news",
            malformed_callback=malformed_callback,
        )
        self._source_name = source_name
        self._source_url = source_url
        self._link_base = _link_base(source_url)
        feed_parts = urlsplit(source_url)
        self._feed_userinfo = feed_parts.netloc.rpartition("@")[0]
        self._feed_query = feed_parts.query
        self._source_type = source_type
        self._poll_interval = poll_interval
        self._max_feed_bytes = max_feed_bytes
        self._parse_timeout = parse_timeout
        self._event_callback = event_callback
        self._health_callback = health_callback
        self._session: aiohttp.ClientSession | None = None
        # LRU deduplication set: prevents re-emitting articles that reappear in the feed across
        # polls. Capped at 10,000 entries (oldest evicted first) so memory stays bounded
        # regardless of how long the service runs. An RSS feed's own retention window is
        # typically 24-72 hours; 10k entries covers years of even a prolific feed, so in
        # practice nothing is evicted while still live in any feed.
        # A key is a SHA-256 digest, so its size does not depend on the feed.
        self._seen_urls: OrderedDict[bytes, None] = OrderedDict()
        self._seen_urls_max = 10_000
        # Broken entries, already counted as malformed: link digest -> input digest. A store of
        # their own, so they cannot push published links out of the one above.
        self._rejected_links: OrderedDict[bytes, bytes] = OrderedDict()
        self._running = False
        self._stopping = False  # set by stop(): errors after it are part of the shutdown
        self._source_was_up: bool = True
        self._logger = structlog.get_logger().bind(adapter_id=self.adapter_id)

    async def connect(self) -> None:
        """Create the aiohttp client session."""
        self._session = aiohttp.ClientSession()
        self._logger.info("news_adapter_connected", source_name=self._source_name)

    async def subscribe(self) -> None:
        """No subscription needed for polling adapter."""

    async def run(self) -> None:
        """Main polling loop."""
        self._running = True
        self._stopping = False
        while self._running:
            try:
                await self._poll()
            except asyncio.CancelledError:
                break
            except Exception:
                if self._stopping:
                    self._log_aborted_by_stop()
                    break
                self._logger.error("news_poll_error", source_name=self._source_name, exc_info=True)
                self.record_error()
                await self._emit_source_down_alert()

            await asyncio.sleep(self._poll_interval)

    async def stop(self) -> None:
        """Close the HTTP session."""
        self._running = False
        self._stopping = True
        if self._session:
            await self._session.close()
            self._session = None

    async def _poll(self) -> None:
        """Fetch and parse news from the source."""
        if not self._session:
            return

        if self._source_type == NewsSourceType.RSS:
            await self._poll_rss()

    def _log_aborted_by_stop(self) -> None:
        self._logger.debug("news_poll_aborted_by_stop", source_name=self._source_name)

    async def _poll_rss(self) -> None:
        """Fetch and parse an RSS feed."""
        assert self._session is not None
        # A failure is reported after leaving the `except` block: an error raised while publishing
        # the alert would otherwise be chained to this one, and its traceback would quote the URL.
        failure: Exception | None = None
        try:
            async with self._session.get(
                self._source_url, timeout=aiohttp.ClientTimeout(total=30)
            ) as resp:
                if resp.status != 200:
                    self._logger.warning(
                        "rss_fetch_failed", status=resp.status, source_name=self._source_name
                    )
                    self.record_error()
                    await self._emit_source_down_alert()
                    return
                raw = await _read_limited(resp, self._max_feed_bytes)
                content_type = resp.headers.get("Content-Type", "")
        except Exception as e:
            failure = e
        if failure is not None:
            if self._stopping:
                self._log_aborted_by_stop()
                return
            self._logger.warning(
                "rss_fetch_error", source_name=self._source_name, **_error_fields(failure)
            )
            self.record_error()
            await self._emit_source_down_alert()
            return

        try:
            feed = await parse_feed(raw, content_type, timeout=self._parse_timeout)
        except Exception as e:
            failure = e
        if failure is not None:
            if self._stopping:
                self._log_aborted_by_stop()
                return
            self._logger.warning(
                "rss_parse_error", source_name=self._source_name, **_error_fields(failure)
            )
            self.record_error()
            await self._emit_source_down_alert()
            return

        if not feed.version and not feed.entries:
            self._logger.warning("rss_not_a_feed", source_name=self._source_name)
            self.record_error()
            await self._emit_source_down_alert()
            return

        await self._emit_source_recovered_alert()

        if feed.entry_count > MAX_ENTRIES:
            self._logger.warning(
                "rss_feed_cut",
                source_name=self._source_name,
                entries=feed.entry_count,
                limit=MAX_ENTRIES,
            )

        empty_entries = 0
        publish_failures: list[dict[str, Any]] = []
        for entry in feed.entries:
            # Cleaning markup is costly and rejected entries await nothing: let other tasks run.
            await asyncio.sleep(0)
            url = self._resolve_link(entry)
            if url is None:
                if self._rejected_key(entry) is None:
                    empty_entries += 1
                self._reject_entry(entry, empty_entries)
                continue
            try:
                await self._publish_entry(entry, url)
            except Exception as e:  # the link is not remembered, so the next poll tries again
                if self._stopping:  # part of the shutdown: run() ends on it
                    raise
                publish_failures.append(_error_fields(e))

        if publish_failures:
            self._logger.warning(
                "news_publish_failed",
                source_name=self._source_name,
                failures=len(publish_failures),
                **publish_failures[-1],
            )
            self.record_error()

    async def _publish_entry(self, entry: Any, url: str) -> None:
        """Emit the article of an entry unless its link was published already.

        The link is remembered only once the article was handed over; an error from handing it
        over propagates.
        """
        link = _digest(url)
        if link in self._seen_urls:
            return
        input_digest = _input_digest(entry)
        rejected_input = self._rejected_links.get(link)
        if rejected_input == input_digest:  # cleaning markup is costly: not twice
            return
        counted = rejected_input is not None
        event = self._normalize_entry(entry, url, count_malformed=not counted)
        if event and await self._emit_event(event, count_malformed=not counted):
            self._add_bounded(self._seen_urls, link, None)
            self._rejected_links.pop(link, None)
        else:
            self._add_bounded(self._rejected_links, link, input_digest)

    def _remember(self, key: str) -> bool:
        """Add a key to the bounded dedup store; return whether it was new."""
        digest = _digest(key)
        if digest in self._seen_urls:
            return False
        self._add_bounded(self._seen_urls, digest, None)
        return True

    def _add_bounded[V](self, store: OrderedDict[bytes, V], key: bytes, value: V) -> None:
        """Add to one of the dedup stores, evicting its oldest entry past the cap."""
        store[key] = value
        if len(store) > self._seen_urls_max:
            store.popitem(last=False)

    def _reject_entry(self, entry: Any, empty_number: int = 1) -> None:
        """Count an entry without a usable link once, however many polls it stays in the feed.

        Nothing tells empty entries apart, so they are numbered among themselves: their position in
        the feed would change with every new article.
        """
        key = self._rejected_key(entry) or f"rejected-empty:{empty_number}"
        if not self._remember(key):
            return
        self.record_malformed("missing_url")
        self._logger.debug("rss_entry_bad_link", source_name=self._source_name)

    @staticmethod
    def _rejected_key(entry: Any) -> str | None:
        """Dedup key for an entry that has no usable link; it never starts with http(s)://.

        `None` for an entry without any link, id or text.
        """
        link = getattr(entry, "link", "")
        entry_id = getattr(entry, "id", "")
        for value in (link, entry_id):
            if isinstance(value, str) and value.strip():
                return f"rejected:{value.strip()}"
        # Neither: the entry is known by its text. Dates are left out, as some feeds stamp a
        # broken entry anew on every request.
        content = getattr(entry, "content", None)
        texts = [getattr(entry, "title", ""), getattr(entry, "summary", "")]
        if isinstance(content, list):
            texts += [part.get("value", "") for part in content]
        texts.append(getattr(entry, "texts_digest", ""))
        return f"rejected-content:{texts!r}" if any(texts) else None

    def _resolve_link(self, entry: Any) -> str | None:
        """Return the entry link as an absolute http(s) URL, or `None` if it is unusable."""
        link = (getattr(entry, "link", "") or "").strip()
        # urljoin silently drops tabs and newlines, so the raw link is checked as well.
        if not link or len(link) > MAX_ARTICLE_URL_CHARS or _CONTROL_OR_SPACE_RE.search(link):
            return None
        try:
            url = self._without_feed_secrets(urljoin(self._link_base, link))
            parts = urlsplit(url)
        except ValueError:
            return None
        if parts.scheme not in ("http", "https") or not parts.netloc:
            return None
        if len(url) > MAX_ARTICLE_URL_CHARS or _CONTROL_OR_SPACE_RE.search(url):
            return None
        return url

    def _without_feed_secrets(self, url: str) -> str:
        """Drop the user info and the query of `url` that are the feed URL's own.

        feedparser has already resolved the link against the document's xml:base, which can repeat
        the feed URL with its secrets.
        """
        parts = urlsplit(url)
        userinfo, _, host = parts.netloc.rpartition("@")
        if userinfo and userinfo == self._feed_userinfo:
            parts = parts._replace(netloc=host)
        if parts.query and parts.query == self._feed_query:
            parts = parts._replace(query="")
        return urlunsplit(parts)

    def _normalize_entry(
        self, entry: Any, url: str | None = None, *, count_malformed: bool = True
    ) -> MarketEvent | None:
        """Normalize a feedparser entry to a MarketEvent.

        `url` is the already resolved link; it is resolved here when not given. A broken entry
        is not counted when `count_malformed` is false.
        """
        try:
            headline = _clean_text(getattr(entry, "title", ""), _MAX_HEADLINE_CHARS)
            if not headline:
                if count_malformed:
                    self.record_malformed("missing_title")
                return None

            summary = _clean_text(getattr(entry, "summary", ""), _MAX_SUMMARY_CHARS)
            if not summary:
                content_list = getattr(entry, "content", None)
                if content_list:
                    summary = _clean_text(content_list[0].get("value", ""), _MAX_SUMMARY_CHARS)

            if url is None:
                url = self._resolve_link(entry)
            if url is None:
                if count_malformed:
                    self.record_malformed("missing_url")
                return None

            published_at = _feed_date(entry) or datetime.now(UTC)

            return MarketEvent(
                source=self.adapter_id,
                asset=None,
                timestamp=datetime.now(UTC),
                event_type=EventType.NEWS_ARTICLE,
                payload={
                    "headline": headline,
                    "body_summary": summary,
                    "url": url,
                    "source_name": self._source_name,
                    "published_at": published_at.isoformat(),
                    "related_assets": [],
                },
            )
        except Exception:
            if count_malformed:
                self.record_malformed("normalize_error")
            self._logger.debug("normalize_rss_entry_failed", exc_info=True)
            return None

    async def _emit_source_down_alert(self) -> None:
        """Emit NEWS_SOURCE_DOWN once on the up→down transition; silent if already down."""
        if not self._source_was_up:
            return
        self._source_was_up = False
        if not self._health_callback:
            return
        alert = HealthAlert(
            alert_type="NEWS_SOURCE_DOWN",
            adapter_id=self.adapter_id,
            severity=Severity.LOW,
            timestamp=datetime.now(UTC),
            message=f"{self.adapter_id} fetch failed. Retrying next interval.",
        )
        result = self._health_callback(alert)
        if asyncio.iscoroutine(result):
            await result

    async def _emit_source_recovered_alert(self) -> None:
        """Emit NEWS_SOURCE_RECOVERED once on the down→up transition; silent if already up."""
        if self._source_was_up:
            return
        self._source_was_up = True
        if not self._health_callback:
            return
        alert = HealthAlert(
            alert_type="NEWS_SOURCE_RECOVERED",
            adapter_id=self.adapter_id,
            severity=Severity.LOW,
            timestamp=datetime.now(UTC),
            message=f"{self.adapter_id} fetch succeeded after previous failure.",
        )
        result = self._health_callback(alert)
        if asyncio.iscoroutine(result):
            await result
