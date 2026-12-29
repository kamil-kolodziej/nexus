"""Unit tests for NewsAdapter.

Tests RSS normalization, HTTP failure handling, dedup, and NEWS_SOURCE_DOWN alert emission.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import os
import time
import traceback
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest
import structlog
from aiohttp import web
from nexus_common.schemas.enums import EventType
from nexus_common.schemas.health_alert import HealthAlert
from nexus_common.schemas.market_event import MarketEvent
from nexus_ingestion.adapters import news_adapter as news_adapter_module
from nexus_ingestion.adapters.feed_parser import (
    FeedParseError,
    parse_feed,
    strip_invalid_char_refs,
)
from nexus_ingestion.adapters.news_adapter import NewsAdapter, _clean_text
from nexus_ingestion.config import NewsSourceType
from structlog.testing import capture_logs


@pytest.fixture
def events() -> list[MarketEvent]:
    return []


@pytest.fixture
def alerts() -> list[HealthAlert]:
    return []


@pytest.fixture
def adapter(events: list[MarketEvent], alerts: list[HealthAlert]) -> NewsAdapter:
    return NewsAdapter(
        source_name="test-rss",
        source_url="https://example.com/feed.xml",
        source_type=NewsSourceType.RSS,
        poll_interval=10,
        event_callback=lambda e: events.append(e),
        health_callback=lambda a: alerts.append(a),
    )


def _make_rss_entry(title: str = "Test Article", link: str = "https://example.com/1") -> MagicMock:
    entry = MagicMock()
    entry.title = title
    entry.summary = "Summary text"
    entry.link = link
    entry.published_parsed = (2026, 3, 22, 10, 15, 0, 0, 0, 0)
    return entry


class TestCleanTextBound:
    """The raw value is cut before parsing, so hostile markup costs a bounded amount of work."""

    @pytest.mark.parametrize("max_chars", [500, 1000])
    def test_parser_receives_a_bounded_input(
        self, monkeypatch: pytest.MonkeyPatch, max_chars: int
    ) -> None:
        fed: list[str] = []
        original = news_adapter_module._TextExtractor.feed

        def spy(self: news_adapter_module._TextExtractor, data: str) -> None:
            fed.append(data)
            original(self, data)

        monkeypatch.setattr(news_adapter_module._TextExtractor, "feed", spy)

        assert len(_clean_text("<a" * 50_000, max_chars)) <= max_chars
        assert len(fed) == 1
        assert len(fed[0]) <= max_chars * 16

    def test_fallback_receives_a_bounded_input(self, monkeypatch: pytest.MonkeyPatch) -> None:
        seen: list[str] = []

        class _SpyRegex:
            def sub(self, repl: str, string: str) -> str:
                seen.append(string)
                return string

        def broken_feed(self: object, data: str) -> None:
            raise ValueError("parser failure")

        monkeypatch.setattr(news_adapter_module._TextExtractor, "feed", broken_feed)
        monkeypatch.setattr(news_adapter_module, "_HTML_TAG_RE", _SpyRegex())

        _clean_text("<b>x</b>" * 50_000, 500)

        assert len(seen) == 1
        assert len(seen[0]) <= 500 * 16

    def test_text_within_the_bound_is_unchanged(self) -> None:
        markup = "<span></span>" * 500  # 6,500 raw characters, far more than the 500 kept
        assert _clean_text(markup + "Bitcoin &amp; more", 500) == "Bitcoin & more"
        assert _clean_text("a < b and c > d", 500) == "a < b and c > d"


class TestCleanTextCut:
    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            ("cheap solar panels", "cheap"),  # not "cheap sol", which names an asset
            ("cheap sol panels", "cheap sol"),  # the word ends at the limit
            ("cheap sol", "cheap sol"),
            ("cheap,solar", "cheap"),
            ("photovoltaics", "photovolt"),  # one longer word is cut at the limit
            ("$photovoltaics", "$photovol"),
        ],
    )
    def test_text_is_not_cut_inside_a_word(self, text: str, expected: str) -> None:
        assert _clean_text(text, 9) == expected


def _cut_between(kept: str, lost: str, max_chars: int = 30) -> str:
    """A raw value whose cut at 16 times the limit falls between `kept` and `lost`."""
    filler = "x" * (16 * max_chars - len(kept) - len("<!---->"))
    return f"<!--{filler}-->{kept}{lost}"


class TestCleanTextRawCut:
    """The cut of the raw value must not leave a part of a word, as that could name an asset."""

    @pytest.mark.parametrize(
        ("kept", "lost", "expected"),
        [
            ("cheap sol", "ar panels", "cheap"),
            ("cheap <b>sol</b>", "<b>ar</b>", "cheap"),  # the word goes on across inline tags
            ("cheap solar ", "panels", "cheap"),  # a complete word is given up too
            ("sol", "ar", ""),
        ],
    )
    def test_last_word_of_a_short_text_is_removed(
        self, kept: str, lost: str, expected: str
    ) -> None:
        assert _clean_text(_cut_between(kept, lost), 30) == expected

    @pytest.mark.parametrize(
        ("kept", "lost"),
        [
            ('cheap deal <a href="https://news.example/sol', 'ar">panels</a>'),
            ('cheap deal <a title="x>y" href="https://news.example/sol', 'ar">'),
            ("cheap deal <a title='x>y' data-sol", "ar='1'>"),
            ("cheap deal <!-- a > sol", "ar -->"),
            ("cheap deal <", "b>"),
            ("cheap deal </", "b>"),
            ("cheap deal &", "amp;"),
            ("cheap deal &am", "p;"),
            ("cheap deal &#8", "364;"),
            ("cheap deal &#x20a", "c;"),
        ],
    )
    def test_unfinished_markup_at_the_cut_is_removed(self, kept: str, lost: str) -> None:
        assert _clean_text(_cut_between(kept, lost), 30) == "cheap"

    # The ends of a comment that the HTML parser knows besides "-->".
    @pytest.mark.parametrize("comment", ["<!-->", "<!--->", "<!-- a --!>"])
    def test_text_after_a_closed_comment_is_kept(self, comment: str) -> None:
        assert _clean_text(_cut_between(f"{comment}cheap deal sol", "ar"), 30) == "cheap deal"

    def test_less_than_sign_in_text_is_not_taken_for_a_tag(self) -> None:
        assert _clean_text(_cut_between("a < b now sold", "out"), 30) == "a < b now"

    def test_text_longer_than_the_limit_is_cut_at_the_limit(self) -> None:
        assert _clean_text("solar " * 200, 30) == "solar solar solar solar solar "[:29]


class TestRSSNormalization:
    def test_valid_entry_produces_news_event(self, adapter: NewsAdapter, events: list) -> None:
        entry = _make_rss_entry()
        event = adapter._normalize_entry(entry)
        assert event is not None
        assert event.event_type == EventType.NEWS_ARTICLE
        assert event.payload["headline"] == "Test Article"
        assert event.payload["source_name"] == "test-rss"

    def test_empty_title_returns_none(self, adapter: NewsAdapter) -> None:
        entry = _make_rss_entry(title="")
        event = adapter._normalize_entry(entry)
        assert event is None
        assert adapter._malformed_count == 1

    def test_body_summary_truncated(self, adapter: NewsAdapter) -> None:
        entry = _make_rss_entry()
        entry.summary = "x" * 2000
        event = adapter._normalize_entry(entry)
        assert event is not None
        assert len(event.payload["body_summary"]) == 1000

    def test_empty_summary_falls_back_to_content(self, adapter: NewsAdapter) -> None:
        entry = _make_rss_entry()
        entry.summary = ""
        entry.content = [{"value": "Full article body text.", "type": "text/plain"}]
        event = adapter._normalize_entry(entry)
        assert event is not None
        assert event.payload["body_summary"] == "Full article body text."

    def test_html_content_tags_stripped(self, adapter: NewsAdapter) -> None:
        entry = _make_rss_entry()
        entry.summary = ""
        entry.content = [{"value": "<p>Bitcoin <b>surges</b> past $70k.</p>", "type": "text/html"}]
        event = adapter._normalize_entry(entry)
        assert event is not None
        assert "<" not in event.payload["body_summary"]
        assert "Bitcoin" in event.payload["body_summary"]
        assert "surges" in event.payload["body_summary"]

    def test_missing_link_returns_none(self, adapter: NewsAdapter) -> None:
        entry = _make_rss_entry(link="")
        event = adapter._normalize_entry(entry)
        assert event is None

    def test_summary_html_stripped(self, adapter: NewsAdapter) -> None:
        entry = _make_rss_entry()
        entry.summary = '<p>Bitcoin <img src="http://t/p.png" /><b>surges</b> &amp; more</p>'
        event = adapter._normalize_entry(entry)
        assert event is not None
        assert event.payload["body_summary"] == "Bitcoin surges & more"

    def test_entities_unescaped_once(self, adapter: NewsAdapter) -> None:
        entry = _make_rss_entry()
        entry.summary = "<p>a &amp; b</p>"
        entry.title = "Tom &amp;amp; Jerry"
        event = adapter._normalize_entry(entry)
        assert event is not None
        assert event.payload["body_summary"] == "a & b"
        assert event.payload["headline"] == "Tom &amp; Jerry"

    def test_truncated_after_stripping(self, adapter: NewsAdapter) -> None:
        entry = _make_rss_entry()
        entry.summary = '<span class="x"></span>' * 100 + "The actual text"
        assert len(entry.summary) > 1500
        event = adapter._normalize_entry(entry)
        assert event is not None
        assert event.payload["body_summary"] == "The actual text"

    def test_markup_does_not_create_asset_words(self, adapter: NewsAdapter) -> None:
        entry = _make_rss_entry(title="Apple unveils new phone")
        entry.summary = '<p>Read <a href="https://news.example/tag/bitcoin">more</a></p>'
        event = adapter._normalize_entry(entry)
        assert event is not None
        assert "bitcoin" not in event.payload["body_summary"].lower()
        assert event.payload["body_summary"] == "Read more"

    def test_html_in_headline_stripped(self, adapter: NewsAdapter) -> None:
        entry = _make_rss_entry(title="<b>Fed</b> holds <i>rates</i>")
        event = adapter._normalize_entry(entry)
        assert event is not None
        assert event.payload["headline"] == "Fed holds rates"

    def test_less_than_sign_in_text_kept(self, adapter: NewsAdapter) -> None:
        entry = _make_rss_entry(title="a < b and c > d")
        entry.summary = "a < b and c > d"
        event = adapter._normalize_entry(entry)
        assert event is not None
        assert event.payload["headline"] == "a < b and c > d"
        assert event.payload["body_summary"] == "a < b and c > d"

    def test_nul_and_control_characters_removed(self, adapter: NewsAdapter) -> None:
        entry = _make_rss_entry(title="A\x00B\x01 head\x7fline")
        entry.summary = "x\x00y\x1fz"
        event = adapter._normalize_entry(entry)
        assert event is not None
        assert event.payload["headline"] == "AB headline"
        assert event.payload["body_summary"] == "xyz"
        assert "\\u0000" not in json.dumps(event.payload)

    def test_control_characters_removed_from_content_fallback(self, adapter: NewsAdapter) -> None:
        entry = _make_rss_entry()
        entry.summary = ""
        entry.content = [{"value": "<p>Body\x00 text</p>", "type": "text/html"}]
        event = adapter._normalize_entry(entry)
        assert event is not None
        assert event.payload["body_summary"] == "Body text"

    def test_tab_newline_and_carriage_return_become_single_spaces(
        self, adapter: NewsAdapter
    ) -> None:
        entry = _make_rss_entry(title="one\ttwo\r\n\nthree")
        event = adapter._normalize_entry(entry)
        assert event is not None
        assert event.payload["headline"] == "one two three"

    def test_lone_surrogate_removed(self, adapter: NewsAdapter) -> None:
        entry = _make_rss_entry(title="A\ud800B")
        entry.summary = "x\udfffy"
        event = adapter._normalize_entry(entry)
        assert event is not None
        assert event.payload["headline"] == "AB"
        assert event.payload["body_summary"] == "xy"
        json.dumps(event.payload, ensure_ascii=False).encode("utf-8")

    def test_empty_after_cleaning_is_malformed(self, adapter: NewsAdapter) -> None:
        for title in ("\x00\x01", "<img src='x'/>", "  \t\n "):
            assert adapter._normalize_entry(_make_rss_entry(title=title)) is None
        assert adapter._malformed_count == 3

    def test_headline_truncated_to_500(self, adapter: NewsAdapter) -> None:
        entry = _make_rss_entry(title="W " * 40000)
        event = adapter._normalize_entry(entry)
        assert event is not None
        assert len(event.payload["headline"]) <= 500

    @pytest.mark.parametrize(
        ("link", "expected"),
        [
            ("/news/1", "https://example.com/news/1"),
            ("//cdn.example/2", "https://cdn.example/2"),
            ("  https://example.com/x  ", "https://example.com/x"),
            ("http://other.example/a?b=1#c", "http://other.example/a?b=1#c"),
        ],
    )
    def test_link_resolved_with_source_url(
        self, adapter: NewsAdapter, link: str, expected: str
    ) -> None:
        event = adapter._normalize_entry(_make_rss_entry(link=link))
        assert event is not None
        assert event.payload["url"] == expected

    @pytest.mark.parametrize(
        ("link", "expected"),
        [
            ("#item-1", "https://news.example:8443/rss#item-1"),
            ("/a/1", "https://news.example:8443/a/1"),
            ("a/1", "https://news.example:8443/a/1"),
            ("?page=2", "https://news.example:8443/rss?page=2"),
            # What the entry link carries itself is kept.
            ("https://other.example/a?apikey=own", "https://other.example/a?apikey=own"),
        ],
    )
    def test_link_does_not_inherit_the_feed_secrets(self, link: str, expected: str) -> None:
        feed_url = "https://u:pw@news.example:8443/rss?apikey=ABC123"  # pragma: allowlist secret
        adapter = NewsAdapter(source_name="test-rss", source_url=feed_url)

        event = adapter._normalize_entry(_make_rss_entry(link=link))

        assert event is not None
        assert event.payload["url"] == expected

    @pytest.mark.parametrize(
        "link",
        ["feed:abc", "ftp://example.com/a", "javascript:alert(1)", "mailto:a@example.com"],
    )
    def test_non_http_link_is_malformed(self, adapter: NewsAdapter, link: str) -> None:
        assert adapter._normalize_entry(_make_rss_entry(link=link)) is None
        assert adapter._malformed_count == 1

    @pytest.mark.parametrize(
        "link",
        [
            "https://example.com/a b",
            "https://example.com/a\x00b",
            "https://example.com/a\nb",
            "/a\tb",
        ],
    )
    def test_link_with_space_or_control_character_is_malformed(
        self, adapter: NewsAdapter, link: str
    ) -> None:
        assert adapter._normalize_entry(_make_rss_entry(link=link)) is None
        assert adapter._malformed_count == 1

    @pytest.mark.parametrize(
        ("markup", "expected"),
        [
            ("<table><tr><th>Bitcoin</th><th>Ethereum</th></tr></table>", "Bitcoin Ethereum"),
            ("Price<img src=x>Bitcoin", "Price Bitcoin"),
            ("Apple<hr>Ethereum", "Apple Ethereum"),
            ("<section>Apple</section><article>Ethereum</article>", "Apple Ethereum"),
            ("<dl><dt>Apple</dt><dd>Ethereum</dd></dl>", "Apple Ethereum"),
            ("<figure>Apple<figcaption>Ethereum</figcaption></figure>", "Apple Ethereum"),
            ("<pre>Apple</pre><header>Ethereum</header><footer>Oil</footer>", "Apple Ethereum Oil"),
            (
                "Bit<b>coin</b> <em>rises</em> <a href='x'>fast</a><span>er</span>",
                "Bitcoin rises faster",
            ),
        ],
    )
    def test_elements_do_not_glue_words_together(
        self, adapter: NewsAdapter, markup: str, expected: str
    ) -> None:
        entry = _make_rss_entry()
        entry.summary = markup
        event = adapter._normalize_entry(entry)
        assert event is not None
        assert event.payload["body_summary"] == expected

    def test_script_and_style_content_dropped(self, adapter: NewsAdapter) -> None:
        entry = _make_rss_entry()
        entry.summary = "Before<script>alert(1)</script><style>p{}</style> after"
        event = adapter._normalize_entry(entry)
        assert event is not None
        assert event.payload["body_summary"] == "Before after"

    async def test_invalid_url_event_not_emitted(
        self, adapter: NewsAdapter, events: list[MarketEvent]
    ) -> None:
        event = MarketEvent(
            source="test-rss:news",
            asset=None,
            timestamp=datetime.now(UTC),
            event_type=EventType.NEWS_ARTICLE,
            payload={
                "headline": "h",
                "body_summary": "",
                "url": "not-a-url",
                "source_name": "test-rss",
                "published_at": datetime.now(UTC).isoformat(),
                "related_assets": [],
            },
        )

        emitted = await adapter._emit_event(event)

        assert emitted is False
        assert events == []
        assert adapter._malformed_count == 1
        assert adapter._event_count == 0


def _make_rss_session(
    status: int = 200,
    body: bytes = b"<rss/>",
    content_type: str = "application/rss+xml",
    content_length: int | None = None,
) -> MagicMock:
    """Return a mock aiohttp session whose get() supports `async with`."""

    async def iter_chunked(size: int) -> AsyncIterator[bytes]:
        for i in range(0, len(body), size):
            yield body[i : i + size]

    mock_resp = MagicMock()
    mock_resp.status = status
    mock_resp.content_length = content_length
    mock_resp.headers = {"Content-Type": content_type}
    mock_resp.content.iter_chunked = iter_chunked
    mock_session = MagicMock()
    mock_session.get.return_value.__aenter__ = AsyncMock(return_value=mock_resp)
    mock_session.get.return_value.__aexit__ = AsyncMock(return_value=False)
    return mock_session


class TestDedup:
    @pytest.mark.asyncio
    async def test_duplicate_url_not_emitted(self, adapter: NewsAdapter, events: list) -> None:
        """_poll_rss must not emit the same URL twice across two polls."""
        feed = MagicMock(entry_count=0)
        feed.entries = [_make_rss_entry(link="https://example.com/1")]
        adapter._session = _make_rss_session()

        with patch("nexus_ingestion.adapters.news_adapter.parse_feed", return_value=feed):
            await adapter._poll_rss()
            await adapter._poll_rss()

        assert len(events) == 1  # second poll must not re-emit the same URL

    @pytest.mark.asyncio
    async def test_dedup_uses_resolved_url(self, adapter: NewsAdapter, events: list) -> None:
        feed = MagicMock(entry_count=0)
        feed.entries = [
            _make_rss_entry(title="Relative", link="/a"),
            _make_rss_entry(title="Absolute", link="https://example.com/a"),
        ]
        adapter._session = _make_rss_session()

        with patch("nexus_ingestion.adapters.news_adapter.parse_feed", return_value=feed):
            await adapter._poll_rss()

        assert [e.payload["url"] for e in events] == ["https://example.com/a"]

    @pytest.mark.asyncio
    async def test_bad_link_is_malformed_and_does_not_stop_the_poll(
        self, adapter: NewsAdapter, events: list
    ) -> None:
        feed = MagicMock(entry_count=0)
        feed.entries = [
            _make_rss_entry(title="Bad", link="feed:abc"),
            _make_rss_entry(title="Good", link="https://example.com/good"),
        ]
        adapter._session = _make_rss_session()

        with patch("nexus_ingestion.adapters.news_adapter.parse_feed", return_value=feed):
            await adapter._poll_rss()

        assert [e.payload["headline"] for e in events] == ["Good"]
        assert adapter._malformed_count == 1

    @pytest.mark.asyncio
    async def test_bad_link_counted_once_across_polls(self, adapter: NewsAdapter) -> None:
        feed = MagicMock(entry_count=0)
        feed.entries = [
            _make_rss_entry(title="Bad", link="feed:abc"),
            _make_rss_entry(title="Empty", link=""),
        ]
        adapter._session = _make_rss_session()

        with patch("nexus_ingestion.adapters.news_adapter.parse_feed", return_value=feed):
            await adapter._poll_rss()
            await adapter._poll_rss()
            await adapter._poll_rss()

        # The entry without a link and id is remembered by its content.
        assert adapter._malformed_count == 2

    @pytest.mark.asyncio
    async def test_entries_without_link_and_id_counted_once_each(
        self, adapter: NewsAdapter, events: list
    ) -> None:
        body = (
            b'<?xml version="1.0"?><rss version="2.0"><channel><title>t</title>'
            b"<item><title>First</title></item>"
            b"<item><title>Second</title></item>"
            b"<item><title>Second</title><description>other text</description></item>"
            b"</channel></rss>"
        )
        adapter._session = _make_rss_session(body=body)

        for _ in range(3):
            await adapter._poll_rss()

        assert events == []
        assert adapter.health.malformed_by_reason == {"missing_url": 3}

    @pytest.mark.asyncio
    async def test_bad_link_with_entry_id_counted_once(self, adapter: NewsAdapter) -> None:
        entry = _make_rss_entry(link="")
        entry.id = "guid-1"
        feed = MagicMock(entry_count=0)
        feed.entries = [entry]
        adapter._session = _make_rss_session()

        with patch("nexus_ingestion.adapters.news_adapter.parse_feed", return_value=feed):
            await adapter._poll_rss()
            await adapter._poll_rss()

        assert adapter._malformed_count == 1

    @pytest.mark.asyncio
    async def test_rejected_link_does_not_block_a_valid_url(
        self, adapter: NewsAdapter, events: list
    ) -> None:
        feed = MagicMock(entry_count=0)
        feed.entries = [_make_rss_entry(title="Bad", link="feed:abc")]
        adapter._session = _make_rss_session()
        with patch("nexus_ingestion.adapters.news_adapter.parse_feed", return_value=feed):
            await adapter._poll_rss()
        feed.entries = [_make_rss_entry(title="Good", link="https://example.com/good")]
        with patch("nexus_ingestion.adapters.news_adapter.parse_feed", return_value=feed):
            await adapter._poll_rss()

        assert [e.payload["headline"] for e in events] == ["Good"]

    @pytest.mark.asyncio
    async def test_lru_eviction_allows_reemit_after_cap(
        self, adapter: NewsAdapter, events: list
    ) -> None:
        """Past the cap the oldest inserted URL is evicted (FIFO) and may be emitted again."""
        adapter._seen_urls_max = 2
        adapter._session = _make_rss_session()
        a, b, c = (f"https://example.com/{name}" for name in "abc")
        polls = []
        for urls in ([a, b, c], [a], [c]):
            feed = MagicMock(entry_count=0)
            feed.entries = [_make_rss_entry(link=url) for url in urls]
            polls.append(feed)

        with patch("nexus_ingestion.adapters.news_adapter.parse_feed", side_effect=polls):
            for _ in polls:
                await adapter._poll_rss()

        # a was evicted by c and comes back; c is still remembered.
        assert [e.payload["url"] for e in events] == [a, b, c, a]
        assert len(adapter._seen_urls) == 2


async def _poll_entries(adapter: NewsAdapter, *entries: object) -> None:
    """Poll a feed that holds exactly these entries."""
    feed = MagicMock(entry_count=len(entries))
    feed.entries = list(entries)
    adapter._session = _make_rss_session()
    with patch("nexus_ingestion.adapters.news_adapter.parse_feed", return_value=feed):
        await adapter._poll_rss()


def _parsed_entry(
    title: str = "Test Article",
    link: str = "https://example.com/1",
    summary: str = "Summary text",
    published_parsed: tuple[int, ...] = (2026, 3, 22, 10, 15, 0, 0, 0, 0),
) -> SimpleNamespace:
    """An entry as `parse_feed` returns it: only the attributes the feed has."""
    return SimpleNamespace(
        title=title, link=link, summary=summary, published_parsed=published_parsed
    )


class TestRejectedLinks:
    """A link counts as published only when its article was handed over."""

    async def test_broken_entry_is_published_once_it_is_valid(
        self, adapter: NewsAdapter, events: list
    ) -> None:
        await _poll_entries(adapter, _parsed_entry(title=""))
        await _poll_entries(adapter, _parsed_entry(title="Fixed"))
        await _poll_entries(adapter, _parsed_entry(title="Fixed"))

        assert [e.payload["headline"] for e in events] == ["Fixed"]

    async def test_broken_entry_is_counted_once_per_link(
        self, adapter: NewsAdapter, events: list
    ) -> None:
        await _poll_entries(adapter, _parsed_entry(title=""))
        await _poll_entries(adapter, _parsed_entry(title=""))
        await _poll_entries(adapter, _parsed_entry(title="", summary="Other text"))

        assert events == []
        assert adapter.health.malformed_by_reason == {"missing_title": 1}

    async def test_invalid_payload_is_counted_once_per_link(
        self, adapter: NewsAdapter, events: list
    ) -> None:
        # A lone surrogate passes the link check but not the NewsArticle model.
        for summary in ("one", "one", "two"):
            entry = _parsed_entry(link="https://example.com/\ud800", summary=summary)
            await _poll_entries(adapter, entry)

        assert events == []
        assert adapter.health.malformed_by_reason == {"invalid_payload": 1}

    async def test_unchanged_broken_entry_is_not_normalized_again(
        self, adapter: NewsAdapter, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fed: list[str] = []
        original = news_adapter_module._TextExtractor.feed

        def spy(self: news_adapter_module._TextExtractor, data: str) -> None:
            fed.append(data)
            original(self, data)

        monkeypatch.setattr(news_adapter_module._TextExtractor, "feed", spy)

        await _poll_entries(adapter, _parsed_entry(title="<br>"))
        cleaned = len(fed)
        await _poll_entries(adapter, _parsed_entry(title="<br>"))

        assert cleaned > 0
        assert len(fed) == cleaned

    async def test_restamped_broken_entry_is_not_normalized_again(
        self, adapter: NewsAdapter, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fed: list[str] = []
        original = news_adapter_module._TextExtractor.feed

        def spy(self: news_adapter_module._TextExtractor, data: str) -> None:
            fed.append(data)
            original(self, data)

        monkeypatch.setattr(news_adapter_module._TextExtractor, "feed", spy)

        cleaned = []
        for second in range(3):
            stamp = (2026, 3, 22, 10, 15, second, 0, 0, 0)
            await _poll_entries(adapter, _parsed_entry(title="<br>", published_parsed=stamp))
            cleaned.append(len(fed))

        assert cleaned[0] > 0
        assert cleaned == [cleaned[0]] * 3

    async def test_broken_entry_fixed_by_its_date_is_published(
        self, adapter: NewsAdapter, events: list
    ) -> None:
        past_datetime = (10**6, 1, 1, 0, 0, 0, 0, 0, 0)
        await _poll_entries(adapter, _parsed_entry(published_parsed=past_datetime))
        assert adapter.health.malformed_by_reason == {"normalize_error": 1}

        await _poll_entries(adapter, _parsed_entry())

        assert [e.payload["headline"] for e in events] == ["Test Article"]

    async def test_rejected_links_are_bounded_and_keep_published_ones(
        self, adapter: NewsAdapter, events: list
    ) -> None:
        adapter._seen_urls_max = 2
        good = _parsed_entry(link="https://example.com/good")
        x, y, z = (_parsed_entry(title="", link=f"https://example.com/{n}") for n in "xyz")

        await _poll_entries(adapter, good)
        await _poll_entries(adapter, x, y, z)  # z evicts x
        await _poll_entries(adapter, good)
        await _poll_entries(adapter, z)
        assert adapter.health.malformed_by_reason == {"missing_title": 3}
        await _poll_entries(adapter, x)

        assert adapter.health.malformed_by_reason == {"missing_title": 4}
        assert len(events) == 1


class TestCleanTextCutOfTheParser:
    """The parser process cuts long texts too, at the raw limit of a summary."""

    @pytest.mark.parametrize(
        "elements",
        [
            "<description><![CDATA[{}]]></description>",
            "<description><![CDATA[<br />]]></description>"
            "<content:encoded><![CDATA[{}]]></content:encoded>",
        ],
        ids=["description", "content"],
    )
    async def test_long_markup_heavy_text_does_not_end_in_a_part_of_a_word(
        self, adapter: NewsAdapter, events: list, elements: str
    ) -> None:
        markup = "<em></em>" * 5 + "<b></b>" * 2278  # 15,991 characters, "cheap sol" ends at 16,000
        items = (
            "<item><title>t</title><link>https://example.com/1</link>"
            f"{elements.format(markup + 'cheap solar panels')}</item>"
        )
        namespace = 'xmlns:content="http://purl.org/rss/1.0/modules/content/"'
        adapter._session = _make_rss_session(body=_feed_of(items, namespace))

        await adapter._poll_rss()

        assert [e.payload["body_summary"] for e in events] == ["cheap"]


class TestPublishFailure:
    async def test_failed_article_is_retried_and_the_others_are_processed(
        self, alerts: list
    ) -> None:
        published: list[str] = []
        failing = True

        def publish(event: MarketEvent) -> None:
            if failing and event.payload["headline"] != "good":
                raise RuntimeError("secret detail")
            published.append(event.payload["headline"])

        adapter = NewsAdapter(
            "srv",
            "https://example.com/feed.xml",
            event_callback=publish,
            health_callback=alerts.append,
        )
        entries = [
            _parsed_entry(title=name, link=f"https://example.com/{name}")
            for name in ("bad", "good", "worse")
        ]

        with capture_logs() as logs:
            await _poll_entries(adapter, *entries)

        assert published == ["good"]
        (record,) = [r for r in logs if r["event"] == "news_publish_failed"]
        assert record["failures"] == 2
        assert record["source_name"] == "srv"
        assert record["error_type"] == "RuntimeError"
        assert not any("secret detail" in str(value) for value in record.values()), record
        assert adapter.health.error_count == 1
        assert alerts == []

        failing = False
        await _poll_entries(adapter, *entries)
        await _poll_entries(adapter, *entries)

        assert published == ["good", "bad", "worse"]


class TestHTTPFailureHandling:
    @pytest.mark.asyncio
    async def test_http_error_emits_alert(self, adapter: NewsAdapter, alerts: list) -> None:
        adapter._session = _make_rss_session(status=503)

        with capture_logs() as logs:
            await adapter._poll_rss()

        assert _alert_types(alerts) == ["NEWS_SOURCE_DOWN"]
        assert any(log["event"] == "rss_fetch_failed" and log["status"] == 503 for log in logs)
        assert not any(log["event"] == "rss_fetch_error" for log in logs)

    @pytest.mark.asyncio
    async def test_connection_error_emits_alert(self, adapter: NewsAdapter, alerts: list) -> None:
        session = MagicMock()
        session.get.side_effect = aiohttp.ClientConnectionError("refused")
        adapter._session = session

        with capture_logs() as logs:
            await adapter._poll_rss()

        assert _alert_types(alerts) == ["NEWS_SOURCE_DOWN"]
        assert any(
            log["event"] == "rss_fetch_error" and log["error_type"] == "ClientConnectionError"
            for log in logs
        )


class TestAlertTransitions:
    @pytest.mark.asyncio
    async def test_source_down_emitted_once_on_first_failure(
        self, adapter: NewsAdapter, alerts: list
    ) -> None:
        """NEWS_SOURCE_DOWN must fire exactly once; repeated failures are silent."""
        mock_session = _make_rss_session(status=503)
        adapter._session = mock_session

        await adapter._poll_rss()
        await adapter._poll_rss()
        await adapter._poll_rss()

        assert len([a for a in alerts if a.alert_type == "NEWS_SOURCE_DOWN"]) == 1

    @pytest.mark.asyncio
    async def test_source_recovered_emitted_after_failure(
        self, adapter: NewsAdapter, alerts: list
    ) -> None:
        """NEWS_SOURCE_RECOVERED must fire exactly once when fetch succeeds after a failure."""
        feed = MagicMock(entry_count=0)
        feed.entries = []

        # First poll — success (source starts up, no alert)
        adapter._session = _make_rss_session(status=200)
        with patch("nexus_ingestion.adapters.news_adapter.parse_feed", return_value=feed):
            await adapter._poll_rss()
        assert len(alerts) == 0

        # Second poll — failure (DOWN alert emitted once)
        adapter._session = _make_rss_session(status=503)
        await adapter._poll_rss()
        assert len([a for a in alerts if a.alert_type == "NEWS_SOURCE_DOWN"]) == 1

        # Third poll — success (RECOVERED alert emitted)
        adapter._session = _make_rss_session(status=200)
        with patch("nexus_ingestion.adapters.news_adapter.parse_feed", return_value=feed):
            await adapter._poll_rss()
        assert len([a for a in alerts if a.alert_type == "NEWS_SOURCE_RECOVERED"]) == 1

    @pytest.mark.asyncio
    async def test_no_alert_on_continued_success(self, adapter: NewsAdapter, alerts: list) -> None:
        """No health alerts must be emitted when the source remains up across polls."""
        feed = MagicMock(entry_count=0)
        feed.entries = []
        adapter._session = _make_rss_session(status=200)

        with patch("nexus_ingestion.adapters.news_adapter.parse_feed", return_value=feed):
            await adapter._poll_rss()
            await adapter._poll_rss()
            await adapter._poll_rss()

        assert len(alerts) == 0

    @pytest.mark.asyncio
    async def test_recovered_only_after_successful_parse(
        self, adapter: NewsAdapter, alerts: list
    ) -> None:
        adapter._session = _make_rss_session(status=503)
        await adapter._poll_rss()

        adapter._session = _make_rss_session(body=b"<html>not a feed</html>")
        await adapter._poll_rss()

        assert _alert_types(alerts) == ["NEWS_SOURCE_DOWN"]


class TestNewsAdapterLifecycle:
    @pytest.mark.asyncio
    async def test_connect_creates_session(self, adapter: NewsAdapter) -> None:
        await adapter.connect()
        assert adapter._session is not None
        await adapter.stop()
        assert adapter._session is None


class TestLogging:
    @pytest.mark.asyncio
    async def test_logs_do_not_contain_feed_url(self) -> None:
        """A feed URL can carry an API token, so no log record may contain it."""
        with structlog.testing.capture_logs() as logs:
            adapter = NewsAdapter(
                "feed",
                "https://news.example/rss?apikey=ABC123",  # pragma: allowlist secret
            )
            await adapter.connect()
            await adapter.stop()
            adapter._session = _make_rss_session(status=503)
            await adapter._poll_rss()

        assert [r["event"] for r in logs] == ["news_adapter_connected", "rss_fetch_failed"]
        for record in logs:
            assert not any("ABC123" in str(value) for value in record.values()), record
            assert record["source_name"] == "feed"

    @pytest.mark.asyncio
    async def test_fetch_error_log_names_the_exception_type_not_its_text(self) -> None:
        """aiohttp's message for a URL without a scheme is the URL itself."""
        adapter = NewsAdapter("feed", "news.example/rss?apikey=ABC123")  # pragma: allowlist secret
        with structlog.testing.capture_logs() as logs:
            await adapter.connect()
            await adapter._poll_rss()
            await adapter.stop()

        (record,) = [r for r in logs if r["event"] == "rss_fetch_error"]
        assert not any("ABC123" in str(value) for value in record.values()), record
        assert record["error_type"] == "InvalidUrlClientError"

    @pytest.mark.asyncio
    async def test_fetch_error_log_keeps_the_exception_status(self) -> None:
        """aiohttp's message for a malformed response quotes the URL; its status is kept."""

        async def garbage(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await reader.readuntil(b"\r\n\r\n")
            writer.write(b"garbage\r\n\r\n")
            await writer.drain()
            writer.close()

        server = await asyncio.start_server(garbage, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        adapter = NewsAdapter("feed", f"http://127.0.0.1:{port}/rss?apikey=ABC123")
        with structlog.testing.capture_logs() as logs:
            await adapter.connect()
            await adapter._poll_rss()
            await adapter.stop()
        server.close()

        (record,) = [r for r in logs if r["event"] == "rss_fetch_error"]
        assert not any("ABC123" in str(value) for value in record.values()), record
        assert (record["error_type"], record["status"]) == ("ClientResponseError", 400)

    @pytest.mark.asyncio
    async def test_alert_failure_traceback_does_not_quote_the_fetch_error(self) -> None:
        """A failing alert publisher logs a traceback, and that includes the handled exception."""
        tracebacks: list[str] = []

        def failing_publish(alert: HealthAlert) -> None:
            try:
                raise ConnectionError("redis down")
            except ConnectionError:
                tracebacks.append(traceback.format_exc())

        adapter = NewsAdapter(
            "feed",
            "news.example/rss?apikey=ABC123",  # pragma: allowlist secret
            health_callback=failing_publish,
        )
        await adapter.connect()
        await adapter._poll_rss()
        await adapter.stop()

        (text,) = tracebacks
        assert "redis down" in text
        assert "ABC123" not in text

    @pytest.mark.asyncio
    async def test_parse_error_log_names_the_exception_type_not_its_text(self) -> None:
        with structlog.testing.capture_logs() as logs:
            adapter = NewsAdapter("feed", "https://news.example/rss")
            adapter._session = _make_rss_session()
            with patch(
                "nexus_ingestion.adapters.news_adapter.parse_feed",
                side_effect=ValueError("ABC123"),
            ):
                await adapter._poll_rss()

        (record,) = [r for r in logs if r["event"] == "rss_parse_error"]
        assert not any("ABC123" in str(value) for value in record.values()), record
        assert record["error_type"] == "ValueError"


_RSS_TEMPLATE = (
    '<?xml version="1.0" encoding="{encoding}"?><rss version="2.0"><channel><title>t</title>'
    "<item><title>{title}</title><link>{link}</link><description>s</description></item>"
    "</channel></rss>"
)


def _rss(
    title: str = "Headline", link: str = "http://example.test/1", encoding: str = "utf-8"
) -> str:
    return _RSS_TEMPLATE.format(title=title, link=link, encoding=encoding)


@dataclass
class _FeedServer:
    base_url: str
    hits: list[str] = field(default_factory=list)
    routes: dict[str, Callable[[web.Request], Awaitable[web.StreamResponse]]] = field(
        default_factory=dict
    )

    def add(self, path: str, body: bytes, content_type: str = "application/rss+xml") -> None:
        async def handler(_request: web.Request) -> web.StreamResponse:
            return web.Response(body=body, headers={"Content-Type": content_type})

        self.routes[path] = handler

    def add_chunked(self, path: str, chunks: list[bytes]) -> None:
        async def handler(request: web.Request) -> web.StreamResponse:
            resp = web.StreamResponse(headers={"Content-Type": "application/rss+xml"})
            resp.enable_chunked_encoding()
            await resp.prepare(request)
            for chunk in chunks:
                await resp.write(chunk)
            await resp.write_eof()
            return resp

        self.routes[path] = handler


@pytest.fixture
async def feed_server():
    server = _FeedServer(base_url="")

    @web.middleware
    async def record(request: web.Request, handler):
        server.hits.append(request.path)
        return await handler(request)

    async def dispatch(request: web.Request) -> web.StreamResponse:
        route = server.routes.get(request.path)
        if route is None:
            raise web.HTTPNotFound
        return await route(request)

    app = web.Application(middlewares=[record])
    app.router.add_get("/{tail:.*}", dispatch)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
    server.base_url = f"http://127.0.0.1:{port}"
    yield server
    await runner.cleanup()


async def _poll_server(
    server: _FeedServer,
    path: str,
    events: list[MarketEvent],
    alerts: list[HealthAlert],
    **kwargs: object,
) -> NewsAdapter:
    adapter = NewsAdapter(
        "srv",
        f"{server.base_url}{path}",
        event_callback=events.append,
        health_callback=alerts.append,
        **kwargs,  # type: ignore[arg-type]
    )
    await adapter.connect()
    try:
        await adapter._poll_rss()
    finally:
        await adapter.stop()
    return adapter


def _alert_types(alerts: list[HealthAlert]) -> list[str]:
    return [a.alert_type for a in alerts]


class TestUntrustedBody:
    @pytest.mark.asyncio
    async def test_url_body_is_not_fetched(
        self, feed_server: _FeedServer, events: list, alerts: list
    ) -> None:
        feed_server.add("/internal", _rss("INTERNAL SECRET").encode())
        feed_server.add("/ssrf", f"{feed_server.base_url}/internal".encode())

        await _poll_server(feed_server, "/ssrf", events, alerts)

        assert feed_server.hits == ["/ssrf"]
        assert events == []

    @pytest.mark.asyncio
    async def test_path_body_is_not_opened(
        self, feed_server: _FeedServer, events: list, alerts: list, tmp_path
    ) -> None:
        local_file = tmp_path / "local.xml"
        local_file.write_text(_rss("LOCALFILE SECRET"))
        assert os.path.exists(local_file)
        feed_server.add("/file", str(local_file).encode())

        await _poll_server(feed_server, "/file", events, alerts)

        assert feed_server.hits == ["/file"]
        assert events == []

    @pytest.mark.asyncio
    async def test_oversized_body_rejected_by_content_length(
        self, feed_server: _FeedServer, events: list, alerts: list
    ) -> None:
        feed_server.add("/big", _rss("Big").encode() + b" " * 2000)

        await _poll_server(feed_server, "/big", events, alerts, max_feed_bytes=1000)

        assert events == []
        assert _alert_types(alerts) == ["NEWS_SOURCE_DOWN"]

    @pytest.mark.asyncio
    async def test_oversized_body_rejected_while_streaming(
        self, feed_server: _FeedServer, events: list, alerts: list
    ) -> None:
        body = _rss("Big").encode()
        feed_server.add_chunked("/big", [body, b" " * 1000, b" " * 1000])

        await _poll_server(feed_server, "/big", events, alerts, max_feed_bytes=1000)

        assert events == []
        assert _alert_types(alerts) == ["NEWS_SOURCE_DOWN"]

    @pytest.mark.asyncio
    async def test_body_within_limit_is_parsed(
        self, feed_server: _FeedServer, events: list, alerts: list
    ) -> None:
        feed_server.add("/ok", _rss("Fine").encode())

        await _poll_server(feed_server, "/ok", events, alerts, max_feed_bytes=1000)

        assert [e.payload["headline"] for e in events] == ["Fine"]
        assert alerts == []


class TestEncoding:
    @pytest.mark.asyncio
    async def test_xml_declared_encoding_respected(
        self, adapter: NewsAdapter, events: list, alerts: list
    ) -> None:
        body = _rss("Биткоин", encoding="windows-1251").encode("cp1251")
        adapter._session = _make_rss_session(body=body, content_type="application/rss+xml")

        await adapter._poll_rss()

        assert [e.payload["headline"] for e in events] == ["Биткоин"]
        assert alerts == []


class TestInvalidCharacterReferences:
    @pytest.mark.asyncio
    async def test_surrogate_reference_does_not_crash(
        self, adapter: NewsAdapter, events: list, alerts: list
    ) -> None:
        adapter._session = _make_rss_session(body=_rss("A&#xD800;B").encode())

        await adapter._poll_rss()

        assert [e.payload["headline"] for e in events] == ["AB"]
        assert alerts == []

    @pytest.mark.asyncio
    async def test_nul_reference_removed(
        self, adapter: NewsAdapter, events: list, alerts: list
    ) -> None:
        adapter._session = _make_rss_session(body=_rss("A&#0;B").encode())

        await adapter._poll_rss()

        assert [e.payload["headline"] for e in events] == ["AB"]
        assert alerts == []

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            (b"A&#233;B", b"A&#233;B"),
            (b"A&#x1F600;B", b"A&#x1F600;B"),
            (b"A&#x9;B", b"A&#x9;B"),
            (b"A&#0;B", b"AB"),
            (b"A&#xD800;B", b"AB"),
            (b"A&#55296;B", b"AB"),
            (b"A&#xFFFE;B", b"AB"),
            (b"A&#x110000;B", b"AB"),
            (b"A&amp;B", b"A&amp;B"),
        ],
    )
    def test_strip_invalid_char_refs(self, raw: bytes, expected: bytes) -> None:
        assert strip_invalid_char_refs(raw) == expected


class TestNotAFeed:
    @pytest.mark.asyncio
    async def test_html_200_response_is_failed_fetch(
        self, adapter: NewsAdapter, events: list, alerts: list
    ) -> None:
        adapter._session = _make_rss_session(
            body=b"<html><body>Just a moment...</body></html>", content_type="text/html"
        )

        await adapter._poll_rss()
        await adapter._poll_rss()

        assert events == []
        assert _alert_types(alerts) == ["NEWS_SOURCE_DOWN"]

    @pytest.mark.asyncio
    async def test_empty_valid_feed_is_success(
        self, adapter: NewsAdapter, events: list, alerts: list
    ) -> None:
        body = b'<?xml version="1.0"?><rss version="2.0"><channel><title>t</title></channel></rss>'
        adapter._session = _make_rss_session(body=body)

        await adapter._poll_rss()

        assert events == []
        assert alerts == []

    @pytest.mark.asyncio
    async def test_real_feed_after_non_feed_recovers(
        self, adapter: NewsAdapter, events: list, alerts: list
    ) -> None:
        adapter._session = _make_rss_session(body=b"<html>captcha</html>", content_type="text/html")
        await adapter._poll_rss()
        adapter._session = _make_rss_session(body=_rss().encode())
        await adapter._poll_rss()

        assert _alert_types(alerts) == ["NEWS_SOURCE_DOWN", "NEWS_SOURCE_RECOVERED"]
        assert len(events) == 1

    @pytest.mark.asyncio
    async def test_parse_exception_is_failed_fetch(
        self, adapter: NewsAdapter, events: list, alerts: list
    ) -> None:
        adapter._session = _make_rss_session(body=_rss().encode())

        with patch(
            "nexus_ingestion.adapters.news_adapter.parse_feed",
            side_effect=UnicodeEncodeError("utf-8", "x", 0, 1, "boom"),
        ):
            await adapter._poll_rss()

        assert events == []
        assert _alert_types(alerts) == ["NEWS_SOURCE_DOWN"]


async def test_no_down_alert_on_stop(feed_server: _FeedServer, events: list, alerts: list) -> None:
    """stop() closes the session while a fetch is in flight; that is not a source failure."""
    release = asyncio.Event()

    async def never_answers(_request: web.Request) -> web.StreamResponse:
        await release.wait()
        return web.Response()

    feed_server.routes["/slow"] = never_answers
    adapter = NewsAdapter(
        "srv",
        f"{feed_server.base_url}/slow",
        event_callback=events.append,
        health_callback=alerts.append,
    )
    await adapter.connect()
    runner = asyncio.create_task(adapter.run())
    try:
        async with asyncio.timeout(5):
            while not feed_server.hits:
                await asyncio.sleep(0.01)
        await adapter.stop()
        await asyncio.sleep(0.05)

        assert alerts == []
        assert adapter.health.error_count == 0
    finally:
        release.set()
        runner.cancel()
        await asyncio.gather(runner, return_exceptions=True)


async def test_poll_error_while_running_still_alerts(adapter: NewsAdapter, alerts: list) -> None:
    await adapter.stop()  # the supervisor stops an adapter before it runs it again
    session = MagicMock()
    session.get.side_effect = aiohttp.ClientConnectionError("Connection refused")
    adapter._session = session

    runner = asyncio.create_task(adapter.run())
    await asyncio.sleep(0.05)
    runner.cancel()
    await asyncio.gather(runner, return_exceptions=True)

    assert _alert_types(alerts) == ["NEWS_SOURCE_DOWN"]
    assert adapter.health.error_count == 1


async def test_poll_error_after_stop_is_silent(alerts: list) -> None:
    """An error that surfaces outside the fetch, after stop(), ends run() without an alert."""
    in_callback = asyncio.Event()
    release = asyncio.Event()

    async def failing_callback(_event: MarketEvent) -> None:
        in_callback.set()
        await release.wait()
        raise RuntimeError("consumer already closed")

    adapter = NewsAdapter(
        "srv",
        "https://example.com/feed.xml",
        event_callback=failing_callback,
        health_callback=alerts.append,
    )
    adapter._session = _make_rss_session(body=_rss().encode())
    adapter._session.close = AsyncMock()
    runner = asyncio.create_task(adapter.run())
    await asyncio.wait_for(in_callback.wait(), timeout=5)

    await adapter.stop()
    release.set()
    # Shorter than the poll interval: run() must end without sleeping it out.
    await asyncio.wait_for(runner, timeout=1)

    assert alerts == []
    assert adapter.health.error_count == 0


def test_missing_title_reports_malformed_with_reason() -> None:
    calls: list[tuple[str, str]] = []
    adapter = NewsAdapter(
        source_name="test-feed",
        source_url="https://example.com/rss",
        malformed_callback=lambda i, r: calls.append((i, r)),
    )

    assert adapter._normalize_entry(_make_rss_entry(title="")) is None

    assert calls == [("test-feed:news", "missing_title")]


@pytest.mark.parametrize(
    ("entry", "reason"),
    [
        (_make_rss_entry(link=""), "missing_url"),
        (_make_rss_entry(link="ftp://example.com/1"), "missing_url"),
        (None, "missing_title"),
        (MagicMock(title=123), "normalize_error"),
    ],
)
def test_entry_drop_reasons(adapter: NewsAdapter, entry: object, reason: str) -> None:
    assert adapter._normalize_entry(entry) is None

    assert adapter.health.malformed_by_reason == {reason: 1}


def test_entry_rejected_before_normalising_reports_missing_url(adapter: NewsAdapter) -> None:
    adapter._reject_entry(_make_rss_entry(link=""))

    assert adapter.health.malformed_by_reason == {"missing_url": 1}


def _has_child_process() -> bool:
    """Whether this process has a child, running or zombie; the child is not reaped."""
    try:
        os.waitid(os.P_ALL, 0, os.WEXITED | os.WNOHANG | os.WNOWAIT)
    except ChildProcessError:
        return False
    return True


async def _longest_stall(until: asyncio.Task[None]) -> float:
    """The longest time the event loop did not run while the task was in progress."""
    longest = 0.0
    last = time.monotonic()
    while not until.done():
        await asyncio.sleep(0.01)
        now = time.monotonic()
        longest = max(longest, now - last)
        last = now
    return longest


# Each takes feedparser far longer than the deadline, in regular expressions that hold the GIL.
_SLOW_BODIES = {
    "newlines before the root": b"\n" * 60_000 + _rss().encode(),
    "comment openers": _rss()
    .replace("s</desc", "<![CDATA[" + "<!--" * 200_000 + "]]></desc")
    .encode(),
}


class TestParseDeadline:
    @pytest.mark.parametrize("name", list(_SLOW_BODIES))
    async def test_slow_body_fails_the_poll_and_does_not_stall_the_loop(
        self, events: list, alerts: list, name: str
    ) -> None:
        adapter = NewsAdapter(
            "feed",
            "https://news.example/rss?apikey=ABC123",  # pragma: allowlist secret
            parse_timeout=1.5,
            event_callback=events.append,
            health_callback=alerts.append,
        )
        adapter._session = _make_rss_session(body=_SLOW_BODIES[name])

        started = time.monotonic()
        with capture_logs() as logs:
            poll = asyncio.create_task(adapter._poll_rss())
            stall = await _longest_stall(poll)
            await poll

        assert time.monotonic() - started < 4
        assert stall < 0.5
        assert events == []
        assert _alert_types(alerts) == ["NEWS_SOURCE_DOWN"]
        assert adapter.health.error_count == 1
        (record,) = [r for r in logs if r["event"] == "rss_parse_error"]
        assert record["error_type"] == "TimeoutError"
        assert not any("ABC123" in str(value) for value in record.values()), record
        assert not _has_child_process()

    async def test_cancelled_poll_leaves_no_process(self, adapter: NewsAdapter) -> None:
        """The service cancels the adapter task on shutdown, also in the middle of a parse."""
        adapter._session = _make_rss_session(body=b"\n" * 60_000 + _rss().encode())
        poll = asyncio.create_task(adapter._poll_rss())
        async with asyncio.timeout(5):
            while not _has_child_process():
                await asyncio.sleep(0.01)
        await asyncio.sleep(0.5)

        poll.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(poll, timeout=2)

        assert not _has_child_process()


def _feed_of(items: str, rss_attributes: str = "") -> bytes:
    return (
        f'<rss version="2.0" {rss_attributes}><channel><title>t</title>{items}</channel></rss>'
    ).encode()


class TestFeedLimits:
    @pytest.mark.parametrize("link", ["https://example.com/{}", "/{}"])
    def test_link_over_the_url_limit_is_malformed(self, adapter: NewsAdapter, link: str) -> None:
        longest = "https://example.com/" + "a" * 2028  # 2,048 characters
        path = "a" * 2028

        event = adapter._normalize_entry(_make_rss_entry(link=link.format(path)))
        assert event is not None
        assert event.payload["url"] == longest

        assert adapter._normalize_entry(_make_rss_entry(link=link.format(path + "a"))) is None
        assert adapter.health.malformed_by_reason == {"missing_url": 1}

    async def test_dedup_store_keeps_fixed_size_keys(self, adapter: NewsAdapter) -> None:
        items = (
            "<item><title>a</title><link>https://example.com/1</link></item>"
            f"<item><title>b</title><link>https://example.com/{'b' * 50_000}</link></item>"
            f"<item><title>c</title><guid isPermaLink='false'>{'c' * 50_000}</guid></item>"
        )
        adapter._session = _make_rss_session(body=_feed_of(items))

        await adapter._poll_rss()

        assert len(adapter._seen_urls) == 3
        assert {len(key) for key in adapter._seen_urls} == {32}

    async def test_entries_past_the_limit_are_ignored_with_one_warning(
        self, adapter: NewsAdapter, events: list
    ) -> None:
        items = "".join(
            f"<item><title>n{i}</title><link>https://example.com/{i}</link></item>"
            for i in range(600)
        )
        adapter._session = _make_rss_session(body=_feed_of(items))

        with capture_logs() as logs:
            await adapter._poll_rss()

        assert [e.payload["headline"] for e in events] == [f"n{i}" for i in range(500)]
        (record,) = [r for r in logs if r["log_level"] == "warning"]
        assert record["event"] == "rss_feed_cut"
        assert record["source_name"] == "test-rss"

    async def test_feed_at_the_entry_limit_is_not_cut(
        self, adapter: NewsAdapter, events: list
    ) -> None:
        items = "".join(
            f"<item><title>n{i}</title><link>https://example.com/{i}</link></item>"
            for i in range(500)
        )
        adapter._session = _make_rss_session(body=_feed_of(items))

        with capture_logs() as logs:
            await adapter._poll_rss()

        assert len(events) == 500
        assert [r for r in logs if r["log_level"] == "warning"] == []


async def test_xml_base_does_not_put_the_feed_secrets_into_links(events: list) -> None:
    """feedparser resolves relative links against the document's own xml:base."""
    feed_url = "https://u:pw@news.example/rss?apikey=ABC123"  # pragma: allowlist secret
    links = [
        "/a",
        "#b",
        "?page=2",
        # What a link carries itself is kept.
        "https://me:own@other.example/c?apikey=own",  # pragma: allowlist secret
    ]
    items = "".join(f"<item><title>t</title><link>{link}</link></item>" for link in links)
    adapter = NewsAdapter("feed", feed_url, event_callback=events.append)
    adapter._session = _make_rss_session(body=_feed_of(items, f'xml:base="{feed_url}"'))

    await adapter._poll_rss()

    assert [e.payload["url"] for e in events] == [
        "https://news.example/a",
        "https://news.example/rss#b",
        "https://news.example/rss?page=2",
        "https://me:own@other.example/c?apikey=own",  # pragma: allowlist secret
    ]


class TestPollYields:
    """A feed of broken entries must not hold the event loop for the whole poll."""

    _ENTRIES = (
        _parsed_entry(title="", link="https://example.com/1"),
        _parsed_entry(title="", link="https://example.com/2"),
        _parsed_entry(link="", title="no link 1"),
        _parsed_entry(link="", title="no link 2"),
    )

    async def test_other_tasks_run_between_entries(self) -> None:
        ticks = 0
        ticks_at_drop: list[int] = []

        async def tick() -> None:
            nonlocal ticks
            while True:
                ticks += 1
                await asyncio.sleep(0)

        adapter = NewsAdapter(
            "srv",
            "https://example.com/feed.xml",
            malformed_callback=lambda _id, _reason: ticks_at_drop.append(ticks),
        )
        ticker = asyncio.create_task(tick())
        try:
            await _poll_entries(adapter, *self._ENTRIES)
        finally:
            ticker.cancel()

        assert len(ticks_at_drop) == 4
        assert all(a < b for a, b in itertools.pairwise(ticks_at_drop)), ticks_at_drop

    async def test_cancel_ends_a_poll_between_entries(self) -> None:
        dropped: list[str] = []

        def cancel_the_poll(_id: str, reason: str) -> None:
            dropped.append(reason)
            poll.cancel()

        adapter = NewsAdapter(
            "srv", "https://example.com/feed.xml", malformed_callback=cancel_the_poll
        )
        poll = asyncio.create_task(_poll_entries(adapter, *self._ENTRIES))

        with pytest.raises(asyncio.CancelledError):
            await poll

        assert dropped == ["missing_title"]


async def test_empty_entries_are_counted_once_each(adapter: NewsAdapter) -> None:
    empty = "<item></item>"
    good = "<item><title>n</title><link>https://example.com/{}</link></item>"
    # Later polls bring new articles above the empty entries, which moves them down.
    for items in (empty * 3, good.format(1) + empty * 3, good.format(2) + empty * 3):
        adapter._session = _make_rss_session(body=_feed_of(items))
        await adapter._poll_rss()

    assert adapter.health.malformed_by_reason == {"missing_url": 3}


class TestParserOutputBound:
    """The document's xml:base is repeated in every relative link, so parsing can grow a feed."""

    async def test_long_xml_base_does_not_multiply_the_output(self, adapter: NewsAdapter) -> None:
        items = "".join(f"<item><title>t</title><link>/{i}</link></item>" for i in range(1000))
        base = f"https://news.example:{'0' * 20_000}443/"
        body = _feed_of(items, f'xml:base="{base}"')

        feed = await parse_feed(body, "", timeout=10)

        assert feed.entry_count == 1000
        assert len(feed.entries) == 500
        assert {len(entry.link) for entry in feed.entries} == {2049}

        adapter._session = _make_rss_session(body=body)
        with capture_logs() as logs:
            await adapter._poll_rss()
            await adapter._poll_rss()

        # Cut links that differ only in the removed part are still separate entries.
        assert adapter.health.malformed_by_reason == {"missing_url": 500}
        assert [r["entries"] for r in logs if r["event"] == "rss_feed_cut"] == [1000, 1000]

    async def test_long_texts_are_cut_and_still_told_apart(self, adapter: NewsAdapter) -> None:
        text = "x" * 50_000
        items = "".join(
            f"<item><title>{text}{i}</title><description>{text}</description>"
            f"<content:encoded>{text}</content:encoded></item>"
            for i in range(3)
        )
        body = _feed_of(items, 'xmlns:content="http://purl.org/rss/1.0/modules/content/"')

        feed = await parse_feed(body, "", timeout=10)

        for entry in feed.entries:
            texts = [entry.title, entry.summary, *(part["value"] for part in entry.content)]
            assert max(map(len, texts)) <= 16_000

        adapter._session = _make_rss_session(body=body)
        await adapter._poll_rss()
        await adapter._poll_rss()
        assert adapter.health.malformed_by_reason == {"missing_url": 3}

    async def test_parser_memory_is_limited(self) -> None:
        items = "<item><title>t</title><link>/a</link></item>" * 2000
        body = _feed_of(items, f'xml:base="https://news.example/{"a" * 1_000_000}/"')

        with pytest.raises(FeedParseError, match="MemoryError"):
            await parse_feed(body, "", timeout=30)
