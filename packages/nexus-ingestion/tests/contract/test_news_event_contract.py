"""Contract between the output of `NewsAdapter` and the shared `NewsArticle` model.

Every item of a hostile feed that the adapter publishes must survive the wire format and validate
as a `NewsArticle` on the consumer side.
"""

from __future__ import annotations

import io
import json

import feedparser
import pytest
from nexus_common.schemas.market_event import MarketEvent, NewsArticle
from nexus_ingestion.adapters.news_adapter import NewsAdapter

_ITEM = "<item><title>{title}</title><link>{link}</link><description>{desc}</description></item>"
_FEED = (
    '<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>t</title>'
    + _ITEM.format(
        title="Apple unveils new phone",
        link="https://news.example/a",
        desc='&lt;p&gt;Read &lt;a href="https://news.example/tag/bitcoin"&gt;more&lt;/a&gt;'
        " &amp;amp; more&lt;/p&gt;",
    )
    + _ITEM.format(
        title="Fed holds rates",
        link="https://news.example/b",
        desc='&lt;img src="https://cdn.example/eth.png"&gt; Oil prices fall',
    )
    + _ITEM.format(title="A&#0;B headline", link="https://news.example/c", desc="s")
    + _ITEM.format(title="Relative link", link="/news/1", desc="s")
    + _ITEM.format(title="Scheme-relative link", link="//cdn.example/2", desc="s")
    + _ITEM.format(title="Odd scheme", link="feed:abc", desc="s")
    + _ITEM.format(title="NUL in link", link="https://news.example/a&#0;b", desc="s")
    + _ITEM.format(title="W " * 40000, link="https://news.example/long", desc="s")
    + "</channel></rss>"
)

_ENTRIES = feedparser.parse(io.BytesIO(_FEED.encode())).entries
_ADAPTER = NewsAdapter("demo", "https://news.example/feed.xml")
_PUBLISHED = [
    (entry, event) for entry in _ENTRIES if (event := _ADAPTER._normalize_entry(entry)) is not None
]


def test_hostile_feed_keeps_the_resolvable_items() -> None:
    assert len(_ENTRIES) == 8
    assert [event.payload["url"] for _, event in _PUBLISHED] == [
        "https://news.example/a",
        "https://news.example/b",
        "https://news.example/c",
        "https://news.example/news/1",
        "https://cdn.example/2",
        "https://news.example/long",
    ]


@pytest.mark.parametrize(
    "event", [event for _, event in _PUBLISHED], ids=[f"item{i}" for i in range(len(_PUBLISHED))]
)
def test_normalised_entries_validate_as_news_article(event: MarketEvent) -> None:
    restored = MarketEvent.from_redis_fields(event.to_redis_fields())

    article = restored.validated_payload()

    assert isinstance(article, NewsArticle)
    assert "\\u0000" not in json.dumps(restored.payload)
    assert len(article.headline) <= 500


def test_markup_in_summary_leaves_only_the_text() -> None:
    summaries = {
        event.payload["headline"]: event.payload["body_summary"] for _, event in _PUBLISHED
    }

    assert summaries["Apple unveils new phone"] == "Read more & more"
    assert summaries["Fed holds rates"] == "Oil prices fall"
