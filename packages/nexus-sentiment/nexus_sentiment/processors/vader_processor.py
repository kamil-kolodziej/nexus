"""VADER sentiment processor implementation."""

from __future__ import annotations

from collections.abc import Container
from importlib.metadata import version as _pkg_version

from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

from nexus_sentiment.processors.base import BaseSentimentProcessor, SentimentResult

# VADER writes every emoji out as words before scoring, and its time grows with the square of the
# number of words. Emoji after this many are not scored.
_MAX_EMOJI = 20


def _limit_emoji(text: str, emojis: Container[str]) -> str:
    """Replace every emoji after the first ``_MAX_EMOJI`` with a space."""
    count = 0
    chars = []
    # VADER looks emoji up one character at a time, so counting characters matches it.
    for char in text:
        if char in emojis:
            count += 1
            if count > _MAX_EMOJI:
                char = " "
        chars.append(char)
    return "".join(chars)


class VaderProcessor(BaseSentimentProcessor):
    """Rule-based sentiment analysis using VADER."""

    def __init__(self) -> None:
        self._analyzer: SentimentIntensityAnalyzer | None = None

    async def load(self) -> None:
        """Load VADER analyzer."""
        self._load_sync()

    def _load_sync(self) -> None:
        """Synchronous load for use in property-based tests."""
        self._analyzer = SentimentIntensityAnalyzer()

    def analyze(self, text: str) -> SentimentResult:
        """Run VADER inference on text.

        ``confidence`` is ``abs(compound)``: it measures sentiment strength, not certainty; neutral
        texts have confidence near 0. It is not comparable with FinBERT's class probability.
        """
        if self._analyzer is None:
            msg = "VaderProcessor not loaded — call load() first"
            raise RuntimeError(msg)

        scores = self._analyzer.polarity_scores(_limit_emoji(text, self._analyzer.emojis))
        compound = scores["compound"]

        if compound >= 0.05:
            label = "positive"
        elif compound <= -0.05:
            label = "negative"
        else:
            label = "neutral"

        return SentimentResult(
            label=label,
            score=compound,
            confidence=abs(compound),
        )

    async def close(self) -> None:
        """Release resources."""
        self._analyzer = None

    @property
    def model_id(self) -> str:
        """Return VADER version identifier."""
        return f"vader:{_pkg_version('vaderSentiment')}"
