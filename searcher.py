from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Mapping, Sequence

from db import CrawlDatabase


TERM_PATTERN = re.compile(r"[a-z0-9]+")


def tokenize_query(query: str) -> list[str]:
    """Tokenize a search string into normalized terms."""

    return TERM_PATTERN.findall(query.lower())


def calculate_relevance(
    query_terms: Sequence[str],
    term_frequencies: Mapping[str, int],
) -> float:
    """
    Standalone relevance heuristic.

    This function is intentionally isolated so you can replace it later without
    touching the indexing pipeline or the query execution flow.
    """

    unique_terms = set(query_terms)
    match_count = sum(1 for term in unique_terms if term_frequencies.get(term, 0) > 0)
    tf_score = sum(term_frequencies.get(term, 0) for term in query_terms)
    return float(tf_score + (match_count * 0.5))


@dataclass(frozen=True, slots=True)
class SearchResult:
    """One ranked search hit."""

    url: str
    origin_url: str
    depth: int
    score: float
    title: str | None = None


@dataclass(slots=True)
class _Candidate:
    """Intermediate aggregation bucket during query execution."""

    url: str
    origin_url: str
    depth: int
    title: str | None
    term_frequencies: dict[str, int] = field(default_factory=dict)


class SearchEngine:
    """Read-only query engine over the SQLite inverted index."""

    def __init__(self, database: CrawlDatabase) -> None:
        self._database = database

    def search(self, query: str, limit: int = 20) -> list[tuple[str, str, int]]:
        """
        Return assignment-compatible `(relevant_url, origin_url, depth)` triples.
        """

        hits = self.search_detailed(query=query, limit=limit)
        return [(hit.url, hit.origin_url, hit.depth) for hit in hits]

    def search_detailed(self, query: str, limit: int = 20) -> list[SearchResult]:
        """Return ranked results with scores for the web dashboard."""

        terms = tokenize_query(query)
        if not terms:
            return []

        postings = self._database.fetch_postings(terms)
        candidates: dict[str, _Candidate] = {}

        for posting in postings:
            candidate = candidates.get(posting.url)
            if candidate is None:
                candidate = _Candidate(
                    url=posting.url,
                    origin_url=posting.origin_url,
                    depth=posting.depth,
                    title=posting.title,
                )
                candidates[posting.url] = candidate
            candidate.term_frequencies[posting.term] = posting.term_frequency

        ranked_results = [
            SearchResult(
                url=candidate.url,
                origin_url=candidate.origin_url,
                depth=candidate.depth,
                score=calculate_relevance(terms, candidate.term_frequencies),
                title=candidate.title,
            )
            for candidate in candidates.values()
        ]
        ranked_results.sort(key=lambda item: (-item.score, item.depth, item.url))
        return ranked_results[:limit]
