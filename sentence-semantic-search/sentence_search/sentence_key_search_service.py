import re

from sentence_search.logging import logger
from sentence_search.opensearch_store import OpenSearchStore
from sentence_search.sentence_summary_service import SentenceSummaryService

SENTENCE_KEY_PATTERN = re.compile(r"^[0-9a-f]{64}$")


def occurrence_match_sort_key(match: dict) -> tuple:
    """Put the highest score first and keep equal scores stable."""

    return (
        -float(match["matchPercentage"]),
        str(match["sentenceKey"]),
        int(match["globalId"]),
    )


class SentenceKeySearchService:
    def __init__(
        self,
        opensearch: OpenSearchStore,
        sentence_summary: SentenceSummaryService,
    ):
        """Save the OpenSearch store used by sentence-key search."""

        self.opensearch = opensearch
        self.sentence_summary = sentence_summary

    def search(
        self,
        application_id: str,
        sentence_key: str,
        analysis_group: str,
        threshold: int,
        sklearn_threshold: int | None = None,
    ) -> dict:
        """Return all exact and similar sentences with their scores.

        Input: one SHA-256 sentence key and application A1.
        Output: every matching sentence outside A1 with exact or similar type.
        """

        sentence_key = self.validate_source_sentence(
            sentence_key,
            analysis_group,
        )
        sentence_key, search_keys, details_by_key = self.matching_keys(
            sentence_key,
            analysis_group,
            threshold,
            sklearn_threshold,
        )
        occurrences = self.opensearch.matching_occurrences(
            search_keys,
            application_id,
            analysis_group,
        )
        matches = self.add_match_details(
            occurrences,
            sentence_key,
            details_by_key,
        )
        matches.sort(key=occurrence_match_sort_key)
        exact_count = sum(match["matchType"] == "exact" for match in matches)
        similar_count = len(matches) - exact_count
        logger.info(
            "Sentence-key matching completed: exact_count=%s, "
            "similar_count=%s, total_count=%s.",
            exact_count,
            similar_count,
            len(matches),
        )

        return {
            "applicationId": application_id,
            "analysisGroup": analysis_group,
            "sentenceKey": sentence_key,
            "thresholdPercentage": threshold,
            "sklearnThresholdPercentage": (
                threshold if sklearn_threshold is None else sklearn_threshold
            ),
            "matchingCountScope": "allResults",
            "directMatchingKeyCount": len(search_keys) - 1,
            "exactMatchCount": exact_count,
            "similarMatchCount": similar_count,
            "totalMatches": len(matches),
            "returnedMatches": len(matches),
            "matches": matches,
            "neuralSearchUsed": False,
            "vectorSearchUsed": True,
            "bm25SearchUsed": True,
            "sklearnCosineUsed": True,
        }

    def validate_source_sentence(
        self,
        sentence_key: str,
        analysis_group: str,
    ) -> str:
        """Require an eligible source sentence from the requested application.

        Input: a saved key and analysis group Asylee.
        Output: the normalized key when its source sentence can be matched.
        """

        sentence_key = sentence_key.strip().lower()
        if not SENTENCE_KEY_PATTERN.fullmatch(sentence_key):
            raise ValueError("sentenceKey must be a 64-character SHA-256 value")
        if not self.opensearch.eligible_sentence_exists(
            sentence_key,
            analysis_group,
        ):
            raise ValueError(
                "sentenceKey is not an eligible sentence for this analysisGroup"
            )
        return sentence_key

    def matching_keys(
        self,
        sentence_key: str,
        analysis_group: str,
        threshold: int,
        sklearn_threshold: int | None = None,
    ) -> tuple:
        """Return the source key, matching keys, and scores.

        Input: a saved sentence key and threshold 90.
        Output: exact and similar catalog keys with cosine percentages.
        """

        sentence_key = sentence_key.strip().lower()
        if not SENTENCE_KEY_PATTERN.fullmatch(sentence_key):
            raise ValueError("sentenceKey must be a 64-character SHA-256 value")
        if not 1 <= threshold <= 100:
            raise ValueError("threshold must be between 1 and 100")

        details_by_source = self.sentence_summary.matching_key_details(
            [sentence_key],
            analysis_group,
            threshold,
            sklearn_threshold,
        )
        details_by_key = details_by_source[sentence_key]
        search_keys = [
            sentence_key,
            *sorted(key for key in details_by_key if key != sentence_key),
        ]
        return sentence_key, search_keys, details_by_key

    @staticmethod
    def add_match_details(
        occurrences: list,
        sentence_key: str,
        details_by_key: dict,
    ) -> list:
        """Add exact or similar type and score to occurrence records."""

        matches = []
        for occurrence in occurrences:
            occurrence_key = occurrence["sentenceKey"]
            match_type = (
                "exact" if occurrence_key == sentence_key else "similar"
            )
            matches.append(
                {
                    **occurrence,
                    **details_by_key[occurrence_key],
                    "matchType": match_type,
                }
            )
        return matches
