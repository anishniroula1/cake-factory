from collections import defaultdict
from math import ceil

from sentence_search.opensearch_store import (
    CATALOG_PAGE_SIZE,
    VECTOR_FIELD,
    OpenSearchStore,
    bm25_catalog_query,
    catalog_eligibility_filters,
    catalog_vector_query,
)
from sentence_search.logging import logger
from sentence_search.search_utils import (
    cosine_distance,
    cosine_percentage,
    cosine_similarity_score,
    decode_page_token,
    encode_page_token,
    minimum_opensearch_score,
)
from sentence_search.sentence_text_similarity import SentenceTextSimilarity

MSEARCH_BATCH_SIZE = 100  # Source sentences sent in one OpenSearch msearch call.


class SentenceSummaryService:
    def __init__(self, opensearch: OpenSearchStore):
        """Save the OpenSearch store used by the application summary."""

        self.opensearch = opensearch
        self.sentence_text_similarity = SentenceTextSimilarity()

    def application_summary(
        self,
        application_id: str,
        analysis_group: str,
        threshold: int,
        page_size: int,
        next_token: str | None,
        sklearn_threshold: int | None = None,
    ) -> dict:
        """Return one sentence page and counts for only that page.

        Input: application A1, analysis group Asylee, and page size 50.
        Output: up to 50 sentences with page-only match counts.
        """

        sklearn_threshold = self._validate_thresholds(
            threshold,
            sklearn_threshold,
        )

        if next_token:
            state = decode_page_token(next_token)
            self._validate_token(
                state,
                application_id,
                analysis_group,
                threshold,
                sklearn_threshold,
                page_size,
            )
            after_global_id = state["afterGlobalId"]
            total_sentences = int(state["totalSentences"])
            returned_before = int(state["returnedSentences"])
            include_total = False
        else:
            after_global_id = None
            total_sentences = 0
            returned_before = 0
            include_total = True

        result = self.opensearch.application_occurrence_page(
            application_id,
            analysis_group,
            page_size,
            after_global_id,
            include_total,
        )
        if include_total:
            total_sentences = int(result["totalSentences"] or 0)

        sentences = result["sentences"]
        logger.info(
            "Eligible source sentences loaded: count=%s, analysis_group=%s.",
            len(sentences),
            analysis_group,
        )
        source_keys = sorted({sentence["sentenceKey"] for sentence in sentences})
        similar_keys_by_source = self._similar_keys_at_threshold(
            source_keys,
            analysis_group,
            threshold,
            sklearn_threshold,
        )

        # Count all exact and similar candidates for this page in one
        # occurrence aggregation instead of one query per source sentence.
        candidate_keys = set(source_keys)
        for source_key in source_keys:
            candidate_keys.update(similar_keys_by_source[source_key])
        counts = self.opensearch.occurrence_counts_by_key(
            list(candidate_keys),
            application_id,
            analysis_group,
        )

        response_sentences = []
        section_counts = defaultdict(int)
        for sentence in sentences:
            source_key = sentence["sentenceKey"]
            similar_keys = similar_keys_by_source[source_key]
            exact_count = counts.get(source_key, 0)
            similar_count = sum(counts.get(key, 0) for key in similar_keys)
            total_count = exact_count + similar_count
            response_sentences.append(
                {
                    **sentence,
                    "exactMatchCount": exact_count,
                    "similarMatchCount": similar_count,
                    "totalMatchCount": total_count,
                    "directMatchingKeyCount": len(similar_keys),
                }
            )
            section_counts[sentence.get("sectionName", "")] += total_count

        returned_after = returned_before + len(response_sentences)
        new_token = None
        next_after = result["nextAfterGlobalId"]
        if next_after:
            new_token = encode_page_token(
                {
                    "type": "applicationSentenceSummary",
                    "applicationId": application_id,
                    "analysisGroup": analysis_group,
                    "threshold": threshold,
                    "sklearnThreshold": sklearn_threshold,
                    "pageSize": page_size,
                    "afterGlobalId": next_after,
                    "totalSentences": total_sentences,
                    "returnedSentences": returned_after,
                }
            )

        total_pages = ceil(total_sentences / page_size) if total_sentences else 0
        total_matching = sum(
            sentence["totalMatchCount"] for sentence in response_sentences
        )
        return {
            "applicationId": application_id,
            "analysisGroup": analysis_group,
            "thresholdPercentage": threshold,
            "sklearnThresholdPercentage": sklearn_threshold,
            "summaryScope": "currentPage",
            "totalMatching": total_matching,
            "sectionMatches": self._section_matches(section_counts),
            "totalSentences": total_sentences,
            "returnedSentences": len(response_sentences),
            "matchingSentences": sum(
                sentence["totalMatchCount"] > 0 for sentence in response_sentences
            ),
            "pagination": {
                "page": (returned_before // page_size) + 1,
                "pageSize": page_size,
                "totalPages": total_pages,
                "hasPreviousPage": returned_before > 0,
                "hasNextPage": new_token is not None,
            },
            "nextToken": new_token,
            "sentences": response_sentences,
            "neuralSearchUsed": False,
            "vectorSearchUsed": True,
            "bm25SearchUsed": True,
            "sklearnCosineUsed": True,
        }

    def _similar_keys_at_threshold(
        self,
        source_keys: list,
        analysis_group: str,
        threshold: int,
        sklearn_threshold: int,
    ) -> dict:
        """Find catalog matches for all source keys using batched msearch."""

        scores = self.matching_key_scores(
            source_keys,
            analysis_group,
            threshold,
            sklearn_threshold,
        )
        similar_keys = {}
        for source_key in source_keys:
            similar_keys[source_key] = sorted(
                key for key in scores[source_key] if key != source_key
            )
        return similar_keys

    def matching_key_scores(
        self,
        source_keys: list,
        analysis_group: str,
        threshold: int,
        sklearn_threshold: int | None = None,
    ) -> dict:
        """Return matching catalog keys and scores for many source keys.

        Input: saved source sentence keys and threshold 90.
        Output: each source key mapped to exact and similar key percentages.
        """

        details = self.matching_key_details(
            source_keys,
            analysis_group,
            threshold,
            sklearn_threshold,
        )
        return {
            source_key: {
                target_key: match["matchPercentage"]
                for target_key, match in source_matches.items()
            }
            for source_key, source_matches in details.items()
        }

    def matching_key_details(
        self,
        source_keys: list,
        analysis_group: str,
        threshold: int,
        sklearn_threshold: int | None = None,
    ) -> dict:
        """Return complete score details for batched catalog matches.

        Input: saved source sentence keys and threshold 90.
        Output: each source key mapped to exact and similar match metadata.
        """

        sklearn_threshold = self._validate_thresholds(
            threshold,
            sklearn_threshold,
        )
        if not source_keys:
            return {}
        logger.info(
            "Sentence matching started: unique_source_count=%s, "
            "analysis_group=%s, titan_threshold=%s%%, "
            "sklearn_threshold=%s%%.",
            len(source_keys),
            analysis_group,
            threshold,
            sklearn_threshold,
        )
        catalog_records = self.opensearch.catalog_records(
            source_keys,
            analysis_group,
        )
        vectors = self.opensearch.catalog_vectors(
            source_keys,
            analysis_group,
        )
        missing_keys = [
            key
            for key in source_keys
            if key not in vectors or key not in catalog_records
        ]
        if missing_keys:
            raise RuntimeError(
                f"Catalog record or vector does not exist for {missing_keys[0]}"
            )

        qualified = {
            key: {
                key: {
                    "matchPercentage": 100.0,
                    "cosineDistance": 0.0,
                    "openSearchScore": 1.0,
                    "titanCosineSimilarityScore": 1.0,
                    "titanCosineSimilarityPercentage": 100.0,
                    "sklearnCosineSimilarityScore": None,
                    "sklearnCosineSimilarityPercentage": None,
                    "bm25MaximumScore": None,
                    "bm25HitScore": None,
                    "matchType": "exact",
                }
            }
            for key in source_keys
        }
        pending = [(key, vectors[key], None) for key in source_keys]
        while pending:
            next_pending = []
            for offset in range(0, len(pending), MSEARCH_BATCH_SIZE):
                batch = pending[offset : offset + MSEARCH_BATCH_SIZE]
                bodies = []
                for source_key, vector, after_key in batch:
                    bodies.append(
                        self._catalog_search_body(
                            source_key,
                            vector,
                            threshold,
                            after_key,
                        )
                    )
                responses = self.opensearch.multi_search_catalog(
                    bodies,
                    analysis_group,
                )
                if len(responses) != len(batch):
                    raise RuntimeError(
                        "OpenSearch returned an invalid msearch response"
                    )
                for state, response in zip(batch, responses):
                    source_key, vector, _ = state
                    result = self._catalog_result(response)
                    for bucket in result["buckets"]:
                        hit = bucket["sample"]["hits"]["hits"][0]
                        candidate_key = hit["_source"]["sentenceKey"]
                        if candidate_key == source_key:
                            continue
                        opensearch_score = float(hit["_score"])
                        percentage = cosine_percentage(opensearch_score)
                        if percentage >= threshold:
                            qualified[source_key][candidate_key] = {
                                "matchPercentage": percentage,
                                "cosineDistance": cosine_distance(
                                    opensearch_score
                                ),
                                "openSearchScore": opensearch_score,
                                "titanCosineSimilarityScore": (
                                    cosine_similarity_score(opensearch_score)
                                ),
                                "titanCosineSimilarityPercentage": percentage,
                                "sklearnCosineSimilarityScore": None,
                                "sklearnCosineSimilarityPercentage": None,
                                "bm25MaximumScore": None,
                                "bm25HitScore": None,
                                "matchType": "similar",
                            }

                    next_after_key = result.get("after_key")
                    if (
                        next_after_key
                        and len(result["buckets"]) == CATALOG_PAGE_SIZE
                    ):
                        next_pending.append(
                            (source_key, vector, next_after_key)
                        )
            pending = next_pending

        vector_relationship_count = sum(
            len(source_matches) - 1
            for source_matches in qualified.values()
        )
        logger.info(
            "Titan vector search completed: unique_source_count=%s, "
            "relationship_count=%s.",
            len(source_keys),
            vector_relationship_count,
        )

        self._merge_bm25_text_matches(
            qualified,
            source_keys,
            catalog_records,
            analysis_group,
            sklearn_threshold,
        )

        total_relationship_count = sum(
            len(source_matches) - 1
            for source_matches in qualified.values()
        )
        logger.info(
            "BM25 and scikit-learn search completed: "
            "unique_source_count=%s, total_relationship_count=%s.",
            len(source_keys),
            total_relationship_count,
        )

        return qualified

    def _merge_bm25_text_matches(
        self,
        qualified: dict,
        source_keys: list,
        catalog_records: dict,
        analysis_group: str,
        sklearn_threshold: int,
    ) -> None:
        """Merge BM25 candidates scored with scikit-learn word cosine.

        Titan vector matches remain the baseline. A BM25-only candidate is
        added only when it passes both the dynamic BM25 cutoff and the requested
        scikit-learn cosine threshold. When both searches find the same key,
        the higher cosine percentage becomes the final match percentage.
        """

        # BM25 uses search_after so the configured candidate size is a page
        # size, not a cap on the complete result set.
        pending = [(source_key, None, None) for source_key in source_keys]
        while pending:
            next_pending = []
            for offset in range(0, len(pending), MSEARCH_BATCH_SIZE):
                batch = pending[offset : offset + MSEARCH_BATCH_SIZE]
                bodies = [
                    bm25_catalog_query(
                        self.opensearch.config,
                        catalog_records[source_key]["sentenceContent"],
                        search_after,
                    )
                    for source_key, search_after, _ in batch
                ]
                responses = self.opensearch.multi_search_catalog(
                    bodies,
                    analysis_group,
                )
                if len(responses) != len(batch):
                    raise RuntimeError(
                        "OpenSearch returned an invalid BM25 msearch response"
                    )
                for state, response in zip(batch, responses, strict=True):
                    source_key, _, maximum_score = state
                    page = self.opensearch.bm25_match_candidate_page(
                        response,
                        source_key,
                        maximum_score,
                    )
                    self._merge_bm25_candidate_page(
                        qualified[source_key],
                        catalog_records[source_key]["sentenceContent"],
                        page["candidates"],
                        sklearn_threshold,
                    )
                    if page["nextSearchAfter"] is not None:
                        next_pending.append(
                            (
                                source_key,
                                page["nextSearchAfter"],
                                page["maximumScore"],
                            )
                        )
            pending = next_pending

    def _merge_bm25_candidate_page(
        self,
        qualified_matches: dict,
        source_content: str,
        bm25_candidates: dict,
        sklearn_threshold: int,
    ) -> None:
        """Score one BM25 page and merge every qualifying candidate."""

        candidate_items = list(bm25_candidates.items())
        cosine_percentages = self.sentence_text_similarity.cosine_percentages(
            source_content,
            [
                candidate["sentenceContent"]
                for _, candidate in candidate_items
            ],
        )
        for (target_key, bm25_details), cosine_percentage_value in zip(
            candidate_items,
            cosine_percentages,
            strict=True,
        ):
            existing = qualified_matches.get(target_key)
            sklearn_is_accepted = (
                cosine_percentage_value >= sklearn_threshold
            )
            if existing is None and not sklearn_is_accepted:
                continue

            score_details = {
                "sklearnCosineSimilarityScore": round(
                    cosine_percentage_value / 100.0,
                    8,
                ),
                "sklearnCosineSimilarityPercentage": (
                    cosine_percentage_value
                ),
                "bm25MaximumScore": bm25_details["bm25MaximumScore"],
                "bm25HitScore": bm25_details["bm25HitScore"],
            }
            if existing is None:
                qualified_matches[target_key] = {
                    "matchPercentage": cosine_percentage_value,
                    "cosineDistance": round(
                        1.0 - (cosine_percentage_value / 100.0),
                        8,
                    ),
                    "openSearchScore": None,
                    "titanCosineSimilarityScore": None,
                    "titanCosineSimilarityPercentage": None,
                    **score_details,
                    "matchType": "similar",
                }
                continue

            existing.update(score_details)
            if (
                sklearn_is_accepted
                and cosine_percentage_value > existing["matchPercentage"]
            ):
                existing["matchPercentage"] = cosine_percentage_value
                existing["cosineDistance"] = round(
                    1.0 - (cosine_percentage_value / 100.0),
                    8,
                )

    def _catalog_search_body(
        self,
        source_key: str,
        vector: list,
        threshold: int,
        after_key: dict | None,
    ) -> dict:
        """Make one catalog query for an msearch request."""

        composite = {
            "size": CATALOG_PAGE_SIZE,
            "sources": [{"sentenceKey": {"terms": {"field": "sentenceKey"}}}],
        }
        if after_key:
            composite["after"] = after_key
        return {
            "size": 0,
            "track_total_hits": False,
            "query": {
                "bool": {
                    "filter": catalog_eligibility_filters(),
                    "should": [
                        {"term": {"sentenceKey": source_key}},
                        {
                            "knn": {
                                VECTOR_FIELD: catalog_vector_query(
                                    self.opensearch.config,
                                    vector,
                                    threshold,
                                )
                            }
                        },
                    ],
                    "minimum_should_match": 1,
                }
            },
            "aggs": {
                "matches": {
                    "composite": composite,
                    "aggs": {
                        "sample": {
                            "top_hits": {
                                "size": 1,
                                "_source": ["sentenceKey", "sentenceContent"],
                            }
                        }
                    },
                }
            },
        }

    @staticmethod
    def _catalog_result(response: dict) -> dict:
        """Read one msearch result or show its OpenSearch error."""

        if "error" in response:
            raise RuntimeError(
                f"OpenSearch semantic search failed: {response['error']}"
            )
        return response["aggregations"]["matches"]

    @staticmethod
    def _section_matches(section_counts: dict) -> list:
        """Return section totals in a stable name order."""

        return [
            {
                "sectionName": section_name,
                "matchingCount": section_counts[section_name],
            }
            for section_name in sorted(section_counts)
        ]

    @staticmethod
    def _validate_token(
        state: dict,
        application_id: str,
        analysis_group: str,
        threshold: int,
        sklearn_threshold: int,
        page_size: int,
    ):
        """Stop a token from being reused for a different summary request."""

        expected = {
            "type": "applicationSentenceSummary",
            "applicationId": application_id,
            "analysisGroup": analysis_group,
            "threshold": threshold,
            "sklearnThreshold": sklearn_threshold,
            "pageSize": page_size,
        }
        for name, value in expected.items():
            if state.get(name) != value:
                raise ValueError("nextToken does not belong to this request")
        required = {"totalSentences", "returnedSentences"}
        if not required.issubset(state):
            raise ValueError("Invalid nextToken")

    @staticmethod
    def _validate_thresholds(
        threshold: int,
        sklearn_threshold: int | None,
    ) -> int:
        """Validate Titan and scikit-learn percentages independently.

        Existing internal callers that omit sklearn_threshold keep the earlier
        behavior by using the Titan threshold for both searches.
        """

        if not 1 <= threshold <= 100:
            raise ValueError("threshold must be between 1 and 100")
        resolved_sklearn_threshold = (
            threshold if sklearn_threshold is None else sklearn_threshold
        )
        if not 1 <= resolved_sklearn_threshold <= 100:
            raise ValueError("sklearnThreshold must be between 1 and 100")
        return resolved_sklearn_threshold
