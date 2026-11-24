from similarity_completed.opensearch import constants
from similarity_completed.opensearch.config import Config
from similarity_completed.opensearch.contracts import CatalogRecord
from similarity_completed.opensearch.errors import CatalogNotReadyError
from similarity_completed.opensearch.utill.score import cosine_distance, minimum_opensearch_score
from similarity_completed.opensearch.utill.sentence_text_similarity import SentenceTextSimilarity
from similarity_completed.opensearch.utill.vector import read_catalog_vector, validate_vector


class SentenceCatalogOpenSearchStore:
    """Read source vectors and search eligible sentence-catalog matches."""

    def __init__(self, config: Config, client) -> None:
        self.config = config
        self.client = client
        self.sentence_text_similarity = SentenceTextSimilarity()

    def load_catalog_records_by_sentence_keys(
        self, catalog_alias: str, sentence_keys: list[str]
    ) -> dict[str, CatalogRecord]:
        """Load numeric vectors for unique source sentence keys.

        Input: catalog_alias="sentence_semantic_catalog_asylee",
        sentence_keys=["abc123", "def456", "abc123"]
        Output: {"abc123": {"sentence_key": "abc123", "vector": [...]},
        "def456": {...}}

        Duplicate keys are loaded once. A missing document or vector raises a
        retryable error because a recent catalog refresh may still be becoming
        visible.
        """

        unique_sentence_keys = list(dict.fromkeys(sentence_keys))
        catalog_records: dict[str, CatalogRecord] = {}

        batch_size = constants.OPENSEARCH_TERMS_BATCH_SIZE
        for offset in range(0, len(unique_sentence_keys), batch_size):
            sentence_key_batch = unique_sentence_keys[offset : offset + batch_size]
            if not sentence_key_batch:
                continue

            # IVF-SQ16 changes the internal search representation, not the
            # numeric vector kept in the document source. Read that array
            # directly so this flow does not depend on binary doc-value support.
            search_response = self.client.search(
                index=catalog_alias,
                body={
                    "size": len(sentence_key_batch),
                    "track_total_hits": False,
                    "_source": [
                        "sentenceKey",
                        constants.VECTOR_FIELD,
                    ],
                    "query": {"ids": {"values": sentence_key_batch}},
                },
            )
            for catalog_hit in search_response["hits"]["hits"]:
                catalog_source = catalog_hit.get("_source", {})
                vector_value = catalog_source.get(constants.VECTOR_FIELD)
                if vector_value is None:
                    continue
                sentence_key = catalog_source["sentenceKey"]
                catalog_records[sentence_key] = {
                    "sentence_key": sentence_key,
                    "vector": read_catalog_vector(vector_value, constants.VECTOR_DIMENSION),
                }

        missing_sentence_keys = [
            sentence_key
            for sentence_key in unique_sentence_keys
            if sentence_key not in catalog_records
        ]
        if missing_sentence_keys:
            raise CatalogNotReadyError(
                f"{len(missing_sentence_keys)} source catalog vector(s) are not visible yet"
            )
        return catalog_records

    def search_matching_sentence_keys_by_vector(
        self, catalog_alias: str, source_sentence_key: str, vector: list[float]
    ) -> dict[str, float]:
        """Find sentence keys whose vectors satisfy the similarity threshold.
        Radial search and composite aggregation return every qualifying key.

        Input: catalog_alias="sentence_semantic_catalog_refugee",
        source_sentence_key="abc123", vector=[512 Titan float values]
        Output: {"abc123": 0.0, "def456": 0.08}

        The source key is always included with distance 0.0. Other keys are
        returned when they satisfy the configured similarity threshold and
        contain at least five words.
        """

        validate_vector(vector, constants.VECTOR_DIMENSION)
        sentence_key_distances = {source_sentence_key: 0.0}
        after_key = None
        while True:
            sentence_key_page, after_key = self._search_matching_sentence_key_page(catalog_alias, vector, after_key)
            sentence_key_distances.update(sentence_key_page)
            if after_key is None:
                return sentence_key_distances

    def _search_matching_sentence_key_page(
        self, catalog_alias: str, vector: list[float], after_key: dict | None
    ) -> tuple[dict[str, float], dict | None]:
        """Retrieve one composite-aggregation page of semantic matches. The
        returned token is passed to the next request until no after_key remains.

        Input: catalog_alias="sentence_semantic_catalog_asylee",
        vector=[512 Titan float values], after_key={"sentenceKey": "def456"}
        Output: ({"ghi789": 0.06}, {"sentenceKey": "ghi789"})

        Pass after_key=None for the first page. The returned token is None on
        the final page.
        """

        composite = {
            "size": constants.OPENSEARCH_TERMS_BATCH_SIZE,
            "sources": [{"sentenceKey": {"terms": {"field": "sentenceKey"}}}],
        }
        if after_key:
            composite["after"] = after_key

        search_response = self.client.search(
            index=catalog_alias,
            body={
                "size": 0,
                "track_total_hits": False,
                "query": {
                    "knn": {
                        constants.VECTOR_FIELD: {
                            "vector": vector,
                            "min_score": minimum_opensearch_score(
                                self.config.titan_sentence_similarity_threshold
                            ),
                            "method_parameters": {"nprobes": constants.IVF_NPROBES},
                            "filter": {
                                "bool": {
                                    "filter": [
                                        {
                                            "range": {
                                                "wordCount": {
                                                    "gte": constants.MINIMUM_MATCH_WORD_COUNT
                                                }
                                            }
                                        }
                                    ],
                                    "must_not": [
                                        {"term": {"isNonMatcher": True}},
                                        {"term": {"isTracer": True}},
                                        {"term": {"isFormLanguage": True}},
                                    ],
                                }
                            },
                        }
                    }
                },
                "aggs": {
                    "matches": {
                        "composite": composite,
                        "aggs": {"sample": {"top_hits": {"size": 1, "_source": ["sentenceKey"]}}},
                    }
                },
            },
        )
        matching_key_aggregation = search_response["aggregations"]["matches"]
        sentence_key_distances = {}
        for sentence_key_bucket in matching_key_aggregation["buckets"]:
            catalog_hit = sentence_key_bucket["sample"]["hits"]["hits"][0]
            sentence_key = catalog_hit["_source"]["sentenceKey"]
            sentence_key_distances[sentence_key] = cosine_distance(float(catalog_hit["_score"]))
        return sentence_key_distances, matching_key_aggregation.get("after_key")

    def search_matching_sentence_keys_by_bm25_and_sklearn(
        self,
        catalog_alias: str,
        source_sentence_key: str,
        source_sentence_content: str,
    ) -> dict[str, float]:
        """Find lexical matches using BM25 and scikit-learn cosine similarity.

        Input: one source sentence key and its sentence text.
        Output: target sentence keys mapped to scikit-learn cosine distance.

        BM25 applies the configured term and score percentage. Scikit-learn
        then applies its configured cosine threshold. Search-after reads all
        qualifying pages, so the page size is not a total-result limit.
        """

        sentence_key_distances: dict[str, float] = {}
        search_after = None
        maximum_score = None

        while True:
            search_response = self.client.search(
                index=catalog_alias,
                body=self._bm25_search_body(
                    source_sentence_content,
                    search_after,
                ),
            )
            page = self._read_bm25_candidate_page(
                search_response,
                source_sentence_key,
                maximum_score,
            )
            maximum_score = page["maximum_score"]
            candidates = page["candidates"]
            candidate_items = list(candidates.items())
            cosine_percentages = self.sentence_text_similarity.cosine_percentages(
                source_sentence_content,
                [
                    candidate["sentence_content"]
                    for _, candidate in candidate_items
                ],
            )
            for (target_sentence_key, _), cosine_percentage in zip(
                candidate_items,
                cosine_percentages,
                strict=True,
            ):
                if (
                    cosine_percentage
                    >= self.config.sklearn_sentence_similarity_threshold
                ):
                    sentence_key_distances[target_sentence_key] = round(
                        1.0 - (cosine_percentage / 100.0),
                        8,
                    )

            search_after = page["next_search_after"]
            if search_after is None:
                return sentence_key_distances

    def _bm25_search_body(
        self,
        source_sentence_content: str,
        search_after: list | None,
    ) -> dict:
        """Build one BM25 catalog page with production eligibility filters."""

        search_body = {
            "size": constants.BM25_CANDIDATE_PAGE_SIZE,
            "track_total_hits": False,
            "track_scores": True,
            "_source": ["sentenceKey", "sentenceContent"],
            "sort": [{"_score": "desc"}, {"sentenceKey": "asc"}],
            "query": {
                "bool": {
                    "filter": [
                        {
                            "range": {
                                "wordCount": {
                                    "gte": constants.MINIMUM_MATCH_WORD_COUNT
                                }
                            }
                        }
                    ],
                    "must_not": [
                        {"term": {"isNonMatcher": True}},
                        {"term": {"isTracer": True}},
                        {"term": {"isFormLanguage": True}},
                    ],
                    "must": [
                        {
                            "match": {
                                "sentenceContent": {
                                    "query": source_sentence_content,
                                    "minimum_should_match": (
                                        f"{self.config.bm25_threshold_percentage}%"
                                    ),
                                }
                            }
                        }
                    ],
                }
            },
        }
        if search_after is not None:
            search_body["search_after"] = search_after
        return search_body

    def _read_bm25_candidate_page(
        self,
        search_response: dict,
        source_sentence_key: str,
        maximum_score: float | None,
    ) -> dict:
        """Keep one page's candidates and return the next search-after value."""

        hits = search_response.get("hits", {}).get("hits", [])
        if not hits:
            return {
                "candidates": {},
                "maximum_score": maximum_score,
                "next_search_after": None,
            }

        if maximum_score is None:
            response_maximum = search_response.get("hits", {}).get("max_score")
            maximum_score = float(
                response_maximum
                if response_maximum is not None
                else hits[0]["_score"]
            )
        score_threshold = maximum_score * (
            self.config.bm25_threshold_percentage / 100.0
        )

        candidates = {}
        below_score_threshold = False
        for hit in hits:
            if float(hit["_score"]) < score_threshold:
                below_score_threshold = True
                break

            source = hit["_source"]
            candidate_key = str(source["sentenceKey"])
            if candidate_key == source_sentence_key:
                continue
            sentence_content = source.get("sentenceContent")
            if not isinstance(sentence_content, str):
                raise CatalogNotReadyError(
                    "BM25 catalog result is missing sentenceContent"
                )
            candidates[candidate_key] = {
                "sentence_content": sentence_content,
            }

        next_search_after = None
        if (
            not below_score_threshold
            and len(hits) == constants.BM25_CANDIDATE_PAGE_SIZE
            and hits[-1].get("sort")
        ):
            next_search_after = hits[-1]["sort"]
        return {
            "candidates": candidates,
            "maximum_score": maximum_score,
            "next_search_after": next_search_after,
        }
