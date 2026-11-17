import base64
import binascii
import struct
import time
from datetime import UTC, datetime

from opensearchpy import NotFoundError

from sentence_search.config import Config
from sentence_search.logging import logger
from sentence_search.open_search_client import OpenSearchClient
from sentence_search.search_utils import (
    cosine_percentage,
    cosine_similarity_score,
    minimum_opensearch_score,
)
from sentence_search.text import sentence_word_count

VECTOR_FIELD = "sentenceContentVector"
VECTOR_DIMENSION = 512
CATALOG_PAGE_SIZE = 1_000  # Catalog matches read from one aggregation page.
TERMS_BATCH_SIZE = 10_000  # Sentence keys sent in one terms filter.
VECTOR_BATCH_SIZE = 1_000  # Catalog vectors read in one OpenSearch request.
MATCH_RESULT_BATCH_SIZE = 5_000  # Occurrences read per internal search page.
APPLICATION_BUCKET_PAGE_SIZE = 1_000  # Application/key count buckets per page.
OCCURRENCE_SCAN_PAGE_SIZE = 1_000  # Occurrences checked per catalog join.
TRACER_TOP_K = 100  # Closest tracer references checked for classification.
TRACER_THRESHOLD = 70  # Minimum tracer cosine percentage used for a flag.
TRACER_MSEARCH_BATCH_SIZE = 100
CLASSIFICATION_FIELDS = ("isNonMatcher", "isTracer", "isFormLanguage")
OCCURRENCE_SOURCE_FIELDS = [
    "applicationId",
    "tspId",
    "sectionName",
    "globalId",
    "sentIdLocal",
    "sentenceKey",
    "sourceType",
    "analysisGroup",
    "isCurrent",
]
CATALOG_SOURCE_FIELDS = [
    "sentenceKey",
    "sentenceContent",
    "wordCount",
    "isNonMatcher",
    "isTracer",
    "isFormLanguage",
]


def catalog_eligibility_filters() -> list:
    """Return eligibility rules that exist only in sentence catalogs.

    A matchable sentence is not a non-matcher, tracer, or form-language
    sentence and contains at least five meaningful words. OpenSearch
    ``must_not`` excludes only an explicit true flag, so a missing target flag
    behaves like false. Source catalog metadata is completed before this final
    filter runs.
    """

    return [
        {
            "bool": {
                "must_not": [
                    {"term": {"isNonMatcher": True}},
                    {"term": {"isTracer": True}},
                    {"term": {"isFormLanguage": True}},
                ]
            }
        },
        {"range": {"wordCount": {"gt": 4}}},
    ]


def catalog_vector_query(config: Config, vector: list, threshold: int) -> dict:
    """Build a radial vector query with optional IVF search parameters."""

    query = {
        "vector": vector,
        "min_score": minimum_opensearch_score(threshold),
    }
    if config.ivf_nprobes_enabled:
        query["method_parameters"] = {"nprobes": config.ivf_nprobes}
    return query


def bm25_catalog_query(
    config: Config,
    sentence_content: str,
    search_after: list | None = None,
) -> dict:
    """Build a separate BM25 candidate query for one source sentence.

    BM25 finds sentences with strong word overlap. The caller later applies a
    dynamic BM25 score cutoff and scikit-learn cosine threshold without a
    score-normalization search pipeline.
    """

    body = {
        "size": config.bm25_candidate_size,
        "track_total_hits": False,
        "track_scores": True,
        "_source": ["sentenceKey", "sentenceContent"],
        # A stable second sort value lets search_after retrieve every page
        # when more than one catalog document has the same BM25 score.
        "sort": [{"_score": "desc"}, {"sentenceKey": "asc"}],
        "query": {
            "bool": {
                "filter": catalog_eligibility_filters(),
                "must": [
                    {
                        "match": {
                            "sentenceContent": {
                                "query": sentence_content,
                                "minimum_should_match": (
                                    f"{config.bm25_threshold_percentage}%"
                                ),
                            }
                        }
                    }
                ]
            }
        },
    }
    if search_after is not None:
        body["search_after"] = search_after
    return body


class OpenSearchStore:
    def __init__(self, config: Config, client=None):
        """Create the store with an injected client or an AWS client."""

        self.config = config
        self.client = client or OpenSearchClient(config).create_client()

    def wait_until_ready(self, attempts: int = 60):
        """Wait for OpenSearch during application startup."""

        for _ in range(attempts):
            if self.client.ping():
                return
            time.sleep(2)
        raise RuntimeError("OpenSearch did not become ready")

    def catalog_vector(self, key: str, analysis_group: str) -> list:
        """Read one saved vector using fast binary doc values."""

        if key not in self.catalog_records([key], analysis_group):
            raise RuntimeError(f"Catalog sentence is not eligible for {key}")
        vectors = self.catalog_vectors([key], analysis_group)
        if key not in vectors:
            raise RuntimeError(f"Catalog vector does not exist for {key}")
        return vectors[key]

    def catalog_vectors(self, sentence_keys: list, analysis_group: str) -> dict:
        """Read saved vectors for sentence keys without loading `_source`.

        Input: two sentence keys already present in the catalog.
        Output: each sentence key mapped to its 512-number vector.
        """

        vectors = {}
        unique_keys = sorted(set(sentence_keys))
        for offset in range(0, len(unique_keys), VECTOR_BATCH_SIZE):
            batch = unique_keys[offset : offset + VECTOR_BATCH_SIZE]
            response = self.client.search(
                index=self.config.catalog_alias_for(analysis_group),
                body={
                    "size": len(batch),
                    "track_total_hits": False,
                    "_source": False,
                    "stored_fields": "_none_",
                    "docvalue_fields": [
                        "sentenceKey",
                        {
                            "field": VECTOR_FIELD,
                            "format": "binary",
                        },
                    ],
                    "query": {
                        "bool": {
                            "filter": [
                                {"ids": {"values": batch}},
                                *catalog_eligibility_filters(),
                            ]
                        }
                    },
                },
            )
            for hit in response["hits"]["hits"]:
                fields = hit.get("fields", {})
                key_values = fields.get("sentenceKey")
                vector_values = fields.get(VECTOR_FIELD)
                if key_values and vector_values:
                    vectors[str(key_values[0])] = self._decode_binary_vector(
                        vector_values[0]
                    )
        return vectors

    def _raw_catalog_records(
        self,
        sentence_keys: list,
        analysis_group: str,
    ) -> dict:
        """Load catalog data without applying matching eligibility filters.

        Missing metadata must remain visible here so it can be completed before
        the final filtered sentence search runs.
        """

        records = {}
        unique_keys = sorted(set(sentence_keys))
        for offset in range(0, len(unique_keys), VECTOR_BATCH_SIZE):
            batch = unique_keys[offset : offset + VECTOR_BATCH_SIZE]
            response = self.client.search(
                index=self.config.catalog_alias_for(analysis_group),
                body={
                    "size": len(batch),
                    "track_total_hits": False,
                    "_source": CATALOG_SOURCE_FIELDS,
                    "docvalue_fields": [
                        "sentenceKey",
                        {"field": VECTOR_FIELD, "format": "binary"},
                    ],
                    "query": {"ids": {"values": batch}},
                },
            )
            for hit in response.get("hits", {}).get("hits", []):
                source = dict(hit.get("_source") or {})
                fields = hit.get("fields", {})
                key_values = fields.get("sentenceKey")
                sentence_key = str(
                    source.get("sentenceKey")
                    or (key_values[0] if key_values else hit.get("_id"))
                )
                source["sentenceKey"] = sentence_key
                vector_values = fields.get(VECTOR_FIELD)
                if vector_values:
                    source["_catalogVector"] = self._decode_binary_vector(
                        vector_values[0]
                    )
                records[sentence_key] = source
        return records

    def _complete_catalog_metadata(
        self,
        records: dict,
        analysis_group: str,
    ) -> None:
        """Fill missing word counts and tracer flags before sentence search.

        Word counts use the production Doc2Vec rule. A catalog sentence with
        any missing classification flag is classified from the closest tracer
        records, then the completed fields are saved back to its catalog.
        """

        updates = {}
        classification_records = []
        for sentence_key, record in records.items():
            update = {}
            if "wordCount" not in record or record["wordCount"] is None:
                sentence_content = record.get("sentenceContent")
                if not isinstance(sentence_content, str):
                    raise RuntimeError(
                        f"Catalog sentence content does not exist for {sentence_key}"
                    )
                update["wordCount"] = sentence_word_count(sentence_content)

            if not all(
                record.get(field) is not None
                for field in CLASSIFICATION_FIELDS
            ):
                vector = record.get("_catalogVector")
                if not isinstance(vector, list):
                    raise RuntimeError(
                        f"Catalog vector does not exist for {sentence_key}"
                    )
                classification_records.append((sentence_key, vector))

            if update:
                updates[sentence_key] = update

        if classification_records:
            logger.info(
                "Tracer classification started for missing catalog metadata: "
                "document_count=%s.",
                len(classification_records),
            )
            classifications = self._tracer_classifications(
                classification_records,
                analysis_group,
            )
            logger.info(
                "Tracer classification completed: document_count=%s.",
                len(classifications),
            )
            for sentence_key, classification in classifications.items():
                updates.setdefault(sentence_key, {}).update(classification)

        if not updates:
            return

        word_count_update_count = sum(
            "wordCount" in update for update in updates.values()
        )
        classification_update_count = sum(
            any(field in update for field in CLASSIFICATION_FIELDS)
            for update in updates.values()
        )
        logger.info(
            "Catalog metadata bulk update started: document_count=%s, "
            "word_count_updates=%s, classification_updates=%s.",
            len(updates),
            word_count_update_count,
            classification_update_count,
        )
        updated_at = datetime.now(UTC).isoformat()
        bulk_body = []
        for sentence_key, update in updates.items():
            update["updatedAt"] = updated_at
            bulk_body.extend(
                (
                    {"update": {"_id": sentence_key}},
                    {"doc": update},
                )
            )
        response = self.client.bulk(
            index=self.config.catalog_alias_for(analysis_group),
            body=bulk_body,
            params={"refresh": "wait_for"},
        )
        if response.get("errors"):
            failed_count = sum(
                1
                for item in response.get("items", [])
                if int(item.get("update", {}).get("status", 500)) >= 300
            )
            raise RuntimeError(
                f"OpenSearch rejected {failed_count} catalog metadata update(s)"
            )

        for sentence_key, update in updates.items():
            records[sentence_key].update(update)
        logger.info(
            "Catalog metadata bulk update completed: document_count=%s.",
            len(updates),
        )

    def _tracer_classifications(
        self,
        records: list[tuple[str, list]],
        analysis_group: str,
    ) -> dict:
        """Classify catalog sentences using the Doc2Vec tracer search rule."""

        classifications = {}
        canonical_group = self.config.canonical_analysis_group(analysis_group)
        for offset in range(0, len(records), TRACER_MSEARCH_BATCH_SIZE):
            batch = records[offset : offset + TRACER_MSEARCH_BATCH_SIZE]
            request = []
            for _, vector in batch:
                request.extend(
                    (
                        {"index": self.config.tracer_alias},
                        {
                            "size": TRACER_TOP_K,
                            "track_total_hits": False,
                            "_source": ["isNonMatcher", "isFormLanguage"],
                            "query": {
                                "bool": {
                                    "filter": [
                                        {
                                            "term": {
                                                "analysisGroup": canonical_group
                                            }
                                        }
                                    ],
                                    "must": [
                                        {
                                            "knn": {
                                                VECTOR_FIELD: {
                                                    "vector": vector,
                                                    "k": TRACER_TOP_K,
                                                }
                                            }
                                        }
                                    ],
                                }
                            },
                        },
                    )
                )
            responses = self.client.msearch(body=request).get("responses", [])
            if len(responses) != len(batch):
                raise RuntimeError(
                    "OpenSearch returned an invalid tracer msearch response"
                )
            for (sentence_key, _), response in zip(
                batch,
                responses,
                strict=True,
            ):
                classifications[sentence_key] = (
                    self._classification_from_tracer_response(response)
                )
        return classifications

    @staticmethod
    def _classification_from_tracer_response(response: dict) -> dict:
        """Combine every tracer result meeting the 70 percent cutoff."""

        if "error" in response:
            raise RuntimeError(
                f"OpenSearch tracer search failed: {response['error']}"
            )
        minimum_similarity = TRACER_THRESHOLD / 100.0
        qualifying_sources = [
            hit.get("_source", {})
            for hit in response.get("hits", {}).get("hits", [])
            if ((2.0 * float(hit["_score"])) - 1.0) >= minimum_similarity
        ]
        return {
            "isNonMatcher": any(
                bool(source.get("isNonMatcher"))
                for source in qualifying_sources
            ),
            "isFormLanguage": any(
                bool(source.get("isFormLanguage"))
                for source in qualifying_sources
            ),
            "isTracer": any(
                not bool(source.get("isNonMatcher"))
                and not bool(source.get("isFormLanguage"))
                for source in qualifying_sources
            ),
        }

    def catalog_records(
        self,
        sentence_keys: list,
        analysis_group: str,
    ) -> dict:
        """Load eligible catalog metadata keyed by sentence key.

        Occurrence documents do not contain sentence text, word count, or
        classification flags. This method reads those values from the catalog
        selected by the analysis group and leaves ineligible keys out.
        """

        records = self._raw_catalog_records(sentence_keys, analysis_group)
        self._complete_catalog_metadata(records, analysis_group)
        eligible_records = {}
        for sentence_key, record in records.items():
            if (
                int(record.get("wordCount", 0)) > 4
                and not bool(record.get("isNonMatcher", False))
                and not bool(record.get("isTracer", False))
                and not bool(record.get("isFormLanguage", False))
            ):
                public_record = {
                    key: value
                    for key, value in record.items()
                    if not key.startswith("_")
                }
                eligible_records[sentence_key] = public_record
        return eligible_records

    def _decode_binary_vector(self, encoded_vector: str) -> list:
        """Convert an OpenSearch binary vector into float values."""

        try:
            vector_bytes = base64.b64decode(
                encoded_vector,
                validate=True,
            )
        except (binascii.Error, ValueError) as error:
            raise RuntimeError("OpenSearch returned an invalid vector") from error

        expected_bytes = VECTOR_DIMENSION * 4
        if len(vector_bytes) != expected_bytes:
            raise RuntimeError(
                "OpenSearch returned a vector with "
                f"{len(vector_bytes)} bytes; expected {expected_bytes}"
            )
        return list(
            struct.unpack(
                f"<{VECTOR_DIMENSION}f",
                vector_bytes,
            )
        )

    def catalog_matches(
        self,
        source_key: str,
        vector: list,
        threshold: int,
        analysis_group: str,
    ) -> list:
        """Return every unique catalog key meeting the cosine threshold."""

        matches = []
        after_key = None
        while True:
            page = self.catalog_match_page(
                source_key,
                vector,
                threshold,
                CATALOG_PAGE_SIZE,
                after_key,
                analysis_group,
            )
            matches.extend(page["matches"])
            after_key = page["nextAfterKey"]
            if after_key is None:
                break
        return matches

    def catalog_match_page(
        self,
        source_key: str,
        vector: list,
        threshold: int,
        page_size: int,
        after_key: dict | None,
        analysis_group: str,
    ) -> dict:
        """Return one unique catalog-match page and its composite cursor."""

        # Ask for one extra bucket so the API knows whether another catalog
        # page really exists without returning an empty final page.
        composite = {
            "size": page_size + 1,
            "sources": [{"sentenceKey": {"terms": {"field": "sentenceKey"}}}],
        }
        if after_key:
            composite["after"] = after_key
        response = self.client.search(
            index=self.config.catalog_alias_for(analysis_group),
            body={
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
                                        self.config,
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
                                    "_source": [
                                        "sentenceKey",
                                        "sentenceContent",
                                    ],
                                }
                            }
                        },
                    }
                },
            },
        )
        buckets = response["aggregations"]["matches"]["buckets"]
        page_buckets = buckets[:page_size]
        matches = []
        for bucket in page_buckets:
            hit = bucket["sample"]["hits"]["hits"][0]
            candidate = hit["_source"]
            candidate_key = candidate["sentenceKey"]
            if candidate_key == source_key:
                percentage = 100.0
                match_type = "exact"
            else:
                percentage = cosine_percentage(float(hit["_score"]))
                match_type = "similar"
            if percentage >= threshold:
                matches.append(
                    {
                        "sentenceKey": candidate_key,
                        "sentenceContent": candidate["sentenceContent"],
                        "similarityPercentage": percentage,
                        "openSearchScoreThreshold": threshold,
                        "openSearchScore": float(hit["_score"]),
                        "titanCosineSimilarityScore": (
                            cosine_similarity_score(float(hit["_score"]))
                        ),
                        "titanCosineSimilarityPercentage": percentage,
                        "sklearnCosineSimilarityScore": None,
                        "sklearnCosineSimilarityPercentage": None,
                        "bm25MaximumScore": None,
                        "bm25HitScore": None,
                        "matchType": match_type,
                    }
                )

        next_after_key = None
        if len(buckets) > page_size and page_buckets:
            next_after_key = page_buckets[-1]["key"]
        return {
            "matches": matches,
            "nextAfterKey": next_after_key,
        }

    def multi_search_catalog(
        self,
        bodies: list,
        analysis_group: str,
    ) -> list:
        """Send many independent catalog searches in one OpenSearch request."""

        catalog_alias = self.config.catalog_alias_for(analysis_group)
        request = []
        for body in bodies:
            request.extend(({"index": catalog_alias}, body))
        response = self.client.msearch(body=request)
        return response["responses"]

    def bm25_match_candidates(
        self,
        response: dict,
        source_key: str,
    ) -> dict:
        """Return BM25 hits that meet the dynamic score cutoff.

        Input: a BM25 response whose maximum score is 40 and cutoff percentage
        is 80. Output: hits scoring at least 32, keyed by sentenceKey.
        """

        return self.bm25_match_candidate_page(
            response,
            source_key,
            None,
        )["candidates"]

    def bm25_match_candidate_page(
        self,
        response: dict,
        source_key: str,
        maximum_score: float | None,
    ) -> dict:
        """Read one BM25 page and return the cursor for the next page.

        The maximum score from page one is reused on every later page so the
        dynamic cutoff stays the same for the complete search.
        """

        if "error" in response:
            raise RuntimeError(
                f"OpenSearch BM25 search failed: {response['error']}"
            )
        hits = response.get("hits", {}).get("hits", [])
        if not hits:
            return {
                "candidates": {},
                "maximumScore": maximum_score,
                "nextSearchAfter": None,
            }

        if maximum_score is None:
            response_maximum = response.get("hits", {}).get("max_score")
            maximum_score = float(
                response_maximum
                if response_maximum is not None
                else hits[0]["_score"]
            )
        score_threshold = maximum_score * (
            self.config.bm25_threshold_percentage / 100.0
        )

        candidates = {}
        below_cutoff = False
        for hit in hits:
            bm25_score = float(hit["_score"])
            if bm25_score < score_threshold:
                below_cutoff = True
                break
            candidate = hit["_source"]
            candidate_key = str(candidate["sentenceKey"])
            if candidate_key == source_key:
                continue
            sentence_content = candidate.get("sentenceContent")
            if not isinstance(sentence_content, str):
                raise RuntimeError(
                    "OpenSearch BM25 search did not return sentenceContent"
                )
            candidates[candidate_key] = {
                "sentenceContent": sentence_content,
                "bm25HitScore": round(bm25_score, 8),
                "bm25MaximumScore": round(maximum_score, 8),
            }

        next_search_after = None
        if (
            not below_cutoff
            and len(hits) == self.config.bm25_candidate_size
            and hits[-1].get("sort")
        ):
            next_search_after = hits[-1]["sort"]
        return {
            "candidates": candidates,
            "maximumScore": maximum_score,
            "nextSearchAfter": next_search_after,
        }

    def _eligible_occurrence_page(
        self,
        occurrence_filters: list,
        analysis_group: str,
        page_size: int,
        after_global_id: int | None,
        include_total: bool,
    ) -> dict:
        """Join occurrence locations to eligible catalog metadata in memory.

        OpenSearch cannot join two indexes. Occurrences are therefore read in
        global-ID order, and each batch of sentence keys is checked against the
        selected catalog. Only keys returned by the catalog are eligible.
        """

        collected = []
        total = 0
        scan_after = after_global_id
        exhausted = False
        while True:
            body = {
                "size": OCCURRENCE_SCAN_PAGE_SIZE,
                "track_total_hits": False,
                "_source": OCCURRENCE_SOURCE_FIELDS,
                "sort": [{"globalId": "asc"}],
                "query": {"bool": {"filter": occurrence_filters}},
            }
            if scan_after is not None:
                body["search_after"] = [scan_after]
            response = self.client.search(
                index=self.config.occurrence_alias,
                body=body,
            )
            hits = response["hits"]["hits"]
            if not hits:
                exhausted = True
                break

            catalog_records = self.catalog_records(
                [hit["_source"]["sentenceKey"] for hit in hits],
                analysis_group,
            )
            eligible = []
            for hit in hits:
                occurrence = hit["_source"]
                catalog = catalog_records.get(str(occurrence["sentenceKey"]))
                if catalog is not None:
                    eligible.append({**occurrence, **catalog})

            if include_total:
                total += len(eligible)
            remaining = (page_size + 1) - len(collected)
            if remaining > 0:
                collected.extend(eligible[:remaining])

            scan_after = int(hits[-1]["sort"][0])
            exhausted = len(hits) < OCCURRENCE_SCAN_PAGE_SIZE
            if exhausted:
                break
            if not include_total and len(collected) > page_size:
                break

        page = collected[:page_size]
        has_next_page = len(collected) > page_size or not exhausted
        next_after = None
        if has_next_page and page:
            next_after = int(page[-1]["globalId"])
        return {
            "sentences": page,
            "nextAfterGlobalId": next_after,
            "totalSentences": total if include_total else None,
        }

    def _hydrate_occurrences(
        self,
        occurrences: list,
        analysis_group: str,
    ) -> list:
        """Add catalog sentence text and eligibility fields to occurrences."""

        catalog_records = self.catalog_records(
            [occurrence["sentenceKey"] for occurrence in occurrences],
            analysis_group,
        )
        hydrated = []
        for occurrence in occurrences:
            catalog = catalog_records.get(str(occurrence["sentenceKey"]))
            if catalog is not None:
                hydrated.append({**occurrence, **catalog})
        return hydrated

    def application_occurrence_page(
        self,
        application_id: str,
        analysis_group: str,
        page_size: int,
        after_global_id: int | None,
        include_total: bool,
    ) -> dict:
        """Return one eligible application-sentence page in global-ID order."""

        canonical_group = self.config.canonical_analysis_group(analysis_group)
        return self._eligible_occurrence_page(
            [
                {"term": {"applicationId": application_id}},
                {"term": {"analysisGroup": canonical_group}},
            ],
            canonical_group,
            page_size,
            after_global_id,
            include_total,
        )

    def tsp_occurrence_page(
        self,
        tsp_id: str,
        analysis_group: str,
        page_size: int,
        after_global_id: int | None,
    ) -> dict:
        """Return one eligible document-sentence page in global-ID order.

        Input: tsp_id="TSP-10", analysis_group="Asylee", page_size=1000.
        Output: eligible source sentences and the cursor for the next page.
        """

        canonical_group = self.config.canonical_analysis_group(analysis_group)
        return self._eligible_occurrence_page(
            [
                {"term": {"tspId": tsp_id}},
                {"term": {"analysisGroup": canonical_group}},
            ],
            canonical_group,
            page_size,
            after_global_id,
            False,
        )

    def eligible_sentence_exists(
        self,
        sentence_key: str,
        analysis_group: str,
    ) -> bool:
        """Check that the key has an eligible occurrence in the analysis group."""

        canonical_group = self.config.canonical_analysis_group(analysis_group)
        if sentence_key not in self.catalog_records(
            [sentence_key],
            canonical_group,
        ):
            return False
        response = self.client.count(
            index=self.config.occurrence_alias,
            body={
                "query": {
                    "bool": {
                        "filter": [
                            {"term": {"sentenceKey": sentence_key}},
                            {"term": {"analysisGroup": canonical_group}},
                        ]
                    }
                }
            },
        )
        return int(response["count"]) > 0

    def occurrence_counts_by_key(
        self,
        sentence_keys: list,
        excluded_application_id: str,
        analysis_group: str,
    ) -> dict:
        """Count eligible outside-application occurrences for each key."""

        canonical_group = self.config.canonical_analysis_group(analysis_group)
        counts = {}
        unique_keys = sorted(set(sentence_keys))
        for offset in range(0, len(unique_keys), TERMS_BATCH_SIZE):
            batch = unique_keys[offset : offset + TERMS_BATCH_SIZE]
            response = self.client.search(
                index=self.config.occurrence_alias,
                body={
                    "size": 0,
                    "track_total_hits": False,
                    "query": {
                        "bool": {
                            "filter": [
                                {"terms": {"sentenceKey": batch}},
                                {"term": {"analysisGroup": canonical_group}},
                            ],
                            "must_not": [
                                {"term": {"applicationId": excluded_application_id}}
                            ],
                        }
                    },
                    "aggs": {
                        "keyCounts": {
                            "terms": {
                                "field": "sentenceKey",
                                "size": len(batch),
                            }
                        }
                    },
                },
            )
            for bucket in response["aggregations"]["keyCounts"]["buckets"]:
                counts[str(bucket["key"])] = int(bucket["doc_count"])
        return counts

    def occurrence_counts_by_application_and_key(
        self,
        sentence_keys: list,
        excluded_application_id: str,
        analysis_group: str,
    ) -> list:
        """Count eligible target occurrences for each application and key.

        Input: catalog keys matching sentences from application A1.
        Output: application/key/count rows for every application except A1.
        """

        canonical_group = self.config.canonical_analysis_group(analysis_group)
        unique_keys = sorted(set(sentence_keys))
        if not unique_keys:
            return []

        key_filters = []
        for offset in range(0, len(unique_keys), TERMS_BATCH_SIZE):
            batch = unique_keys[offset : offset + TERMS_BATCH_SIZE]
            key_filters.append({"terms": {"sentenceKey": batch}})

        counts = []
        after_key = None
        while True:
            composite = {
                "size": APPLICATION_BUCKET_PAGE_SIZE,
                "sources": [
                    {"applicationId": {"terms": {"field": "applicationId"}}},
                    {"sentenceKey": {"terms": {"field": "sentenceKey"}}},
                ],
            }
            if after_key:
                composite["after"] = after_key

            response = self.client.search(
                index=self.config.occurrence_alias,
                body={
                    "size": 0,
                    "track_total_hits": False,
                    "query": {
                        "bool": {
                            "filter": [
                                {
                                    "bool": {
                                        "should": key_filters,
                                        "minimum_should_match": 1,
                                    }
                                },
                                {"term": {"analysisGroup": canonical_group}},
                            ],
                            "must_not": [
                                {"term": {"applicationId": excluded_application_id}}
                            ],
                        }
                    },
                    "aggs": {
                        "matches": {
                            "composite": composite,
                        }
                    },
                },
            )
            aggregation = response["aggregations"]["matches"]
            for bucket in aggregation["buckets"]:
                counts.append(
                    {
                        "applicationId": str(bucket["key"]["applicationId"]),
                        "sentenceKey": str(bucket["key"]["sentenceKey"]),
                        "occurrenceCount": int(bucket["doc_count"]),
                    }
                )
            after_key = aggregation.get("after_key")
            if not after_key:
                return counts

    def occurrence_counts_by_tsp_and_key(
        self,
        sentence_keys: list,
        excluded_tsp_id: str,
        analysis_group: str,
    ) -> list:
        """Count eligible target occurrences for each TSP document and key.

        Input: catalog keys matching sentences from TSP document 101.
        Output: TSP/application/key/count rows for every document except 101.
        """

        canonical_group = self.config.canonical_analysis_group(analysis_group)
        unique_keys = sorted(set(sentence_keys))
        if not unique_keys:
            return []

        key_filters = []
        for offset in range(0, len(unique_keys), TERMS_BATCH_SIZE):
            batch = unique_keys[offset : offset + TERMS_BATCH_SIZE]
            key_filters.append({"terms": {"sentenceKey": batch}})

        counts = []
        after_key = None
        while True:
            composite = {
                "size": APPLICATION_BUCKET_PAGE_SIZE,
                "sources": [
                    {"tspId": {"terms": {"field": "tspId"}}},
                    {"applicationId": {"terms": {"field": "applicationId"}}},
                    {"sentenceKey": {"terms": {"field": "sentenceKey"}}},
                ],
            }
            if after_key:
                composite["after"] = after_key

            response = self.client.search(
                index=self.config.occurrence_alias,
                body={
                    "size": 0,
                    "track_total_hits": False,
                    "query": {
                        "bool": {
                            "filter": [
                                {
                                    "bool": {
                                        "should": key_filters,
                                        "minimum_should_match": 1,
                                    }
                                },
                                {"term": {"analysisGroup": canonical_group}},
                            ],
                            "must_not": [{"term": {"tspId": excluded_tsp_id}}],
                        }
                    },
                    "aggs": {"matches": {"composite": composite}},
                },
            )
            aggregation = response["aggregations"]["matches"]
            for bucket in aggregation["buckets"]:
                counts.append(
                    {
                        "tspId": str(bucket["key"]["tspId"]),
                        "applicationId": str(bucket["key"]["applicationId"]),
                        "sentenceKey": str(bucket["key"]["sentenceKey"]),
                        "occurrenceCount": int(bucket["doc_count"]),
                    }
                )
            after_key = aggregation.get("after_key")
            if not after_key:
                return counts

    def matching_occurrences_for_applications(
        self,
        sentence_keys: list,
        application_ids: list,
        excluded_application_id: str,
        analysis_group: str,
    ) -> list:
        """Return eligible occurrences for selected matching applications."""

        canonical_group = self.config.canonical_analysis_group(analysis_group)
        unique_keys = sorted(set(sentence_keys))
        unique_application_ids = sorted(set(application_ids))
        if not unique_keys or not unique_application_ids:
            return []

        key_filters = []
        for offset in range(0, len(unique_keys), TERMS_BATCH_SIZE):
            batch = unique_keys[offset : offset + TERMS_BATCH_SIZE]
            key_filters.append({"terms": {"sentenceKey": batch}})

        matches = []
        for offset in range(0, len(unique_application_ids), TERMS_BATCH_SIZE):
            application_batch = unique_application_ids[
                offset : offset + TERMS_BATCH_SIZE
            ]
            after_global_id = None
            while True:
                body = {
                    "size": MATCH_RESULT_BATCH_SIZE,
                    "track_total_hits": False,
                    "_source": OCCURRENCE_SOURCE_FIELDS,
                    "sort": [{"globalId": "asc"}],
                    "query": {
                        "bool": {
                            "filter": [
                                {
                                    "bool": {
                                        "should": key_filters,
                                        "minimum_should_match": 1,
                                    }
                                },
                                {"terms": {"applicationId": application_batch}},
                                {"term": {"analysisGroup": canonical_group}},
                            ],
                            "must_not": [
                                {
                                    "term": {
                                        "applicationId": excluded_application_id
                                    }
                                }
                            ],
                        }
                    },
                }
                if after_global_id is not None:
                    body["search_after"] = [after_global_id]
                response = self.client.search(
                    index=self.config.occurrence_alias,
                    body=body,
                )
                hits = response["hits"]["hits"]
                matches.extend(
                    self._hydrate_occurrences(
                        [hit["_source"] for hit in hits],
                        canonical_group,
                    )
                )
                if len(hits) < MATCH_RESULT_BATCH_SIZE:
                    break
                after_global_id = int(hits[-1]["sort"][0])
        return matches

    def matching_occurrences_for_documents(
        self,
        sentence_keys: list,
        tsp_ids: list,
        excluded_tsp_id: str,
        analysis_group: str,
    ) -> list:
        """Return eligible occurrences from selected target TSP documents."""

        canonical_group = self.config.canonical_analysis_group(analysis_group)
        unique_keys = sorted(set(sentence_keys))
        unique_tsp_ids = sorted(set(tsp_ids))
        if not unique_keys or not unique_tsp_ids:
            return []

        key_filters = []
        for offset in range(0, len(unique_keys), TERMS_BATCH_SIZE):
            batch = unique_keys[offset : offset + TERMS_BATCH_SIZE]
            key_filters.append({"terms": {"sentenceKey": batch}})

        matches = []
        for offset in range(0, len(unique_tsp_ids), TERMS_BATCH_SIZE):
            tsp_batch = unique_tsp_ids[offset : offset + TERMS_BATCH_SIZE]
            after_global_id = None
            while True:
                body = {
                    "size": MATCH_RESULT_BATCH_SIZE,
                    "track_total_hits": False,
                    "_source": OCCURRENCE_SOURCE_FIELDS,
                    "sort": [{"globalId": "asc"}],
                    "query": {
                        "bool": {
                            "filter": [
                                {
                                    "bool": {
                                        "should": key_filters,
                                        "minimum_should_match": 1,
                                    }
                                },
                                {"terms": {"tspId": tsp_batch}},
                                {"term": {"analysisGroup": canonical_group}},
                            ],
                            "must_not": [{"term": {"tspId": excluded_tsp_id}}],
                        }
                    },
                }
                if after_global_id is not None:
                    body["search_after"] = [after_global_id]
                response = self.client.search(
                    index=self.config.occurrence_alias,
                    body=body,
                )
                hits = response["hits"]["hits"]
                matches.extend(
                    self._hydrate_occurrences(
                        [hit["_source"] for hit in hits],
                        canonical_group,
                    )
                )
                if len(hits) < MATCH_RESULT_BATCH_SIZE:
                    break
                after_global_id = int(hits[-1]["sort"][0])
        return matches

    def matching_occurrence_page(
        self,
        sentence_keys: list,
        excluded_application_id: str | None,
        analysis_group: str,
        page_size: int,
        after_global_id: int | None,
        include_total: bool,
        excluded_tsp_id: str | None = None,
    ) -> dict:
        """Return a page found by normal key filters, without vector search."""

        canonical_group = self.config.canonical_analysis_group(analysis_group)
        key_filters = []
        unique_keys = sorted(set(sentence_keys))
        for offset in range(0, len(unique_keys), TERMS_BATCH_SIZE):
            batch = unique_keys[offset : offset + TERMS_BATCH_SIZE]
            key_filters.append({"terms": {"sentenceKey": batch}})

        excluded_occurrences = []
        if excluded_application_id is not None:
            excluded_occurrences.append(
                {"term": {"applicationId": excluded_application_id}}
            )
        if excluded_tsp_id is not None:
            excluded_occurrences.append({"term": {"tspId": excluded_tsp_id}})

        body = {
            "size": page_size + 1,
            "track_total_hits": include_total,
            "_source": OCCURRENCE_SOURCE_FIELDS,
            "sort": [{"globalId": "asc"}],
            "query": {
                "bool": {
                    "filter": [
                        {
                            "bool": {
                                "should": key_filters,
                                "minimum_should_match": 1,
                            }
                        },
                        {"term": {"analysisGroup": canonical_group}},
                    ],
                    "must_not": excluded_occurrences,
                }
            },
        }
        if after_global_id is not None:
            body["search_after"] = [after_global_id]
        response = self.client.search(
            index=self.config.occurrence_alias,
            body=body,
        )
        hits = response["hits"]["hits"]
        page_hits = hits[:page_size]
        total = None
        if include_total:
            total = int(response["hits"]["total"]["value"])
        next_after = None
        if len(hits) > page_size and page_hits:
            next_after = int(page_hits[-1]["sort"][0])
        return {
            "matches": self._hydrate_occurrences(
                [hit["_source"] for hit in page_hits],
                canonical_group,
            ),
            "nextAfterGlobalId": next_after,
            "totalMatches": total,
        }

    def matching_occurrences(
        self,
        sentence_keys: list,
        excluded_application_id: str,
        analysis_group: str,
    ) -> list:
        """Return every matching occurrence using internal search-after pages."""

        matches = []
        after_global_id = None
        while True:
            page = self.matching_occurrence_page(
                sentence_keys,
                excluded_application_id,
                analysis_group,
                MATCH_RESULT_BATCH_SIZE,
                after_global_id,
                False,
            )
            matches.extend(page["matches"])
            after_global_id = page["nextAfterGlobalId"]
            if after_global_id is None:
                return matches

    def stats(self) -> dict:
        """Return occurrence and both catalog counts with cluster health."""

        return {
            "occurrenceDocuments": self._count(self.config.occurrence_alias),
            "asyleeCatalogDocuments": self._count(
                self.config.asylee_catalog_alias
            ),
            "refugeeCatalogDocuments": self._count(
                self.config.refugee_catalog_alias
            ),
            "clusterHealth": self.client.cluster.health()["status"],
        }

    def _count(self, index: str) -> int:
        """Count an index or return zero before it exists."""

        try:
            return int(self.client.count(index=index)["count"])
        except NotFoundError:
            return 0

    def preview(self, index: str, size: int) -> dict:
        """Return unfiltered documents and include catalog vectors."""

        body = {"size": size, "query": {"match_all": {}}}
        catalog_aliases = {
            self.config.asylee_catalog_alias,
            self.config.refugee_catalog_alias,
        }
        if index in catalog_aliases:
            body["_source"] = {"excludes": [VECTOR_FIELD]}
            body["docvalue_fields"] = [
                {
                    "field": VECTOR_FIELD,
                    "format": "binary",
                }
            ]
        response = self.client.search(index=index, body=body)
        documents = []
        for hit in response["hits"]["hits"]:
            document = {"id": hit["_id"], **hit["_source"]}
            if index in catalog_aliases:
                encoded_vector = hit.get("fields", {}).get(VECTOR_FIELD)
                if encoded_vector:
                    document[VECTOR_FIELD] = self._decode_binary_vector(
                        encoded_vector[0]
                    )
            documents.append(document)
        return {
            "count": len(documents),
            "documents": documents,
        }
