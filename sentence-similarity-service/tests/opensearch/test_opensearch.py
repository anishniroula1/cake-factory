import pytest

from similarity_completed.opensearch import constants
from similarity_completed.opensearch.errors import CatalogNotReadyError, PermanentDataError
from similarity_completed.opensearch.opensearch_store import OccurrenceOpenSearchStore, SentenceCatalogOpenSearchStore
from similarity_completed.opensearch.utill.catalog import select_catalog_alias
from similarity_completed.opensearch.utill.score import cosine_distance, cosine_similarity, minimum_opensearch_score
from similarity_completed.opensearch.utill.vector import read_catalog_vector


class Client:
    def __init__(self, responses=None):
        self.responses = responses or []
        self.searches = []
        self.bulks = []
        self.bulk_response = {"errors": False, "items": [{"update": {"status": 200}}]}

    def search(self, **values):
        self.searches.append(values)
        return self.responses.pop(0)

    def bulk(self, **values):
        self.bulks.append(values)
        return self.bulk_response


def match_bucket(sentence_key, score):
    return {"sample": {"hits": {"hits": [{"_score": score, "_source": {"sentenceKey": sentence_key}}]}}}


def test_score_conversion_and_catalog_selection(service_config):
    assert (minimum_opensearch_score(90), cosine_distance(0.95), cosine_similarity(0.95)) == pytest.approx(
        (0.95, 0.1, 0.9)
    )
    assert [select_catalog_alias(group) for group in ("Asylee", "refugee")] == ["catalog-asylee", "catalog-refugee"]
    with pytest.raises(PermanentDataError):
        select_catalog_alias("unknown")


def test_catalog_records_load_text_and_vectors(service_config):
    sentence_key = "a" * 64
    client = Client(
        [
            {
                "hits": {
                    "hits": [
                        {
                            "_id": sentence_key,
                            "_source": {
                                "sentenceKey": sentence_key,
                                "sentenceContent": "They traveled to the city.",
                                "wordCount": 5,
                                "isNonMatcher": False,
                                "isTracer": False,
                                "isFormLanguage": False,
                                "sentenceContentVector": [0.25, 0.75],
                            },
                        },
                    ]
                }
            }
        ]
    )
    store = SentenceCatalogOpenSearchStore(service_config, client)
    records = store.load_catalog_records_by_sentence_keys("catalog-asylee", [sentence_key, sentence_key])

    assert records[sentence_key] == {
        "sentence_key": sentence_key,
        "sentence_content": "They traveled to the city.",
        "vector": pytest.approx([0.25, 0.75]),
    }
    assert store.load_catalog_records_by_sentence_keys("catalog-asylee", []) == {}


@pytest.mark.parametrize("response", [
    {"hits": {"hits": [{"_id": "a", "_source": {"sentenceKey": "a"}}]}},
    {"hits": {"hits": [{"_id": "a", "_source": {"sentenceKey": "a", "sentenceContentVector": [0.25, 0.75]}}]}},
    {"timed_out": True, "hits": {"hits": []}},
    {"_shards": {"failed": 1}, "hits": {"hits": []}},
])
def test_incomplete_catalog_results_are_retryable(service_config, response):
    client = Client([response])
    with pytest.raises(CatalogNotReadyError):
        SentenceCatalogOpenSearchStore(service_config, client).load_catalog_records_by_sentence_keys(
            "catalog-asylee", ["a"]
        )


def test_catalog_matches_reads_all_pages_and_keeps_exact_key(service_config):
    source_key = "a" * 64
    target_key = "b" * 64
    client = Client(
        [
            {
                "aggregations": {
                    "matches": {"buckets": [match_bucket(target_key, 0.95)], "after_key": {"sentenceKey": target_key}}
                }
            },
            {"aggregations": {"matches": {"buckets": []}}},
        ]
    )
    matches = SentenceCatalogOpenSearchStore(service_config, client).search_matching_sentence_keys_by_vector(
        "catalog-asylee", source_key, [0.1, 0.2]
    )

    assert matches == {source_key: 0.0, target_key: pytest.approx(0.1)}
    knn = client.searches[0]["body"]["query"]["knn"]
    assert knn["sentenceContentVector"]["method_parameters"] == {"nprobes": 64}
    search_filter = knn["sentenceContentVector"]["filter"]["bool"]
    assert search_filter["filter"] == [{"range": {"wordCount": {"gte": 5}}}]
    assert search_filter["must_not"] == [
        {"term": {"isNonMatcher": True}},
        {"term": {"isTracer": True}},
        {"term": {"isFormLanguage": True}},
    ]


def test_bm25_candidates_use_sklearn_sentence_similarity_threshold(
    service_config,
):
    source_key = "a" * 64
    target_key = "b" * 64
    sentence = "The applicant lived in Ethiopia."
    client = Client(
        [
            {
                "hits": {
                    "max_score": 10.0,
                    "hits": [
                        {
                            "_score": 10.0,
                            "_source": {
                                "sentenceKey": target_key,
                                "sentenceContent": sentence,
                            },
                            "sort": [10.0, target_key],
                        }
                    ],
                }
            }
        ]
    )

    matches = SentenceCatalogOpenSearchStore(
        service_config,
        client,
    ).search_matching_sentence_keys_by_bm25_and_sklearn(
        "catalog-asylee",
        source_key,
        sentence,
    )

    assert matches == {target_key: 0.0}
    sentence_match = client.searches[0]["body"]["query"]["bool"]["must"][0]
    assert sentence_match["match"]["sentenceContent"]["minimum_should_match"] == "80%"


def test_target_occurrences_searches_every_page_and_excludes_source_application(monkeypatch, service_config):
    monkeypatch.setattr(constants, "OPENSEARCH_TERMS_BATCH_SIZE", 1)
    sentence_key = "a" * 64
    client = Client(
        [
            {
                "hits": {
                    "hits": [
                        {
                            "_source": {"globalId": 200, "tspId": 20, "applicationId": 2, "sentenceKey": sentence_key},
                            "sort": [200],
                        }
                    ]
                }
            },
            {
                "hits": {
                    "hits": [
                        {
                            "_source": {"globalId": 201, "tspId": 21, "applicationId": 3, "sentenceKey": sentence_key},
                            "sort": [201],
                        }
                    ]
                }
            },
            {"hits": {"hits": []}},
        ]
    )

    occurrences = OccurrenceOpenSearchStore(client).search_target_occurrences_outside_source_application(
        {sentence_key: 0.08}, "Asylee", 1
    )

    assert [item["global_id"] for item in occurrences] == [200, 201]
    assert client.searches[1]["body"]["search_after"] == [200]


def test_invalid_vector_data_is_rejected(service_config):
    with pytest.raises(PermanentDataError):
        read_catalog_vector("not-an-array", constants.VECTOR_DIMENSION)
    with pytest.raises(PermanentDataError):
        read_catalog_vector([0.1], constants.VECTOR_DIMENSION)
    with pytest.raises(PermanentDataError):
        read_catalog_vector([True] * constants.VECTOR_DIMENSION, constants.VECTOR_DIMENSION)
