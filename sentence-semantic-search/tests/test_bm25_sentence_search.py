from dataclasses import replace

from sentence_search.config import config
from sentence_search.opensearch_store import OpenSearchStore, bm25_catalog_query
from sentence_search.sentence_text_similarity import SentenceTextSimilarity


def test_bm25_query_uses_word_and_candidate_settings():
    test_config = replace(
        config,
        bm25_candidate_size=500,
        bm25_threshold_percentage=80,
    )

    body = bm25_catalog_query(
        test_config,
        "A sentence with a different applicant name",
    )
    sentence_match = body["query"]["bool"]["must"][0]["match"][
        "sentenceContent"
    ]

    assert body["size"] == 500
    assert sentence_match["minimum_should_match"] == "80%"
    assert body["sort"] == [{"_score": "desc"}, {"sentenceKey": "asc"}]


def test_bm25_query_uses_search_after_for_later_pages():
    body = bm25_catalog_query(
        config,
        "A sentence with enough words for matching",
        [8.5, "key-1000"],
    )

    assert body["search_after"] == [8.5, "key-1000"]


def test_bm25_candidates_use_dynamic_percentage_of_max_score():
    store = OpenSearchStore(
        replace(config, bm25_threshold_percentage=80),
        client=object(),
    )
    response = {
        "hits": {
            "max_score": 10.0,
            "hits": [
                {
                    "_score": 9.0,
                    "_source": {
                        "sentenceKey": "kept",
                        "sentenceContent": "The applicant submitted the form",
                    },
                },
                {
                    "_score": 7.9,
                    "_source": {
                        "sentenceKey": "removed",
                        "sentenceContent": "A weaker result",
                    },
                },
            ],
        }
    }

    candidates = store.bm25_match_candidates(response, "source")

    assert list(candidates) == ["kept"]
    assert candidates["kept"]["bm25ScoreThreshold"] == 8.0


def test_full_bm25_page_returns_a_cursor_instead_of_stopping_at_page_size():
    store = OpenSearchStore(
        replace(
            config,
            bm25_candidate_size=2,
            bm25_threshold_percentage=80,
        ),
        client=object(),
    )
    response = {
        "hits": {
            "max_score": 10.0,
            "hits": [
                {
                    "_score": 10.0,
                    "sort": [10.0, "key-1"],
                    "_source": {
                        "sentenceKey": "key-1",
                        "sentenceContent": "First matching sentence",
                    },
                },
                {
                    "_score": 9.0,
                    "sort": [9.0, "key-2"],
                    "_source": {
                        "sentenceKey": "key-2",
                        "sentenceContent": "Second matching sentence",
                    },
                },
            ],
        }
    }

    page = store.bm25_match_candidate_page(response, "source", None, 0)

    assert page["nextSearchAfter"] == [9.0, "key-2"]
    assert list(page["candidates"]) == ["key-1", "key-2"]


def test_sklearn_word_vectors_return_cosine_percentages():
    scores = SentenceTextSimilarity().cosine_percentages(
        "John submitted the form for approval",
        [
            "John submitted the form for approval",
            "David submitted the form for approval",
        ],
    )

    assert scores == [100.0, 81.82]
