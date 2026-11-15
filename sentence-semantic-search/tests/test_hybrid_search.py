from dataclasses import replace

import pytest

from manage_hybrid_search_pipeline import search_pipeline_body
from sentence_search.config import config
from sentence_search.opensearch_store import (
    OpenSearchStore,
    hybrid_catalog_query,
)


class MultiSearchClient:
    def __init__(self):
        self.request = None

    def msearch(self, **request):
        self.request = request
        return {"responses": [{"hits": {"hits": []}}]}


def test_pipeline_body_combines_bm25_and_vector_weights():
    body = search_pipeline_body(0.4, 0.6)

    combination = body["phase_results_processors"][0][
        "normalization-processor"
    ]["combination"]
    assert combination["parameters"]["weights"] == [0.4, 0.6]

    with pytest.raises(ValueError, match="add up to 1.0"):
        search_pipeline_body(0.4, 0.5)


def test_hybrid_query_keeps_vector_minimum_score_and_ivf_nprobes():
    test_config = replace(
        config,
        ivf_nprobes_enabled=True,
        ivf_nprobes=128,
        hybrid_candidate_size=500,
        hybrid_bm25_minimum_should_match="70%",
    )

    body = hybrid_catalog_query(test_config, "A sentence with a new name", [0.1, 0.2], 90)
    queries = body["query"]["hybrid"]["queries"]
    vector_query = queries[1]["bool"]["must"][0]["knn"]["sentenceContentVector"]

    assert body["size"] == 500
    assert vector_query["min_score"] == 0.95
    assert vector_query["method_parameters"] == {"nprobes": 128}


def test_msearch_puts_the_pipeline_in_each_search_body():
    client = MultiSearchClient()
    store = OpenSearchStore(config, client)

    store.multi_search_catalog(
        [{"query": {"match_all": {}}}],
        "Asylee",
        search_pipeline="sentence-hybrid-search-pipeline",
    )

    assert client.request["body"][1]["search_pipeline"] == (
        "sentence-hybrid-search-pipeline"
    )
    assert "params" not in client.request
