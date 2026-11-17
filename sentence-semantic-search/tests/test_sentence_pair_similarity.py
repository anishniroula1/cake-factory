import pytest

from sentence_search.sentence_pair_similarity import (
    SentencePairSimilarityService,
)


class FakeTransport:
    def __init__(self, vectors):
        self.vectors = iter(vectors)
        self.requests = []

    def perform_request(self, method, path, body):
        self.requests.append((method, path, body))
        return {
            "inference_results": [
                {
                    "output": [
                        {
                            "name": "sentence_embedding",
                            "data": next(self.vectors),
                        }
                    ],
                    "status_code": 200,
                }
            ]
        }


class FakeOpenSearchClient:
    def __init__(self, vectors):
        self.transport = FakeTransport(vectors)


def test_sentence_pair_returns_titan_and_sklearn_cosine_results():
    client = FakeOpenSearchClient([[1.0, 0.0], [0.8, 0.6]])
    service = SentencePairSimilarityService(client, "model-123")

    result = service.compare(
        "John submitted the form for approval",
        "David submitted the form for approval",
    )

    assert result["titan"]["cosineSimilarityPercentage"] == 80.0
    assert result["sklearn"]["cosineSimilarityPercentage"] == 81.82
    assert result["titanEmbeddingDimension"] == 2
    assert len(client.transport.requests) == 2


def test_sentence_pair_requires_the_opensearch_model_id():
    service = SentencePairSimilarityService(FakeOpenSearchClient([]), "")

    with pytest.raises(RuntimeError, match="OPENSEARCH_SEMANTIC_MODEL_ID"):
        service.compare("First sentence", "Second sentence")
