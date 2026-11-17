from typing import Any

from fastapi import APIRouter, HTTPException
from opensearchpy import OpenSearch
from opensearchpy.exceptions import OpenSearchException
from pydantic import BaseModel, Field
from sklearn.feature_extraction.text import CountVectorizer
from sklearn.metrics.pairwise import cosine_similarity

from sentence_search.components import opensearch_store
from sentence_search.config import config

router = APIRouter()


class SentencePairRequest(BaseModel):
    """Hold the two sentences that will be compared."""

    sentenceA: str = Field(min_length=1)
    sentenceB: str = Field(min_length=1)


class SentencePairSimilarityService:
    """Compare two sentences with Titan embeddings and lexical word vectors."""

    def __init__(self, client: OpenSearch, model_id: str) -> None:
        self.client = client
        self.model_id = model_id

    def compare(self, sentence_a: str, sentence_b: str) -> dict[str, Any]:
        """Generate two Titan vectors and return both similarity calculations.

        Input: sentence_a="The applicant submitted the form" and
        sentence_b="John submitted the form".
        Output: Titan embedding cosine and scikit-learn lexical cosine as
        decimal scores, percentages, and distances.
        """

        sentence_a = sentence_a.strip()
        sentence_b = sentence_b.strip()
        if not sentence_a or not sentence_b:
            raise ValueError("Both sentences must contain text")

        titan_vector_a = self._generate_titan_embedding(sentence_a)
        titan_vector_b = self._generate_titan_embedding(sentence_b)
        if len(titan_vector_a) != len(titan_vector_b):
            raise RuntimeError("Titan returned vectors with different dimensions")

        titan_score = self._cosine_score(titan_vector_a, titan_vector_b)
        sklearn_score = self._sklearn_text_cosine(sentence_a, sentence_b)
        return {
            "titan": self._similarity_result(titan_score),
            "sklearn": self._similarity_result(sklearn_score),
            "titanEmbeddingDimension": len(titan_vector_a),
        }

    def _generate_titan_embedding(self, sentence: str) -> list[float]:
        """Ask the deployed OpenSearch model for one Titan sentence vector."""

        if not self.model_id:
            raise RuntimeError("OPENSEARCH_SEMANTIC_MODEL_ID is required")
        response = self.client.transport.perform_request(
            "POST",
            f"/_plugins/_ml/_predict/text_embedding/{self.model_id}",
            body={
                "text_docs": [sentence],
                "return_number": True,
                "target_response": ["sentence_embedding"],
            },
        )
        return self._read_embedding(response)

    @staticmethod
    def _read_embedding(response: dict[str, Any]) -> list[float]:
        """Read the numeric sentence embedding from an ML prediction response."""

        for inference_result in response.get("inference_results", []):
            status_code = inference_result.get("status_code", 200)
            if status_code != 200:
                raise RuntimeError(
                    f"Titan embedding prediction returned status {status_code}"
                )
            for output in inference_result.get("output", []):
                if output.get("name") != "sentence_embedding":
                    continue
                vector = output.get("data")
                if isinstance(vector, list) and vector:
                    try:
                        return [float(value) for value in vector]
                    except (TypeError, ValueError) as error:
                        raise RuntimeError(
                            "Titan embedding contains a non-numeric value"
                        ) from error
        raise RuntimeError("Titan embedding prediction returned no vector")

    @staticmethod
    def _cosine_score(vector_a: list[float], vector_b: list[float]) -> float:
        """Calculate decimal cosine similarity for two numeric vectors."""

        score = float(cosine_similarity([vector_a], [vector_b])[0][0])
        return round(max(-1.0, min(1.0, score)), 8)

    @staticmethod
    def _sklearn_text_cosine(sentence_a: str, sentence_b: str) -> float:
        """Calculate lexical cosine using binary words and adjacent word pairs."""

        vectorizer = CountVectorizer(
            binary=True,
            lowercase=True,
            ngram_range=(1, 2),
            token_pattern=r"(?u)\b\w+\b",
        )
        try:
            sentence_vectors = vectorizer.fit_transform(
                [sentence_a, sentence_b]
            )
        except ValueError as error:
            if "empty vocabulary" not in str(error).lower():
                raise
            return 0.0
        score = float(
            cosine_similarity(
                sentence_vectors[0:1],
                sentence_vectors[1:2],
            )[0][0]
        )
        return round(max(0.0, min(1.0, score)), 8)

    @staticmethod
    def _similarity_result(score: float) -> dict[str, float]:
        """Return one cosine result as a decimal, percentage, and distance."""

        return {
            "cosineSimilarityScore": score,
            "cosineSimilarityPercentage": round(score * 100.0, 2),
            "cosineDistance": round(1.0 - score, 8),
        }


sentence_pair_similarity_service = SentencePairSimilarityService(
    opensearch_store.client,
    config.semantic_model_id,
)


@router.post("/sentences/compare-similarity", tags=["Sentence comparison"])
def compare_sentence_similarity(request: SentencePairRequest):
    """Compare two sentences using Titan embeddings and lexical word vectors."""

    try:
        return sentence_pair_similarity_service.compare(
            request.sentenceA,
            request.sentenceB,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    except (OpenSearchException, RuntimeError) as error:
        raise HTTPException(status_code=503, detail=str(error)) from error
