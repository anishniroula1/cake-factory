import base64
import binascii
import json
import math


def minimum_opensearch_score(threshold: int) -> float:
    """Convert a cosine percentage into an OpenSearch score.

    Input:
        threshold=90
    Output:
        0.95
    """

    if not 1 <= threshold <= 100:
        raise ValueError("threshold must be between 1 and 100")
    cosine_threshold = threshold / 100.0
    # For cosine distance d = 1 - cosine, OpenSearch uses (2 - d) / 2.
    return (1.0 + cosine_threshold) / 2.0


def cosine_percentage(opensearch_score: float) -> float:
    """Convert an OpenSearch cosine score into a percentage.

    Input:
        opensearch_score=0.95
    Output:
        90.0
    """

    if opensearch_score <= 0:
        raise ValueError("opensearch_score must be greater than zero")
    cosine_similarity = (2.0 * opensearch_score) - 1.0
    cosine_similarity = max(-1.0, min(1.0, cosine_similarity))
    return round(max(0.0, cosine_similarity) * 100.0, 2)


def cosine_distance(opensearch_score: float) -> float:
    """Convert an OpenSearch cosine score into cosine distance.

    Input:
        opensearch_score=0.95
    Output:
        0.10, which represents 90 percent cosine similarity.
    """

    if opensearch_score <= 0:
        raise ValueError("opensearch_score must be greater than zero")
    cosine_similarity = (2.0 * opensearch_score) - 1.0
    cosine_similarity = max(-1.0, min(1.0, cosine_similarity))
    return round(1.0 - cosine_similarity, 8)


def vector_cosine_similarity(source_vector: list, target_vector: list) -> float:
    """Calculate cosine similarity directly from two stored vectors.

    Hybrid search returns a normalized combined score, not the raw k-NN
    score. Reading the target vector lets the API continue reporting the real
    cosine similarity separately from the hybrid ranking score.
    """

    if len(source_vector) != len(target_vector) or not source_vector:
        raise ValueError("Vectors must have the same non-zero dimension")
    dot_product = sum(
        source_value * target_value
        for source_value, target_value in zip(
            source_vector,
            target_vector,
            strict=True,
        )
    )
    source_norm = math.sqrt(sum(value * value for value in source_vector))
    target_norm = math.sqrt(sum(value * value for value in target_vector))
    if source_norm == 0 or target_norm == 0:
        raise ValueError("Vectors cannot have a zero magnitude")
    return max(-1.0, min(1.0, dot_product / (source_norm * target_norm)))


def vector_match_details(source_vector: list, target_vector: list) -> dict:
    """Return cosine metrics in the same format used by k-NN results."""

    similarity = vector_cosine_similarity(source_vector, target_vector)
    return {
        "matchPercentage": round(max(0.0, similarity) * 100.0, 2),
        "cosineDistance": round(1.0 - similarity, 8),
        "openSearchScore": round((1.0 + similarity) / 2.0, 8),
    }


def encode_page_token(state: dict) -> str:
    """Put the OpenSearch cursor and request state into one token."""

    payload = json.dumps(state, separators=(",", ":"), sort_keys=True)
    return base64.urlsafe_b64encode(payload.encode("utf-8")).decode("ascii")


def decode_page_token(token: str) -> dict:
    """Read a pagination token and reject broken values."""

    try:
        payload = base64.urlsafe_b64decode(token.encode("ascii")).decode("utf-8")
        state = json.loads(payload)
    except (
        ValueError,
        UnicodeDecodeError,
        binascii.Error,
        json.JSONDecodeError,
    ) as error:
        raise ValueError("Invalid nextToken") from error
    if not isinstance(state, dict):
        raise ValueError("Invalid nextToken")
    has_global_id_cursor = state.get("afterGlobalId") is not None
    has_catalog_cursor = state.get("afterKey") is not None
    has_application_offset = state.get("applicationOffset") is not None
    if not (
        has_global_id_cursor
        or has_catalog_cursor
        or has_application_offset
    ):
        raise ValueError("Invalid nextToken")
    return state
