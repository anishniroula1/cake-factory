from typing import Annotated

from fastapi import APIRouter, HTTPException, Query
from opensearchpy.exceptions import OpenSearchException

from sentence_search.components import (
    application_match_service,
    document_match_service,
    paginated_sentence_key_search_service,
    sentence_key_search_service,
)
router = APIRouter()

SENTENCE_KEY_QUERY = Query(
    min_length=64,
    max_length=64,
    description=(
        "Saved SHA-256 key with a non-tracer, non-form occurrence in the "
        "requested analysis group."
    ),
)
THRESHOLD_QUERY = Query(
    ge=1,
    le=100,
    description=(
        "Minimum accepted Titan-vector cosine percentage."
    ),
)
SKLEARN_THRESHOLD_QUERY = Query(
    ge=1,
    le=100,
    description="Minimum accepted scikit-learn text cosine percentage.",
)


@router.get(
    "/applications/{applicationId}/sentences/application-matches",
    tags=["Sentence matches"],
)
def application_sentence_matches(
    applicationId: str,
    threshold: Annotated[int, THRESHOLD_QUERY],
    sklearnThreshold: Annotated[int, SKLEARN_THRESHOLD_QUERY],
    analysisGroup: Annotated[str, Query(min_length=1)] = "Asylee",
):
    """Return all other applications ranked by matching sentence pairs."""

    try:
        return application_match_service.compare(
            applicationId,
            analysisGroup,
            threshold,
            sklearnThreshold,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    except (OpenSearchException, RuntimeError) as error:
        raise HTTPException(status_code=503, detail=str(error)) from error


@router.get(
    "/documents/{tspId}/sentences/document-matches",
    tags=["Sentence matches"],
)
def document_sentence_matches(
    tspId: str,
    threshold: Annotated[int, THRESHOLD_QUERY],
    sklearnThreshold: Annotated[int, SKLEARN_THRESHOLD_QUERY],
    analysisGroup: Annotated[str, Query(min_length=1)] = "Asylee",
):
    """Return all TSP documents matching sentences from one source document."""

    try:
        return document_match_service.compare(
            tspId,
            analysisGroup,
            threshold,
            sklearnThreshold,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    except (OpenSearchException, RuntimeError) as error:
        raise HTTPException(status_code=503, detail=str(error)) from error


@router.get(
    "/applications/{applicationId}/sentences/semantic-search",
    tags=["Sentence matches"],
)
def sentence_key_semantic_search(
    applicationId: str,
    sentenceKey: Annotated[str, SENTENCE_KEY_QUERY],
    threshold: Annotated[int, THRESHOLD_QUERY],
    sklearnThreshold: Annotated[int, SKLEARN_THRESHOLD_QUERY],
    analysisGroup: Annotated[str, Query(min_length=1)] = "Asylee",
):
    """Return every exact and similar sentence for one saved sentence key."""

    try:
        return sentence_key_search_service.search(
            applicationId,
            sentenceKey,
            analysisGroup,
            threshold,
            sklearnThreshold,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    except (OpenSearchException, RuntimeError) as error:
        raise HTTPException(status_code=503, detail=str(error)) from error


@router.get(
    "/applications/{applicationId}/sentences/semantic-search-paginated",
    tags=["Sentence matches"],
)
def paginated_sentence_key_semantic_search(
    applicationId: str,
    sentenceKey: Annotated[str, SENTENCE_KEY_QUERY],
    threshold: Annotated[int, THRESHOLD_QUERY],
    analysisGroup: Annotated[str, Query(min_length=1)] = "Asylee",
    pageSize: Annotated[
        int,
        Query(
            ge=1,
            le=100,
            description="Number of unique catalog matches to return.",
        ),
    ] = 100,
    nextToken: Annotated[
        str | None,
        Query(description="Catalog cursor returned by the previous page."),
    ] = None,
):
    """Page catalog keys and return their occurrences as one sorted list."""

    try:
        return paginated_sentence_key_search_service.search(
            applicationId,
            sentenceKey,
            analysisGroup,
            threshold,
            pageSize,
            nextToken,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    except (OpenSearchException, RuntimeError) as error:
        raise HTTPException(status_code=503, detail=str(error)) from error
