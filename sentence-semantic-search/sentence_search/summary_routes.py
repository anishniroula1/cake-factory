from typing import Annotated

from fastapi import APIRouter, HTTPException, Query
from opensearchpy.exceptions import OpenSearchException

from sentence_search.components import (
    all_sentence_summary_service,
    sentence_summary_service,
)
router = APIRouter()


@router.get(
    "/applications/{applicationId}/sentences/semantic-summary",
    tags=["Sentence summaries"],
)
def application_semantic_summary(
    applicationId: str,
    threshold: Annotated[int, Query(ge=1, le=100)],
    sklearnThreshold: Annotated[int, Query(ge=1, le=100)],
    analysisGroup: Annotated[str, Query(min_length=1)] = "Asylee",
    pageSize: Annotated[int, Query(ge=1, le=100)] = 100,
    nextToken: str | None = None,
):
    """Return one page and match counts for only that page."""

    try:
        return sentence_summary_service.application_summary(
            applicationId,
            analysisGroup,
            threshold,
            pageSize,
            nextToken,
            sklearnThreshold,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    except (OpenSearchException, RuntimeError) as error:
        raise HTTPException(status_code=503, detail=str(error)) from error


@router.get(
    "/applications/{applicationId}/sentences/semantic-summary-all",
    tags=["Sentence summaries"],
)
def all_application_semantic_summary(
    applicationId: str,
    threshold: Annotated[int, Query(ge=1, le=100)],
    sklearnThreshold: Annotated[int, Query(ge=1, le=100)],
    analysisGroup: Annotated[str, Query(min_length=1)] = "Asylee",
):
    """Return summaries and totals for every eligible application sentence."""

    try:
        return all_sentence_summary_service.application_summary(
            applicationId,
            analysisGroup,
            threshold,
            sklearnThreshold,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    except (OpenSearchException, RuntimeError) as error:
        raise HTTPException(status_code=503, detail=str(error)) from error
