from contextlib import asynccontextmanager
from time import perf_counter

from fastapi import FastAPI
from fastapi.middleware.gzip import GZipMiddleware
from starlette.requests import Request

from sentence_search.components import opensearch_store
from sentence_search.csv_export_routes import router as csv_export_router
from sentence_search.logging import logger
from sentence_search.routes import router
from sentence_search.sentence_match_routes import router as sentence_match_router
from sentence_search.sentence_pair_similarity import (
    router as sentence_pair_similarity_router,
)
from sentence_search.summary_routes import router as summary_router


@asynccontextmanager
async def lifespan(_: FastAPI):
    """Confirm OpenSearch is available before accepting requests."""

    opensearch_store.wait_until_ready()
    yield


app = FastAPI(
    title="Semantic Sentence Matching",
    version="1.0.0",
    description=("Sentence-level semantic matching with Amazon Titan and OpenSearch."),
    lifespan=lifespan,
)


@app.middleware("http")
async def log_search_request(request: Request, call_next):
    """Log one start and completion message for each non-health API call."""

    if request.url.path == "/health":
        return await call_next(request)

    started_at = perf_counter()
    logger.info(
        "Search API request started: method=%s, path=%s.",
        request.method,
        request.url.path,
    )
    try:
        response = await call_next(request)
    except Exception as error:
        logger.error(
            "Search API request failed after %.2f seconds: method=%s, "
            "path=%s, error=%s.",
            perf_counter() - started_at,
            request.method,
            request.url.path,
            type(error).__name__,
        )
        raise

    logger.info(
        "Search API request completed: method=%s, path=%s, status=%s, "
        "duration=%.2f seconds.",
        request.method,
        request.url.path,
        response.status_code,
        perf_counter() - started_at,
    )
    return response


# Match pages contain repeated field names and sentence text. Compressing only
# responses above 1 KB reduces transfer time without touching small responses.
app.add_middleware(GZipMiddleware, minimum_size=1_000, compresslevel=5)
app.include_router(router)
app.include_router(summary_router)
app.include_router(sentence_match_router)
app.include_router(sentence_pair_similarity_router)
app.include_router(csv_export_router)
