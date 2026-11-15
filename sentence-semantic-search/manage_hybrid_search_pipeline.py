"""Create, update, inspect, or delete the hybrid search pipeline.

Examples:
    uv run python manage_hybrid_search_pipeline.py create
    uv run python manage_hybrid_search_pipeline.py update --bm25-weight 0.5 --vector-weight 0.5
    uv run python manage_hybrid_search_pipeline.py get
    uv run python manage_hybrid_search_pipeline.py delete
"""

import argparse
import json
from typing import Any

from sentence_search.config import Config
from sentence_search.open_search_client import OpenSearchClient


def search_pipeline_body(
    bm25_weight: float,
    vector_weight: float,
) -> dict[str, Any]:
    """Build the score-normalization pipeline used by hybrid queries."""

    if bm25_weight < 0 or vector_weight < 0:
        raise ValueError("Pipeline weights cannot be negative")
    if abs((bm25_weight + vector_weight) - 1.0) > 0.000001:
        raise ValueError("BM25 and vector weights must add up to 1.0")
    return {
        "description": (
            "Normalize and combine BM25 sentence text scores with Titan "
            "vector similarity scores"
        ),
        "phase_results_processors": [
            {
                "normalization-processor": {
                    "normalization": {"technique": "min_max"},
                    "combination": {
                        "technique": "arithmetic_mean",
                        "parameters": {
                            "weights": [bm25_weight, vector_weight]
                        },
                    },
                }
            }
        ],
    }


def parse_arguments() -> argparse.Namespace:
    """Read the requested pipeline operation and optional score weights."""

    parser = argparse.ArgumentParser(
        description="Manage the OpenSearch sentence hybrid search pipeline."
    )
    parser.add_argument("action", choices=("create", "update", "get", "delete"))
    parser.add_argument(
        "--pipeline-name",
        help="Override OPENSEARCH_HYBRID_SEARCH_PIPELINE for this command.",
    )
    parser.add_argument("--bm25-weight", type=float, default=0.4)
    parser.add_argument("--vector-weight", type=float, default=0.6)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the create/update request without calling OpenSearch.",
    )
    return parser.parse_args()


def main() -> None:
    """Run one pipeline management operation against OpenSearch."""

    arguments = parse_arguments()
    config = Config.from_environment()
    pipeline_name = arguments.pipeline_name or config.hybrid_search_pipeline
    pipeline_path = f"/_search/pipeline/{pipeline_name}"

    if arguments.action in {"create", "update"}:
        body = search_pipeline_body(
            arguments.bm25_weight,
            arguments.vector_weight,
        )
        if arguments.dry_run:
            print(json.dumps({"path": pipeline_path, "body": body}, indent=2))
            return
        method = "PUT"
    elif arguments.action == "get":
        body = None
        method = "GET"
    else:
        body = None
        method = "DELETE"

    client = OpenSearchClient(config).create_client()
    response = client.transport.perform_request(
        method,
        pipeline_path,
        body=body,
    )
    print(json.dumps(response, indent=2, default=str))


if __name__ == "__main__":
    main()
