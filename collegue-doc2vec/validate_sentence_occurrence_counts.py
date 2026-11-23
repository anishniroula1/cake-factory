"""Compare PostgreSQL sentence counts with OpenSearch occurrence counts.

Run from the ``collegue-doc2vec`` folder:

    uv run python validate_sentence_occurrence_counts.py tsp_ids.csv

The input CSV must contain a ``tsp_id`` column. The script uses the existing
Doc2Vec Vault, database, AWS, and OpenSearch configuration. It prints every
missing or mismatched document and writes those results to a new CSV file.
"""

import argparse
import csv
from collections.abc import Callable, Iterable, Iterator, Sequence
from pathlib import Path
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from doc2vec_completed.opensearch import constants
from doc2vec_completed.opensearch.config import Config
from ta_db_connection.atatables import SentencesVector
from ta_db_connection.database_connection import DatabaseConnection
from ta_utils.aws.opensearch.open_search_client import OpenSearchClient

DEFAULT_BATCH_SIZE = 1000
OUTPUT_COLUMNS = (
    "tsp_id",
    "sentences_vector_count",
    "sentence_occurrence_count",
    "count_difference",
    "description",
)


class SentenceOccurrenceCountValidator:
    """Compare sentence counts for a list of documents in bounded batches."""

    def __init__(
        self,
        session_factory: Callable[[], Session],
        opensearch_client: Any,
        occurrence_alias: str,
        batch_size: int = DEFAULT_BATCH_SIZE,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        self.session_factory = session_factory
        self.opensearch_client = opensearch_client
        self.occurrence_alias = occurrence_alias
        self.batch_size = batch_size

    def find_mismatches(self, tsp_ids: Sequence[int]) -> list[dict[str, int | str]]:
        """Return documents missing from either system or having unequal counts.

        Input: tsp_ids=[100, 200]
        Output: one result per mismatched tsp_id; matching documents are omitted.
        """

        mismatches: list[dict[str, int | str]] = []
        total_batches = (len(tsp_ids) + self.batch_size - 1) // self.batch_size

        for batch_number, tsp_id_batch in enumerate(
            _batches(tsp_ids, self.batch_size),
            start=1,
        ):
            database_counts = self._load_sentences_vector_counts(tsp_id_batch)
            occurrence_counts = self._load_sentence_occurrence_counts(tsp_id_batch)

            for tsp_id in tsp_id_batch:
                database_count = database_counts.get(tsp_id, 0)
                occurrence_count = occurrence_counts.get(tsp_id, 0)
                if database_count == occurrence_count and database_count > 0:
                    continue

                result = {
                    "tsp_id": tsp_id,
                    "sentences_vector_count": database_count,
                    "sentence_occurrence_count": occurrence_count,
                    "count_difference": occurrence_count - database_count,
                    "description": _mismatch_description(
                        database_count,
                        occurrence_count,
                    ),
                }
                mismatches.append(result)
                print(
                    "Mismatch: "
                    f"tsp_id={tsp_id}, "
                    f"sentences_vector_count={database_count}, "
                    f"sentence_occurrence_count={occurrence_count}. "
                    f"{result['description']}"
                )

            print(
                f"Checked batch {batch_number} of {total_batches} "
                f"({len(tsp_id_batch)} tsp_id value(s))."
            )

        return mismatches

    def _load_sentences_vector_counts(self, tsp_ids: Sequence[int]) -> dict[int, int]:
        """Count ``sentences_vector`` records for each tsp_id in one query."""

        statement = (
            select(SentencesVector.tsp_id, func.count(SentencesVector.global_id))
            .where(SentencesVector.tsp_id.in_(tsp_ids))
            .group_by(SentencesVector.tsp_id)
        )
        with self.session_factory() as session:
            return {
                int(tsp_id): int(sentence_count)
                for tsp_id, sentence_count in session.execute(statement)
            }

    def _load_sentence_occurrence_counts(
        self,
        tsp_ids: Sequence[int],
    ) -> dict[int, int]:
        """Count searchable occurrence documents for each tsp_id in one batch.

        A composite aggregation is paged until OpenSearch returns every tsp_id
        found in this batch. A missing bucket means that tsp_id has zero
        searchable occurrence documents.
        """

        counts: dict[int, int] = {}
        after_key: dict[str, object] | None = None

        while True:
            composite: dict[str, object] = {
                "size": min(len(tsp_ids), DEFAULT_BATCH_SIZE),
                "sources": [{"tsp_id": {"terms": {"field": "tspId"}}}],
            }
            if after_key is not None:
                composite["after"] = after_key

            response = self.opensearch_client.search(
                index=self.occurrence_alias,
                body={
                    "size": 0,
                    "query": {"terms": {"tspId": list(tsp_ids)}},
                    "aggregations": {
                        "tsp_id_counts": {"composite": composite},
                    },
                },
            )
            aggregation = response["aggregations"]["tsp_id_counts"]
            for bucket in aggregation.get("buckets", []):
                tsp_id = int(bucket["key"]["tsp_id"])
                counts[tsp_id] = int(bucket["doc_count"])

            after_key = aggregation.get("after_key")
            if not after_key:
                return counts


def _batches(values: Sequence[int], batch_size: int) -> Iterator[list[int]]:
    """Yield fixed-size tsp_id batches while keeping the input order."""

    for offset in range(0, len(values), batch_size):
        yield list(values[offset : offset + batch_size])


def _mismatch_description(database_count: int, occurrence_count: int) -> str:
    """Explain why one tsp_id is included in the output CSV."""

    if database_count == 0 and occurrence_count == 0:
        return (
            "The tsp_id is missing from both sentences_vector and "
            "sentence_occurrences."
        )
    if database_count == 0:
        return (
            "The tsp_id is missing from sentences_vector, but OpenSearch has "
            f"{occurrence_count} sentence occurrence(s)."
        )
    if occurrence_count == 0:
        return (
            "The tsp_id has "
            f"{database_count} sentences_vector record(s), but it is missing "
            "from sentence_occurrences."
        )
    return (
        "The counts do not match: sentences_vector has "
        f"{database_count} record(s), while sentence_occurrences has "
        f"{occurrence_count} document(s)."
    )


def read_tsp_ids(csv_path: Path) -> list[int]:
    """Read, validate, and deduplicate tsp_id values from an input CSV."""

    with csv_path.open(newline="", encoding="utf-8-sig") as csv_file:
        reader = csv.DictReader(csv_file)
        if reader.fieldnames is None or "tsp_id" not in reader.fieldnames:
            raise ValueError("The input CSV must contain a tsp_id column")

        tsp_ids: list[int] = []
        seen: set[int] = set()
        for row_number, record in enumerate(reader, start=2):
            value = (record.get("tsp_id") or "").strip()
            if not value:
                continue
            try:
                tsp_id = int(value)
            except ValueError as error:
                raise ValueError(
                    f"CSV row {row_number} has an invalid tsp_id: {value!r}"
                ) from error
            if tsp_id not in seen:
                seen.add(tsp_id)
                tsp_ids.append(tsp_id)

    if not tsp_ids:
        raise ValueError("The input CSV does not contain any tsp_id values")
    return tsp_ids


def write_mismatches(
    output_path: Path,
    mismatches: Iterable[dict[str, int | str]],
) -> None:
    """Write missing and mismatched tsp_id results to a CSV file."""

    with output_path.open("w", newline="", encoding="utf-8") as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=OUTPUT_COLUMNS)
        writer.writeheader()
        writer.writerows(mismatches)


def _create_database_connection(config: Config) -> DatabaseConnection:
    """Create PostgreSQL using the same credential rules as Doc2Vec."""

    credential_arguments = (
        {"use_dynamic_credentials": False}
        if config.environment == "local"
        else {
            "use_dynamic_credentials": True,
            "dynamic_credentials_file": config.dynamic_credential_file,
        }
    )
    return DatabaseConnection(
        pg_db_user=config.pg_db_user,
        pg_db_password=config.pg_db_password,
        pg_db_host=config.pg_db_host,
        pg_db_database=config.pg_db_database,
        pg_db_port=config.pg_db_port,
        pool_size=constants.DATABASE_POOL_SIZE,
        max_overflow=constants.DATABASE_MAX_OVERFLOW,
        application_name="doc2vec_occurrence_count_validation",
        **credential_arguments,
    )


def _create_opensearch_client(config: Config) -> Any:
    """Create the same refreshable, AWS-signed client used by Doc2Vec."""

    return OpenSearchClient(
        opensearch_host=config.opensearch_host,
        opensearch_iam_access_role=config.opensearch_iam_access_role,
        aws_region=config.aws_region,
        opensearch_port=constants.OPENSEARCH_PORT,
        opensearch_service=constants.OPENSEARCH_SERVICE,
        pool_maxsize=20,
        role_session_name="doc2vecOccurrenceCountValidation",
    ).create_client()


def _arguments() -> argparse.Namespace:
    """Read the input CSV and optional output settings from the command line."""

    parser = argparse.ArgumentParser(
        description=(
            "Compare sentences_vector counts with sentence_occurrences counts "
            "for tsp_id values supplied in a CSV file."
        )
    )
    parser.add_argument("csv_file", type=Path, help="CSV containing a tsp_id column")
    parser.add_argument(
        "--output",
        type=Path,
        help=(
            "Result CSV path. Defaults to "
            "<input-name>_sentence_occurrence_mismatches.csv."
        ),
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help=f"tsp_id values checked per request (default: {DEFAULT_BATCH_SIZE})",
    )
    return parser.parse_args()


def main() -> None:
    """Load Doc2Vec resources, compare all tsp_ids, and save mismatches."""

    arguments = _arguments()
    input_path = arguments.csv_file.resolve()
    output_path = (
        arguments.output.resolve()
        if arguments.output
        else input_path.with_name(
            f"{input_path.stem}_sentence_occurrence_mismatches.csv"
        )
    )
    tsp_ids = read_tsp_ids(input_path)
    print(f"Loaded {len(tsp_ids)} unique tsp_id value(s) from {input_path}.")

    config = Config.from_environment()
    database = _create_database_connection(config)
    opensearch_client = _create_opensearch_client(config)
    session_factory = sessionmaker(
        bind=database.engine,
        autoflush=False,
        expire_on_commit=False,
    )

    try:
        validator = SentenceOccurrenceCountValidator(
            session_factory=session_factory,
            opensearch_client=opensearch_client,
            occurrence_alias=constants.SENTENCE_OCCURRENCE_ALIAS,
            batch_size=arguments.batch_size,
        )
        mismatches = validator.find_mismatches(tsp_ids)
        write_mismatches(output_path, mismatches)
    finally:
        database.engine.dispose()
        opensearch_client.close()

    matched_count = len(tsp_ids) - len(mismatches)
    print(
        f"Validation completed. Matched: {matched_count}. "
        f"Missing or mismatched: {len(mismatches)}."
    )
    print(f"Result CSV: {output_path}")


if __name__ == "__main__":
    main()
