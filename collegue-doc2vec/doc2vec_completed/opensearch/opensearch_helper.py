import threading
import time

from opensearchpy import OpenSearch, OpenSearchException, TransportError, helpers

from doc2vec_completed.opensearch import constants
from doc2vec_completed.opensearch.contracts import CatalogDocument, OpenSearchDocument
from doc2vec_completed.opensearch.errors import PermanentDataError
from doc2vec_completed.opensearch.retry import safe_error_summary
from ta_utils.logger.CustomLogger import CustomLogger

RETRYABLE_STATUS_CODES = {408, 424, 425, 429, 500, 502, 503, 504}
TITAN_TOKEN_LIMIT_MESSAGE = "too many input tokens"


class OpenSearchHelper:
    """Provide shared bulk, retry, cooldown, validation, and refresh operations."""

    def __init__(
        self,
        client: OpenSearch,
        custom_logger: CustomLogger,
    ) -> None:
        self.client = client
        self.logger = custom_logger
        self.cooldown_lock = threading.Lock()
        self.embedding_cooldown_until = 0.0

    def find_existing_document_ids(
        self,
        alias: str,
        document_ids: list[str],
    ) -> set[str]:
        """Return requested document IDs that already exist in one alias.

        Input: alias="sentence_semantic_catalog_asylee",
        document_ids=["A", "B"], where only A exists.
        Output: {"A"}
        """

        existing: set[str] = set()
        unique_ids = list(dict.fromkeys(document_ids))
        if not unique_ids:
            return existing

        for offset in range(0, len(unique_ids), constants.OPENSEARCH_BATCH_SIZE):
            batch = unique_ids[offset : offset + constants.OPENSEARCH_BATCH_SIZE]
            try:
                response = self.client.mget(
                    index=alias,
                    body={"ids": batch},
                    params={"_source": "false"},
                )
            except TransportError as error:
                if self._is_retryable(error):
                    raise
                raise PermanentDataError(
                    f"OpenSearch lookup in alias {alias} was rejected: "
                    f"{safe_error_summary(error)}"
                ) from error

            for document in response["docs"]:
                if document.get("found"):
                    existing.add(str(document["_id"]))
        return existing

    def load_documents_by_ids(
        self,
        alias: str,
        document_ids: list[str],
        source_fields: list[str],
    ) -> dict[str, dict]:
        """Load document sources by ID with real-time OpenSearch reads.

        Input: alias="sentence_semantic_catalog_asylee", IDs ["A", "B"].
        Output: a mapping containing the source for each document that exists.

        A real-time mget can read a catalog document immediately after the
        embedding pipeline finishes, without waiting for an index refresh.
        """

        documents: dict[str, dict] = {}
        unique_ids = list(dict.fromkeys(document_ids))
        for offset in range(0, len(unique_ids), constants.OPENSEARCH_BATCH_SIZE):
            batch = unique_ids[offset : offset + constants.OPENSEARCH_BATCH_SIZE]
            if not batch:
                continue
            try:
                response = self.client.mget(
                    index=alias,
                    body={"ids": batch},
                    params={"_source_includes": ",".join(source_fields)},
                )
            except TransportError as error:
                if self._is_retryable(error):
                    raise
                raise PermanentDataError(
                    f"OpenSearch lookup in alias {alias} was rejected: "
                    f"{safe_error_summary(error)}"
                ) from error

            for document in response.get("docs", []):
                if document.get("found") and isinstance(document.get("_source"), dict):
                    documents[str(document["_id"])] = document["_source"]
        return documents

    def search(self, alias: str, body: dict) -> dict:
        """Run one OpenSearch query and keep permanent errors concise.

        Input: an alias and a tracer k-NN request body.
        Output: the OpenSearch response returned by the selected alias.
        """

        try:
            return self.client.search(index=alias, body=body)
        except TransportError as error:
            if self._is_retryable(error):
                raise
            raise PermanentDataError(
                f"OpenSearch search in alias {alias} was rejected: "
                f"{safe_error_summary(error)}"
            ) from error

    def update_documents(
        self,
        alias: str,
        documents: list[OpenSearchDocument],
    ) -> int:
        """Bulk-update existing documents without replacing other fields.

        Input: catalog documents containing IDs and classification fields.
        Output: the number of updates accepted by OpenSearch.
        """

        if not documents:
            return 0

        pending_documents = documents
        maximum_attempts = constants.OPENSEARCH_BULK_RETRY_COUNT + 1
        for attempt in range(1, maximum_attempts + 1):
            actions = [
                {
                    "_op_type": "update",
                    "_index": alias,
                    "_id": str(document["_id"]),
                    "doc": {
                        key: value
                        for key, value in document.items()
                        if key != "_id"
                    },
                }
                for document in pending_documents
            ]
            try:
                _, failures = helpers.bulk(
                    self.client,
                    actions,
                    chunk_size=constants.OPENSEARCH_BATCH_SIZE,
                    raise_on_error=False,
                    raise_on_exception=True,
                )
            except TransportError as error:
                if not self._is_retryable(error):
                    raise PermanentDataError(
                        f"OpenSearch bulk update to {alias} was rejected: "
                        f"{safe_error_summary(error)}"
                    ) from error
                self._prepare_bulk_retry(
                    alias,
                    attempt,
                    maximum_attempts,
                    len(pending_documents),
                    needs_embedding=False,
                )
                continue

            if not failures:
                return len(documents)
            pending_documents = self._retryable_documents(failures, pending_documents)
            self._prepare_bulk_retry(
                alias,
                attempt,
                maximum_attempts,
                len(pending_documents),
                needs_embedding=False,
            )

        raise OpenSearchException(
            f"OpenSearch bulk update to {alias} failed after {maximum_attempts} attempts"
        )

    def index_documents(
        self,
        alias: str,
        documents: list[OpenSearchDocument],
        needs_embedding: bool,
    ) -> int:
        """Write one document batch and optionally run the embedding pipeline.

        Input: alias="sentence_semantic_catalog_asylee", documents=[30 records],
        needs_embedding=True
        Output: 30 after every document is accepted.

        Documents with saved vectors bypass the default pipeline so Bedrock
        does not create and charge for the same vectors again.
        """

        indexed_count, _ = self._index_documents(alias, documents, needs_embedding)
        return indexed_count

    def index_sentence_catalog_with_embedding(
        self, alias: str, documents: list[CatalogDocument],
    ) -> tuple[int, set[str]]:
        """Return the indexed count and IDs rejected by the Titan input token limit."""

        return self._index_documents(
            alias, documents, needs_embedding=True, skip_input_token_limit=True,
        )

    def _index_documents(
        self,
        alias: str,
        documents: list[OpenSearchDocument],
        needs_embedding: bool,
        *,
        skip_input_token_limit: bool = False,
    ) -> tuple[int, set[str]]:
        """Write each item, retry temporary failures, and report any allowed skips."""

        token_limit_skipped_ids: set[str] = set()
        if not documents:
            return 0, token_limit_skipped_ids

        bulk_arguments = {
            "chunk_size": constants.OPENSEARCH_BATCH_SIZE,
            "raise_on_error": False,
            "raise_on_exception": True,
        }
        if not needs_embedding:
            bulk_arguments["pipeline"] = "_none"

        pending_documents = documents
        maximum_attempts = constants.OPENSEARCH_BULK_RETRY_COUNT + 1

        for attempt in range(1, maximum_attempts + 1):
            if needs_embedding:
                self._wait_for_embedding_cooldown()

            actions = [
                {
                    "_op_type": "index",
                    "_index": alias,
                    "_id": str(document["_id"]),
                    "_source": {
                        key: value
                        for key, value in document.items()
                        if key != "_id"
                    },
                }
                for document in pending_documents
            ]

            try:
                _, failures = helpers.bulk(
                    self.client,
                    actions,
                    **bulk_arguments,
                )
            except TransportError as error:
                if not self._is_retryable(error):
                    raise PermanentDataError(
                        f"OpenSearch bulk write to {alias} was rejected: "
                        f"{safe_error_summary(error)}"
                    ) from error
                self._prepare_bulk_retry(
                    alias,
                    attempt,
                    maximum_attempts,
                    len(pending_documents),
                    needs_embedding,
                )
                continue

            if not failures:
                if attempt > 1:
                    self.logger.info(
                        f"OpenSearch bulk write to {alias} succeeded on attempt "
                        f"{attempt}."
                    )
                return len(documents) - len(token_limit_skipped_ids), token_limit_skipped_ids

            # Retry only temporary failures. Accepted items and over-limit
            # inputs do not need another Bedrock request.
            pending_documents = self._retryable_documents(
                failures,
                pending_documents,
                token_limit_skipped_ids if skip_input_token_limit else None,
            )
            if not pending_documents:
                return len(documents) - len(token_limit_skipped_ids), token_limit_skipped_ids
            self._prepare_bulk_retry(
                alias,
                attempt,
                maximum_attempts,
                len(pending_documents),
                needs_embedding,
            )

        raise OpenSearchException(
            f"OpenSearch bulk write to {alias} failed after {maximum_attempts} "
            "attempts"
        )

    def validate_vector(self, vector: list[float]) -> None:
        """Validate a saved vector against the configured dimension.

        Input: vector=[512 float values]

        Raises:
            PermanentDataError: If the vector length differs from 512.
        """

        if len(vector) != constants.VECTOR_DIMENSION:
            raise PermanentDataError(
                f"embedding has {len(vector)} values; expected "
                f"{constants.VECTOR_DIMENSION}"
            )

    def refresh_aliases(self, aliases: list[str]) -> None:
        """Refresh supplied aliases once after their bulk writes finish.

        Input: aliases=["sentence_semantic_catalog_asylee", "sentence_occurrences"]

        One final refresh makes all supplied aliases searchable before the next
        service receives its SQS message.
        """

        if not aliases:
            return
        self.client.indices.refresh(index=",".join(aliases))
        self.logger.info(f"OpenSearch refresh completed for {len(aliases)} alias(es).")

    def _retryable_documents(
        self,
        failures: list,
        documents: list[OpenSearchDocument],
        token_limit_skipped_ids: set[str] | None = None,
    ) -> list[OpenSearchDocument]:
        """Return failed documents when every failure can be retried.

        Input: document A succeeds and document B returns status 503.
        Output: [document B]

        Only the sentence catalog opts into collecting token-limit failures.
        Other permanent failures raise immediately.
        """

        failed_ids = set()
        submitted_ids = {str(document["_id"]) for document in documents}
        for failure in failures:
            operation = next(iter(failure.values()))
            status = int(operation.get("status", 0))
            document_id = operation.get("_id")
            error_details = operation.get("error")
            if document_id is None or str(document_id) not in submitted_ids:
                raise PermanentDataError("OpenSearch reported a bulk failure without a matching document ID.")
            if (
                token_limit_skipped_ids is not None
                and self._is_input_token_limit_error(status, error_details)
            ):
                token_limit_skipped_ids.add(str(document_id))
                continue
            if status not in RETRYABLE_STATUS_CODES:
                error_type = (
                    error_details.get("type", "unknown")
                    if isinstance(error_details, dict)
                    else type(error_details).__name__
                )
                raise PermanentDataError(
                    "OpenSearch permanently rejected a document. "
                    f"status_code={status}, error_type={error_type}."
                )
            failed_ids.add(str(document_id))
        return [
            document for document in documents if str(document["_id"]) in failed_ids
        ]

    @staticmethod
    def _is_input_token_limit_error(status: int, error: object) -> bool:
        """Recognize Titan's HTTP 400 input-token rejection for one bulk item."""

        if status == 400:
            return OpenSearchHelper._has_error_message(error, TITAN_TOKEN_LIMIT_MESSAGE)
        if status == 424 or 500 <= status < 600:
            # OpenSearch may wrap the underlying Bedrock response in an ingest error.
            return OpenSearchHelper._has_error_message(error, f"400 bad request: {TITAN_TOKEN_LIMIT_MESSAGE}")
        return False

    @staticmethod
    def _has_error_message(error: object, expected: str) -> bool:
        """Look for a case-insensitive phrase in the bulk item's error details."""

        if isinstance(error, dict):
            return any(
                OpenSearchHelper._has_error_message(error.get(field), expected)
                for field in ("reason", "message", "Message", "caused_by", "root_cause", "error", "Error")
            )
        if isinstance(error, list):
            return any(OpenSearchHelper._has_error_message(cause, expected) for cause in error)
        return isinstance(error, str) and expected in error.casefold()

    def _start_embedding_cooldown(self) -> None:
        """Start a shared pause after the embedding service throttles a write."""

        with self.cooldown_lock:
            self.embedding_cooldown_until = max(
                self.embedding_cooldown_until,
                time.monotonic() + constants.RETRY_SECONDS,
            )

    def _prepare_bulk_retry(
        self,
        alias: str,
        attempt: int,
        maximum_attempts: int,
        failed_document_count: int,
        needs_embedding: bool,
    ) -> None:
        """Pause before retrying only the documents that failed a bulk write.

        Input: attempt=1, maximum_attempts=16, failed_document_count=2
        Output: waits five seconds before the second request. Attempt 16 raises
        an error because all configured requests have been used.
        """

        if attempt >= maximum_attempts:
            raise OpenSearchException(
                f"OpenSearch bulk write to {alias} failed after "
                f"{maximum_attempts} attempts for {failed_document_count} "
                "document(s)"
            )

        self.logger.warning(
            f"OpenSearch bulk write to {alias} attempt {attempt} temporarily "
            f"failed for {failed_document_count} document(s); retrying in "
            f"{constants.RETRY_SECONDS} seconds."
        )
        if needs_embedding:
            self._start_embedding_cooldown()
            return
        time.sleep(constants.RETRY_SECONDS)

    def _wait_for_embedding_cooldown(self) -> None:
        """Wait until the shared embedding-service pause expires."""

        while True:
            with self.cooldown_lock:
                remaining = self.embedding_cooldown_until - time.monotonic()
            if remaining <= 0:
                return
            self.logger.debug(
                f"Waiting {remaining:.1f} second(s) before the next OpenSearch "
                "embedding write because an earlier request was throttled."
            )
            time.sleep(remaining)

    @staticmethod
    def _is_retryable(error: TransportError) -> bool:
        """Return whether a transport error is safe to retry.

        Input: TransportError with status_code=503
        Output: True
        """

        status = getattr(error, "status_code", None)
        if status in {None, "N/A"}:
            return True
        try:
            return int(status) in RETRYABLE_STATUS_CODES
        except (TypeError, ValueError):
            return False

