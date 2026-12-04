from types import SimpleNamespace

import pytest
from opensearchpy.exceptions import RequestError

from similarity_completed.opensearch.errors import PermanentDataError
from similarity_completed.opensearch.handlers.sentence_similarity_handler import SentenceSimilarityHandler
from tests.opensearch.fakes import LoggerFake, SessionSequence, SqsFake, opensearch_mock, session_mock


def test_eligible_sentence_searches_catalog_and_expands_occurrences(service_config, sentence_row):
    opensearch, router = opensearch_mock(sentence_row.sentence_key)
    sessions = SessionSequence([session_mock(rows=[sentence_row]), session_mock(execute_value=1)])
    handler = SentenceSimilarityHandler(
        service_config, sessions, opensearch, SqsFake(), LoggerFake()
    )

    result = handler.process_document_sentences(10)

    bm25_query = next(
        call.kwargs["body"]["query"]["bool"]["must"][0]["match"]["sentenceContent"]["query"]
        for call in opensearch.search.call_args_list
        if call.kwargs["index"] == "catalog-asylee" and "bool" in call.kwargs["body"]["query"]
    )
    assert bm25_query == "The applicant traveled to the city."
    assert (result["saved_relationship_count"], router.semantic_search_count) == (1, 1)


def test_bm25_clause_limit_keeps_titan_matches_and_completes_document(service_config, sentence_row):
    opensearch, router = opensearch_mock(sentence_row.sentence_key)
    sqs = SqsFake()
    logger = LoggerFake()
    bm25_attempts = 0

    def search(**request):
        nonlocal bm25_attempts
        if request["index"] == "catalog-asylee" and "bool" in request["body"]["query"]:
            bm25_attempts += 1
            raise RequestError(
                400,
                "search_phase_execution_exception",
                {
                    "error": {
                        "type": "search_phase_execution_exception",
                        "failed_shards": [{"reason": {"type": "too_many_clauses"}}],
                    }
                },
            )
        return router.search(**request)

    opensearch.search.side_effect = search
    sessions = SessionSequence([session_mock(rows=[sentence_row]), session_mock(execute_value=1)])
    handler = SentenceSimilarityHandler(service_config, sessions, opensearch, sqs, logger)

    result = handler.process_document_sentences(10)

    assert (bm25_attempts, result["saved_relationship_count"], len(sqs.sent)) == (1, 1, 1)
    assert any(level == "warning" and "clause limit for global_id=100" in message for level, message in logger.messages)


def test_titan_and_sklearn_matches_use_the_better_distance(service_config):
    opensearch, _ = opensearch_mock("a" * 64)
    logger = LoggerFake()
    handler = SentenceSimilarityHandler(
        service_config, SessionSequence([]), opensearch, SqsFake(), logger
    )

    merged_distances, sklearn_selected_scores = (
        handler._merge_sentence_key_distances(
            {"shared": 0.24},
            {"shared": 0.10, "bm25-only": 0.35},
        )
    )
    handler._log_sklearn_selected_occurrences(
        39205,
        [
            {"global_id": 50001, "sentence_key": "shared"},
            {"global_id": 50002, "sentence_key": "bm25-only"},
        ],
        sklearn_selected_scores,
    )

    assert merged_distances == {"shared": 0.10, "bm25-only": 0.35}
    assert any(
        "target global_id=50001" in message
        and "target global_id=50002" in logger.messages[index + 1][1]
        for index, (_, message) in enumerate(logger.messages[:-1])
    )


def test_document_without_eligible_sentences_continues_to_next_queue(service_config):
    opensearch, _ = opensearch_mock("a" * 64)
    sqs = SqsFake()
    handler = SentenceSimilarityHandler(
        service_config,
        SessionSequence([session_mock(scalar_value=0), session_mock(rows=[])]),
        opensearch,
        sqs,
        LoggerFake(),
    )

    result = handler.process_document_sentences(10)

    assert result["processed_count"] == 0
    assert len(sqs.sent) == 1


@pytest.mark.parametrize("has_other_sentence", [True, False])
def test_missing_source_catalog_entry_skips_sentence_and_completes_document(
    service_config, sentence_row, has_other_sentence
):
    skipped_key = "b" * 64
    skipped_sentence = SimpleNamespace(
        global_id=101, sentence_key=skipped_key, tsp=sentence_row.tsp, word_count=9000,
        is_non_matcher=False, is_tracer=False, is_form_language=False,
    )
    opensearch, router = opensearch_mock(sentence_row.sentence_key, missing_catalog_keys=[skipped_key])
    rows = [sentence_row, skipped_sentence] if has_other_sentence else [skipped_sentence]
    sqs = SqsFake()
    logger = LoggerFake()
    handler = SentenceSimilarityHandler(
        service_config, SessionSequence([session_mock(rows=rows), session_mock(execute_value=1)]),
        opensearch, sqs, logger,
    )

    result = handler.process_document_sentences(10)

    assert (result["processed_count"], result["saved_relationship_count"]) == (has_other_sentence, has_other_sentence)
    assert router.semantic_search_count == int(has_other_sentence) and len(sqs.sent) == 1
    assert any(
        level == "warning" and "global_id=101." in message and "missing from catalog-asylee" in message
        for level, message in logger.messages
    )
    catalog_lookups = [
        call.kwargs["body"]["query"]["ids"]["values"]
        for call in opensearch.search.call_args_list
        if "ids" in call.kwargs["body"]["query"]
    ]
    assert len(catalog_lookups) == 1


def test_missing_document_occurrences_stops_processing_after_one_check(service_config):
    opensearch, _ = opensearch_mock("a" * 64, occurrence_count=0)
    sqs = SqsFake()
    handler = SentenceSimilarityHandler(
        service_config, SessionSequence([]), opensearch, sqs, LoggerFake()
    )

    with pytest.raises(PermanentDataError, match="No sentence occurrences found for tsp_id=10"):
        handler.process_document_sentences(10)

    opensearch.count.assert_called_once()
    assert not sqs.sent


def test_sentence_query_loads_classification_fields_without_filtering_rows(
    service_config, sentence_row
):
    load_session = session_mock(rows=[sentence_row])
    opensearch, _ = opensearch_mock("a" * 64)
    handler = SentenceSimilarityHandler(
        service_config,
        SessionSequence([load_session]),
        opensearch,
        SqsFake(),
        LoggerFake(),
    )

    records = handler.sentence_vector_db_store.load_document_sentence_batch(10, 0)
    sql = str(load_session.scalars.call_args.args[0])

    assert records == [sentence_row]
    assert "word_count" in sql and "is_non_matcher" in sql and "sentence_content" not in sql


def test_source_sentences_are_filtered_once_before_worker_processing(service_config):
    logger = LoggerFake()
    opensearch, _ = opensearch_mock("a" * 64)
    handler = SentenceSimilarityHandler(
        service_config, SessionSequence([]), opensearch, SqsFake(), logger
    )
    sentence_records = [
        SimpleNamespace(
            word_count=5,
            is_non_matcher=False,
            is_tracer=False,
            is_form_language=False,
        ),
        SimpleNamespace(
            word_count=2,
            is_non_matcher=False,
            is_tracer=False,
            is_form_language=False,
        ),
        SimpleNamespace(
            word_count=8,
            is_non_matcher=True,
            is_tracer=False,
            is_form_language=True,
        ),
    ]

    eligible_records = handler._select_eligible_source_sentences(sentence_records)

    assert eligible_records == sentence_records[:1]
    assert "Short sentences: 1. Classification skips: 1" in logger.messages[-1][1]
