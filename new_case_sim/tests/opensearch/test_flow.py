import json
from dataclasses import replace
from unittest.mock import Mock

import pytest
from confluent_kafka import KafkaError, KafkaException

from case_similarity_completed.opensearch.contracts import SkippedKafkaEvent
from case_similarity_completed.opensearch.db_store.case_similarity_db_store import (
    SAVE_CURRENT_TAH_VALUES,
    CaseSimilarityDBStore,
)
from case_similarity_completed.opensearch.errors import KafkaPublishError, QueueSendError
from case_similarity_completed.opensearch.handlers.case_similarity_handler import CaseSimilarityHandler
from case_similarity_completed.opensearch.kafka_processor import KafkaProcessor
from case_similarity_completed.opensearch.sqs_processor import SqsProcessor
from tests.opensearch.fakes import (
    AwsSqsFake,
    CaseSimilarityDBStoreFake,
    DependenciesFake,
    HandlerFake,
    KafkaEventDBStoreFake,
    KafkaMessageFake,
    KafkaProducerFake,
    LoggerFake,
    ResultFake,
    SessionFactoryFake,
    SessionFake,
)


def test_one_live_message_runs_the_complete_case_similarity_flow(service_config):
    message = {"tsp_id": 10, "MessageId": "case-local", "ReceiptHandle": "receipt-local"}
    database_store = CaseSimilarityDBStoreFake()
    kafka_event_store = KafkaEventDBStoreFake()
    kafka_producer = KafkaProducerFake()
    kafka_processor = KafkaProcessor(service_config, kafka_producer, kafka_event_store, LoggerFake())
    aws_sqs = AwsSqsFake([message])
    handler = CaseSimilarityHandler(service_config, database_store, kafka_processor, aws_sqs, LoggerFake())
    processor = SqsProcessor(DependenciesFake(aws_sqs, handler, LoggerFake()))

    processor._process_case_similarity_message(message)
    kafka_payload = json.loads(kafka_producer.published[0][2])

    assert {
        "refreshed_applications": database_store.refreshed,
        "next_message": aws_sqs.sent[0]["message_body"],
        "deleted_messages": aws_sqs.deleted,
        "kafka_key": kafka_producer.published[0][1],
        "kafka_payload": kafka_payload,
        "saved_delivery_count": len(kafka_event_store.deliveries),
    } == {
        "refreshed_applications": [(100, "Asylee")],
        "next_message": {"source": "P2", "tsp_id": "10", "sent_by": "case-similarity"},
        "deleted_messages": [message],
        "kafka_key": "ABC123",
        "kafka_payload": {
            "is_tah": True,
            "application_url": "https://ui.example/case/100",
            "primary_a_number": "900001",
            "analysis_group": "Asylee",
        },
        "saved_delivery_count": 1,
    }


def test_failed_message_is_not_deleted():
    message = {"tsp_id": 10, "ReceiptHandle": "receipt-local"}
    aws_sqs = AwsSqsFake([message])
    logger = LoggerFake()
    processor = SqsProcessor(DependenciesFake(aws_sqs, HandlerFake(failure=True), logger))

    processor._process_case_similarity_message(message)

    assert aws_sqs.deleted == []
    assert logger.generic_message is None


def test_historical_flow_saves_current_tah_without_publishing(service_config):
    config = replace(service_config, send_tah_kafka_events=False)
    logger = LoggerFake()
    document_session = SessionFake(
        ResultFake([{"tsp_id": 10, "application_id": 100, "a_number": 900001, "analysis_group": "Asylee"}])
    )
    summary_session = SessionFake(ResultFake(
        [
            {"application_id": 100, "similar_case_count": 1, "tah_case_count": 1},
            {"application_id": 200, "similar_case_count": 0, "tah_case_count": 0},
        ],
        scalar=2,
    ))
    store = CaseSimilarityDBStore(SessionFactoryFake([document_session, summary_session]), logger)
    producer = KafkaProducerFake()
    kafka_processor = KafkaProcessor(config, producer, KafkaEventDBStoreFake(), logger)
    handler = CaseSimilarityHandler(config, store, kafka_processor, AwsSqsFake(), logger)

    result = handler.process_case_similarity(10)

    assert summary_session.executions[-1] == (
        SAVE_CURRENT_TAH_VALUES,
        {"source_application_id": 100, "application_ids": [100, 200]},
    )
    assert (summary_session.commits, result["kafka_event_count"], producer.published) == (1, 0, [])
    tah_logs = [message for _, message in logger.messages if "tsp.titan_case_ta_hit" in message]
    assert tah_logs == ["Saving current TAH values to tsp.titan_case_ta_hit.", "Saved 2 row(s) to tsp.titan_case_ta_hit."]


def test_live_kafka_flow_handles_no_changes_and_missing_producer(service_config):
    logger = LoggerFake()
    no_change_processor = KafkaProcessor(
        service_config,
        KafkaProducerFake(),
        KafkaEventDBStoreFake(
            events=[],
            skipped_events=[
                SkippedKafkaEvent(100, "ABC123", "UNCHANGED_TAH_VALUE", True, True),
                SkippedKafkaEvent(200, None, "MISSING_GDR_RECEIPT", False, None),
            ],
        ),
        logger,
    )

    assert no_change_processor.publish_changed_tah_events([100]) == 0
    assert any("already matches" in message for level, message in logger.messages if level == "info")
    assert any("GDR receipt" in message for level, message in logger.messages if level == "warning")

    with pytest.raises(KafkaPublishError, match="producer is unavailable"):
        KafkaProcessor(service_config, None, KafkaEventDBStoreFake(), LoggerFake()).publish_changed_tah_events([100])


@pytest.mark.parametrize(
    ("producer_values", "expected_detail"),
    [
        ({"produce_error": BufferError("producer queue is full")}, "Producer queue is full"),
        (
            {"produce_error": KafkaException(KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED, "secret 900001"))},
            "error=TOPIC_AUTHORIZATION_FAILED, code=29",
        ),
        ({"produce_error": KafkaException("secret 900001")}, "KafkaException without a Kafka error code"),
        ({"delivery_error": KafkaError(KafkaError._MSG_TIMED_OUT)}, "error=_MSG_TIMED_OUT"),
        ({"pending_message_count": 1}, "Kafka flush left 1 message"),
        ({"acknowledge": False}, "Kafka did not return a delivery acknowledgement"),
    ],
)
def test_kafka_delivery_failure_does_not_save_a_lookup_row(service_config, producer_values, expected_detail):
    event_store = KafkaEventDBStoreFake()
    processor = KafkaProcessor(service_config, KafkaProducerFake(**producer_values), event_store, LoggerFake())

    with pytest.raises(KafkaPublishError, match=expected_detail) as failure:
        processor._publish_tah_event(event_store.events[0])

    assert "900001" not in str(failure.value)
    assert event_store.deliveries == []


def test_kafka_uses_current_time_when_broker_timestamp_is_missing():
    timestamp = KafkaProcessor._get_kafka_delivery_timestamp(KafkaMessageFake(0))

    assert timestamp.endswith("+00:00")


def test_handler_keeps_source_message_when_next_queue_send_fails(service_config):
    handler = CaseSimilarityHandler(
        service_config,
        CaseSimilarityDBStoreFake(),
        KafkaProcessor(service_config, KafkaProducerFake(), KafkaEventDBStoreFake(), LoggerFake()),
        AwsSqsFake(send_result=False),
        LoggerFake(),
    )

    with pytest.raises(QueueSendError):
        handler._send_case_similarity_result_to_next_queue(10)


def test_sqs_processor_reports_missing_id_and_delete_failure():
    missing_id_message = {"MessageId": "missing-id-local", "ReceiptHandle": "missing-local"}
    valid_message = {"tsp_id": "10", "MessageId": "case-local", "ReceiptHandle": "receipt-local"}
    aws_sqs = AwsSqsFake([missing_id_message, valid_message], delete_result=False)
    handler = HandlerFake()
    logger = LoggerFake()
    processor = SqsProcessor(DependenciesFake(aws_sqs, handler, logger))

    processor._process_case_similarity_message(missing_id_message)
    processor._process_case_similarity_message(valid_message)
    errors = [message for level, message in logger.messages if level == "error"]

    assert {
        "processed_tsp_ids": handler.calls,
        "delete_attempts": aws_sqs.deleted,
        "error_count": len(errors),
        "generic_message": logger.generic_message,
    } == {
        "processed_tsp_ids": ["10"],
        "delete_attempts": [valid_message],
        "error_count": 2,
            "generic_message": None,
    }


def test_sqs_run_keeps_listening(monkeypatch):
    message = {"tsp_id": 10, "MessageId": "case-local", "ReceiptHandle": "receipt-local"}
    aws_sqs = AwsSqsFake()
    aws_sqs.listen_sqs_message = Mock(side_effect=[[message], KeyboardInterrupt])
    processor = SqsProcessor(DependenciesFake(aws_sqs, HandlerFake(failure=True), LoggerFake()))

    with pytest.raises(KeyboardInterrupt):
        processor.run()

    assert (aws_sqs.listen_sqs_message.call_count, aws_sqs.deleted) == (2, [])
