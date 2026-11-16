import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from persister.config import parse_routes  # noqa: E402
from persister.documents import COLLECTIONS, InvalidEvent, parse_datetime, to_document  # noqa: E402

META = {"topic": "detections.raw", "partition": 0, "offset": 7}


def test_detection_document_uses_natural_key_and_bson_dates():
    event = {
        "detection_id": "det_abc", "typology": "integration", "account": "ES00",
        "detected_at": "2026-11-14T19:40:00.123+00:00", "evidence": {"transaction_id": "tx_1"},
    }
    doc = to_document(COLLECTIONS["detections"], event, META)
    assert doc["_id"] == "det_abc" and doc["detection_id"] == "det_abc"
    assert doc["detected_at"] == datetime(2026, 11, 14, 19, 40, 0, 123000, tzinfo=timezone.utc)
    assert doc["evidence"] == {"transaction_id": "tx_1"} and doc["_meta"] == META
    assert "_id" not in event  # el evento original no se modifica


def test_transaction_dates_are_normalised_to_utc():
    event = {"transaction_id": "tx_1", "timestamp": "2026-10-16T13:05:02+02:00", "enriched_at": "bad"}
    doc = to_document(COLLECTIONS["transactions"], event, META)
    assert doc["timestamp"] == datetime(2026, 10, 16, 11, 5, 2, tzinfo=timezone.utc)
    assert doc["enriched_at"] == "bad"  # lo no interpretable se conserva tal cual


def test_alert_and_case_specs():
    alert = to_document(COLLECTIONS["alerts"], {"alert_id": "alt_1", "occurred_at": "2026-10-01T10:00:00Z"}, META)
    assert alert["_id"] == "alt_1" and alert["occurred_at"].tzinfo == timezone.utc
    assert COLLECTIONS["alerts"].version_field is None  # registro inmutable
    case = to_document(COLLECTIONS["cases"], {"case_id": "case_1", "version": 3,
                                              "last_activity_at": "2026-10-01T10:00:00+00:00"}, META)
    assert case["_id"] == "case_1" and case["version"] == 3
    assert COLLECTIONS["cases"].version_field == "version"  # la versión más alta prevalece


def test_missing_key_is_invalid():
    with pytest.raises(InvalidEvent):
        to_document(COLLECTIONS["transactions"], {"amount": 1}, META)
    with pytest.raises(InvalidEvent):
        to_document(COLLECTIONS["transactions"], ["no", "es", "objeto"], META)


def test_parse_datetime_naive_is_utc():
    assert parse_datetime("2025-10-20T00:00:11").tzinfo == timezone.utc


def test_routes():
    assert parse_routes("a=transactions, b=detections") == {"a": "transactions", "b": "detections"}
    with pytest.raises(ValueError):
        parse_routes("a=desconocida")
    with pytest.raises(ValueError):
        parse_routes("sin_igual")
    with pytest.raises(ValueError):
        parse_routes(" , ")
