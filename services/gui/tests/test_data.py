import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from gui.config import Settings  # noqa: E402
from gui.data import DemoSource, cases_frame, demo_cases, detections_frame, parse_case, parse_detection  # noqa: E402

SAMPLE = {
    "detection_id": "det_7f3a9c21", "typology": "integration", "severity": "high",
    "account": "ES0955127736731093837369", "detected_at": "2026-10-17T14:00:00+00:00", "rule": "integration.v1",
    "evidence": {"transaction_id": "tx_0000001199", "amount": 17571.11, "nameDest": "M47", "threshold": 10000},
}


def test_parse_detection_valid_bytes():
    row = parse_detection(json.dumps(SAMPLE).encode())
    assert row["transaction_id"] == "tx_0000001199" and row["amount"] == 17571.11


def test_parse_detection_invalid():
    assert parse_detection(b"no es json") is None
    assert parse_detection(b'{"foo": 1}') is None


def test_frame_deduplicates_by_detection_id():
    row = parse_detection(SAMPLE)
    frame = detections_frame([row, row, None])
    assert len(frame) == 1 and str(frame["detected_at"].dtype).startswith("datetime64")


def test_empty_frame_has_columns():
    assert "typology" in detections_frame([]).columns


def test_demo_source_end_to_end(monkeypatch):
    root = Path(__file__).resolve().parents[3] / "samples"
    monkeypatch.setenv("SAMPLES_DIR", str(root))
    monkeypatch.setenv("GUI_DEMO", "true")
    demo = DemoSource(Settings.from_env())
    det = demo.detections()
    assert not det.empty and set(det["typology"]) <= {"structuring", "layering", "integration"}
    account = det["account"].iloc[0]
    assert not demo.account_transactions(account).empty
    assert not demo.neighbours(account).empty


def test_parse_case_and_latest_version_wins():
    old = {"case_id": "case_1", "version": 1, "priority": "medium", "risk_score": 45, "alerts": []}
    new = {"case_id": "case_1", "version": 3, "priority": "high", "risk_score": 70, "alerts": []}
    other = {"case_id": "case_2", "version": 1, "priority": "critical", "risk_score": 90, "alerts": []}
    frame = cases_frame([parse_case(json.dumps(x).encode()) for x in (old, new, other)] + [parse_case(b"x")])
    assert len(frame) == 2
    assert frame.iloc[0]["case_id"] == "case_2"  # más prioritario primero
    assert int(frame[frame["case_id"] == "case_1"].iloc[0]["version"]) == 3


def test_demo_cases_follow_scoring_rules():
    det = detections_frame([parse_detection(SAMPLE)])
    cases = demo_cases(det)
    assert len(cases) == 1
    row = cases.iloc[0]
    assert row["priority"] == "high" and row["alert_count"] == 1 and row["status"] == "open"
    assert demo_cases(detections_frame([])).empty


def test_stateful_rules_use_accumulated_amount():
    base = {"detection_id": "d1", "account": "ES1", "detected_at": "2026-10-17T14:00:00+00:00", "rule": "x",
            "severity": "medium", "evidence": {"transaction_id": "t1", "amount": 9000.0, "importe_acumulado": 27000.0}}
    structuring = parse_detection({**base, "typology": "structuring"})
    layering = parse_detection({**base, "typology": "layering"})
    integration = parse_detection({**base, "typology": "integration"})
    assert structuring["amount"] == 27000.0 and structuring["tx_amount"] == 9000.0
    assert layering["amount"] == 27000.0
    assert integration["amount"] == 9000.0
