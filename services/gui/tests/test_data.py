import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from gui.config import Settings  # noqa: E402
from gui.data import DemoSource, detections_frame, parse_detection  # noqa: E402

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
