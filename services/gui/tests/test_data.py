import json
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from gui import explain, fmt  # noqa: E402
from gui.config import Settings  # noqa: E402
from gui.data import (  # noqa: E402
    DemoSource, alerts_frame, cases_frame, demo_cases, detections_frame, load_labels, parse_case, parse_detection,
)

SAMPLES = Path(__file__).resolve().parents[3] / "samples"
SAMPLE = {
    "detection_id": "det_7f3a9c21", "typology": "integration", "severity": "high",
    "account": "ES0955127736731093837369", "detected_at": "2026-10-17T14:00:00+00:00", "rule": "integration.v2",
    "evidence": {"transaction_id": "tx_0000001199", "amount": 17571.11, "nameDest": "M47", "threshold": 10000},
}


def demo(monkeypatch):
    monkeypatch.setenv("SAMPLES_DIR", str(SAMPLES))
    monkeypatch.setenv("GUI_DEMO", "true")
    return DemoSource(Settings.from_env())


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


def test_empty_frames_have_columns():
    assert "typology" in detections_frame([]).columns
    assert "priority_reason" in alerts_frame([]).columns
    assert "score_breakdown" in cases_frame([]).columns


def test_stateful_rules_use_accumulated_amount():
    base = {"detection_id": "d1", "account": "ES1", "detected_at": "2026-10-17T14:00:00+00:00", "rule": "x",
            "severity": "medium", "evidence": {"transaction_id": "t1", "amount": 9000.0, "importe_acumulado": 27000.0}}
    assert parse_detection({**base, "typology": "structuring"})["amount"] == 27000.0
    assert parse_detection({**base, "typology": "layering"})["amount"] == 27000.0
    assert parse_detection({**base, "typology": "integration"})["amount"] == 9000.0


def test_parse_case_and_latest_version_wins():
    old = {"case_id": "case_1", "version": 1, "priority": "medium", "risk_score": 45, "alerts": []}
    new = {"case_id": "case_1", "version": 3, "priority": "high", "risk_score": 70, "alerts": []}
    other = {"case_id": "case_2", "version": 1, "priority": "critical", "risk_score": 90, "alerts": []}
    frame = cases_frame([parse_case(json.dumps(x).encode()) for x in (old, new, other)] + [parse_case(b"x")])
    assert len(frame) == 2
    assert frame.iloc[0]["case_id"] == "case_2"  # más prioritario primero
    assert int(frame[frame["case_id"] == "case_1"].iloc[0]["version"]) == 3


def test_spanish_number_format():
    assert fmt.eur(22466.9) == "22.466,90 €"
    assert fmt.eur(1234567.891, 0) == "1.234.568 €"
    assert fmt.integer(42045) == "42.045"
    assert fmt.pct(0.786) == "78,6 %"
    assert fmt.eur(None) == "—" and fmt.eur(float("nan")) == "—"
    assert fmt.when("2026-12-07T12:32:59+00:00") == "07/12/2026 13:32"  # hora de Madrid


def test_explain_structuring_checks_against_thresholds():
    evidence = {"transferencias": 6, "importe_acumulado": 10392.52, "ventana_horas": 48, "threshold": 10000,
                "minimo_acumulado": 10000, "transferencias_minimas": 2}
    ops = pd.DataFrame({"amount": [8200.75, 500.0, 1691.77]})
    sentence, rows = explain.explain_detection("structuring", evidence, ops)
    assert "10.392,52 €" in sentence and "48 h" in sentence
    assert all(r["Cumple"] == "Sí" for r in rows)
    assert rows[1]["Observado"] == "máximo 8.200,75 €"


def test_explain_layering_flags_unmet_condition():
    evidence = {"transferencias": 3, "destinos_distintos": 2, "destinos_minimos": 3, "suelo_importe": 1000,
                "ventana_horas": 72, "importe_acumulado": 8000}
    _, rows = explain.explain_detection("layering", evidence)
    assert [r["Cumple"] for r in rows if r["Criterio"] == "Destinos distintos"] == ["No"]


def test_case_breakdown_matches_alert_engine_rules():
    alerts = [{"alert_id": "a1", "typology": "structuring", "risk_score": 45},
              {"alert_id": "a2", "typology": "layering", "risk_score": 45},
              {"alert_id": "a3", "typology": "integration", "risk_score": 80}]
    items = explain.case_breakdown(alerts)
    assert [i["points"] for i in items] == [80, 30, 10, -20]  # 120 recortado a 100
    assert sum(i["points"] for i in items) == 100
    assert explain.priority_reason(65) == "65 puntos, igual o superior a 60: prioridad alta."


def test_demo_source_end_to_end(monkeypatch):
    source = demo(monkeypatch)
    det = source.detections()
    assert not det.empty and set(det["typology"]) <= {"structuring", "layering", "integration"}
    alerts = source.alerts()
    assert len(alerts) == len(det) and alerts["case_id"].notna().all()
    cases = source.cases()
    assert set(alerts["case_id"]) == set(cases["case_id"])
    assert all(sum(i["points"] for i in c["score_breakdown"]) == c["risk_score"] for c in cases.to_dict("records"))
    windowed = alerts[alerts["typology"] == "structuring"].iloc[0]
    ops = source.operations(windowed["evidence"]["operaciones"])
    assert len(ops) == windowed["evidence"]["transferencias"]
    account = det["account"].iloc[0]
    assert not source.account_transactions(account).empty
    assert not source.neighbours(account).empty


def test_demo_cases_empty():
    assert demo_cases(alerts_frame([])).empty


def test_labels_join_origin_account():
    labels = load_labels(SAMPLES)
    assert {"transaction_id", "nameOrig", "laundering", "typology"} <= set(labels.columns)
    assert labels["laundering"].sum() > 0 and labels["transaction_id"].is_unique
