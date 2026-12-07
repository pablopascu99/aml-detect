import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from alert_engine.cases import CaseBook  # noqa: E402
from alert_engine.narrative import money  # noqa: E402
from alert_engine.scoring import InvalidDetection, alert_id_for, build_alert  # noqa: E402

NOW = "2026-11-15T10:00:00.000+00:00"
ACCOUNT = "ES0000000000000000000001"


def detection(typology, ts, n=1, severity="medium", high_risk=False, **evidence):
    base = {
        "structuring": {"transferencias": 3, "threshold": 10000, "importe_acumulado": 12500.0, "ventana_horas": 48},
        "layering": {"transferencias": 4, "suelo_importe": 1000, "destinos_distintos": 4,
                     "importe_acumulado": 30000.0, "ventana_horas": 72},
        "integration": {"amount": 42000.0, "nameDest": "AT00", "merchant_category": "Property Investment",
                        "merchant_risk_level": "medium", "threshold": 10000},
    }[typology]
    return {
        "detection_id": f"det_{typology}_{n}", "account": ACCOUNT, "typology": typology,
        "severity": severity, "rule": f"{typology}.v1", "detected_at": NOW,
        "evidence": {"transaction_id": f"tx_{n}", **base, **evidence},
        "context": {"transaction_timestamp": ts, "counterparty_is_high_risk": high_risk,
                    "counterparty_country": "VE" if high_risk else "ES"},
    }


def test_alert_scoring_and_priority():
    alert = build_alert(detection("integration", "2026-10-01T10:00:00+02:00", severity="high"), NOW)
    assert alert["alert_id"] == alert_id_for("det_integration_1")
    assert alert["aml_stage"] == "integration" and alert["risk_score"] == 60 and alert["priority"] == "high"
    assert alert["occurred_at"] == "2026-10-01T08:00:00+00:00"  # tiempo del evento normalizado a UTC
    agravada = build_alert(detection("structuring", "2026-10-01T10:00:00Z", high_risk=True), NOW)
    assert agravada["risk_score"] == 65 and agravada["amount"] == 12500.0
    assert any(f["factor"] == "high_risk_third_country" for f in agravada["risk_factors"])


def test_invalid_detection():
    with pytest.raises(InvalidDetection):
        build_alert({"typology": "layering"}, NOW)


def test_correlation_builds_escalated_case_with_rationale():
    book = CaseBook(window_days=30)
    first = build_alert(detection("structuring", "2026-10-01T10:00:00Z"), NOW)
    case = book.correlate(first, NOW)
    assert case["version"] == 1 and case["status"] == "open" and case["priority"] == "medium"
    assert first["case_id"] == case["case_id"]

    second = build_alert(detection("layering", "2026-10-03T10:00:00Z", n=2), NOW)
    case = book.correlate(second, NOW)
    assert case["version"] == 2 and case["alert_count"] == 2
    assert case["typologies"] == ["layering", "structuring"]
    assert case["aml_stages"] == ["placement", "layering"]
    assert case["status"] == "escalated" and case["risk_score"] == 45 + 15 + 5
    assert case["amount_flagged"] == 42500.0
    assert any("colocación y estratificación" in p for p in case["rationale"])

    third = build_alert(detection("integration", "2026-10-05T10:00:00Z", n=3, severity="high"), NOW)
    case = book.correlate(third, NOW)
    assert case["priority"] == "critical"  # ciclo completo
    assert any("tres fases" in p for p in case["rationale"])
    assert "UIF" in case["recommended_action"]


def test_duplicate_detection_is_ignored():
    book = CaseBook(window_days=30)
    d = detection("layering", "2026-10-01T10:00:00Z")
    assert book.correlate(build_alert(d, NOW), NOW) is not None
    assert book.correlate(build_alert(d, NOW), NOW) is None


def test_window_opens_a_new_case_and_restore_keeps_latest():
    book = CaseBook(window_days=30)
    first = book.correlate(build_alert(detection("layering", "2026-08-01T10:00:00Z"), NOW), NOW)
    later = book.correlate(build_alert(detection("layering", "2026-10-01T10:00:00Z", n=2), NOW), NOW)
    assert later["case_id"] != first["case_id"] and later["version"] == 1

    restored = CaseBook(window_days=30)
    restored.restore(first)
    restored.restore(later)
    restored.restore(first)  # orden de llegada distinto: gana el caso mas reciente
    assert restored.by_account[ACCOUNT]["case_id"] == later["case_id"]
    again = build_alert(detection("layering", "2026-10-01T10:00:00Z", n=2), NOW)
    assert restored.correlate(again, NOW) is None  # la alerta ya estaba en el caso recuperado


def test_money_format():
    assert money(10392.5) == "10.392,50 €"


def test_scores_are_explained():
    alert = build_alert(detection("structuring", "2026-10-01T10:00:00Z", high_risk=True), NOW)
    assert alert["priority_reason"] == "65 puntos, igual o superior a 60: prioridad alta."
    book = CaseBook(window_days=30)
    case = book.correlate(build_alert(detection("structuring", "2026-10-01T10:00:00Z"), NOW), NOW)
    assert [i["component"] for i in case["score_breakdown"]] == ["max_alert_score"]
    assert "Abierto" in case["status_reason"]
    case = book.correlate(build_alert(detection("layering", "2026-10-02T10:00:00Z", n=2), NOW), NOW)
    assert sum(i["points"] for i in case["score_breakdown"]) == case["risk_score"] == 65
    assert "Escalado" in case["status_reason"]
    case = book.correlate(build_alert(detection("integration", "2026-10-03T10:00:00Z", n=3, severity="high"), NOW), NOW)
    assert case["risk_score"] == 60 + 30 + 10 and "tres fases" in case["priority_reason"]
    for n in range(4, 8):
        case = book.correlate(build_alert(detection("layering", "2026-10-04T10:00:00Z", n=n), NOW), NOW)
    assert case["risk_score"] == 100 and case["score_breakdown"][-1]["component"] == "cap"
