"""Redaccion del fundamento de una alerta y de un caso, en lenguaje de analista.

El texto se genera con plantillas a partir de la evidencia, de modo que cada
afirmacion es trazable a un dato del evento. No se infiere nada que la evidencia
no contenga.
"""
from .scoring import STAGE_LABELS, STAGE_ORDER


def money(value):
    try:
        text = f"{float(value):,.2f}"
    except (TypeError, ValueError):
        return "importe desconocido"
    return text.replace(",", "_").replace(".", ",").replace("_", ".") + " €"


def _hours(value):
    try:
        return f"{float(value):g} h"
    except (TypeError, ValueError):
        return "la ventana"


def describe_alert(alert):
    """Una frase que explica por que se ha generado la alerta."""
    ev = alert.get("evidence") or {}
    typology = alert.get("typology")
    if typology == "structuring":
        return (
            f"Fraccionamiento: {ev.get('transferencias')} transferencias por debajo de "
            f"{money(ev.get('threshold'))} que suman {money(ev.get('importe_acumulado'))} en "
            f"{_hours(ev.get('ventana_horas'))}, eludiendo el umbral de declaración."
        )
    if typology == "layering":
        return (
            f"Estratificación: {ev.get('transferencias')} transferencias de al menos "
            f"{money(ev.get('suelo_importe'))} repartidas entre {ev.get('destinos_distintos')} destinos "
            f"distintos en {_hours(ev.get('ventana_horas'))}, por {money(ev.get('importe_acumulado'))}."
        )
    if typology == "integration":
        categoria = ev.get("merchant_category") or "categoría desconocida"
        nivel = ev.get("merchant_risk_level") or "desconocido"
        return (
            f"Integración: pago de {money(ev.get('amount'))} al comercio {ev.get('nameDest')} "
            f"({categoria}, riesgo {nivel}), por encima del umbral de {money(ev.get('threshold'))}."
        )
    return f"Detección {typology} de la regla {alert.get('rule')} por {money(alert.get('amount'))}."


def _join(items):
    items = list(items)
    if len(items) <= 1:
        return "".join(items)
    return ", ".join(items[:-1]) + " y " + items[-1]


def case_summary(case):
    stages = [STAGE_LABELS[s] for s in STAGE_ORDER if s in case["aml_stages"]]
    return f"{_join(stages).capitalize()} en la cuenta {case['account']} ({case['alert_count']} alertas)"


def case_rationale(case):
    """Fundamento del caso: parrafos ordenados de lo general a lo particular."""
    paragraphs = [
        f"La cuenta {case['account']} acumula {case['alert_count']} "
        f"{'alerta' if case['alert_count'] == 1 else 'alertas'} entre {case['first_activity_at'][:10]} "
        f"y {case['last_activity_at'][:10]}, por un importe señalado de {money(case['amount_flagged'])}."
    ]
    stages = [s for s in STAGE_ORDER if s in case["aml_stages"]]
    if len(stages) == len(STAGE_ORDER):
        paragraphs.append(
            "Las alertas cubren las tres fases del ciclo de blanqueo (colocación, estratificación e "
            "integración): el patrón es el de un ciclo completo y no el de operaciones aisladas."
        )
    elif len(stages) > 1:
        paragraphs.append(
            f"Las alertas cubren las fases de {_join(STAGE_LABELS[s] for s in stages)} del ciclo de "
            "blanqueo. La coincidencia de tipologías distintas sobre la misma cuenta refuerza la hipótesis "
            "de una actividad coordinada."
        )
    for entry in case["alerts"]:
        paragraphs.append(f"{entry['occurred_at'][:16].replace('T', ' ')} UTC — {entry['description']}")
    high_risk = [f for f in case["risk_factors"] if f["factor"] == "high_risk_third_country"]
    if high_risk:
        paragraphs.append(
            "Factor agravante: " + "; ".join(sorted({f["detail"] for f in high_risk})) +
            ". La operativa con terceros países de alto riesgo exige diligencia reforzada."
        )
    return paragraphs


def recommended_action(case):
    if case["priority"] == "critical":
        return ("Escalar al responsable de cumplimiento y valorar la comunicación de operación "
                "sospechosa a la UIF.")
    if case["status"] == "escalated":
        return "Revisión prioritaria: contrastar el origen de los fondos y la relación con las contrapartes."
    return "Revisión ordinaria por el analista: verificar si la operativa encaja con el perfil del cliente."
