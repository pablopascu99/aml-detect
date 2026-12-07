"""Conversion de una deteccion en alerta: fase del blanqueo, factores de riesgo y prioridad.

La puntuacion (0-100) se construye solo con elementos que tienen respaldo:

- La gravedad que la propia regla asigna a la deteccion, que refleja su fiabilidad
  medida (ver services/detector/README.md).
- La contraparte en un tercer pais de alto riesgo, factor que el AMLR obliga a
  tratar con diligencia reforzada con independencia de lo que digan los datos.

Se descartan deliberadamente otros indicadores disponibles en el enriquecimiento
(customer_risk_score, operativa transfronteriza, contraparte fuera de la UE) porque
en este conjunto no separan el blanqueo de la operativa normal; el analisis esta en
services/alert-engine/README.md. La senal que si discrimina es la correlacion de
varias tipologias sobre una misma cuenta, y se valora a nivel de caso (cases.py).
"""
import hashlib
from datetime import datetime, timezone


# Fase del ciclo de blanqueo a la que pertenece cada tipologia
STAGES = {"structuring": "placement", "layering": "layering", "integration": "integration"}
STAGE_ORDER = ("placement", "layering", "integration")
STAGE_LABELS = {"placement": "colocación", "layering": "estratificación", "integration": "integración"}

SEVERITY_BASE = {"high": 60, "medium": 45, "low": 30}
SEVERITY_LABELS = {"high": "alta", "medium": "media", "low": "baja"}
HIGH_RISK_COUNTRY_WEIGHT = 20

# Umbrales de prioridad, de mayor a menor
PRIORITY_THRESHOLDS = (("critical", 85), ("high", 60), ("medium", 40))
PRIORITY_RANK = {"low": 0, "medium": 1, "high": 2, "critical": 3}
PRIORITY_LABELS = {"critical": "crítica", "high": "alta", "medium": "media", "low": "baja"}


class InvalidDetection(ValueError):
    """La deteccion no tiene los campos minimos para generar una alerta."""


def priority_for(score):
    for name, threshold in PRIORITY_THRESHOLDS:
        if score >= threshold:
            return name
    return "low"


def priority_reason(score):
    """Frase que justifica la prioridad a partir de la puntuacion y los umbrales."""
    name = priority_for(score)
    if name == "low":
        return f"{score} puntos, por debajo de {PRIORITY_THRESHOLDS[-1][1]}: prioridad baja."
    threshold = dict(PRIORITY_THRESHOLDS)[name]
    return f"{score} puntos, igual o superior a {threshold}: prioridad {PRIORITY_LABELS[name]}."


def alert_id_for(detection_id):
    """Determinista: reprocesar una deteccion produce la misma alerta."""
    return "alt_" + hashlib.sha256(str(detection_id).encode("utf-8")).hexdigest()[:12]


def to_utc_iso(value):
    """Normaliza una fecha ISO-8601 a UTC; None si no es interpretable."""
    if not value:
        return None
    try:
        moment = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).isoformat()


def flagged_amount(evidence):
    """Importe que la alerta pone en cuestion: el acumulado de la ventana si existe."""
    value = evidence.get("importe_acumulado", evidence.get("amount"))
    try:
        return round(float(value), 2)
    except (TypeError, ValueError):
        return 0.0


def risk_factors(detection):
    """Factores de riesgo de la alerta, cada uno con su peso y una explicacion."""
    severity = detection.get("severity") or "medium"
    factors = [{
        "factor": "rule_severity",
        "weight": SEVERITY_BASE.get(severity, SEVERITY_BASE["medium"]),
        "detail": f"Regla {detection.get('rule')} con gravedad {SEVERITY_LABELS.get(severity, severity)}",
    }]
    context = detection.get("context") or {}
    if context.get("counterparty_is_high_risk"):
        factors.append({
            "factor": "high_risk_third_country",
            "weight": HIGH_RISK_COUNTRY_WEIGHT,
            "detail": f"Contraparte en tercer país de alto riesgo ({context.get('counterparty_country')})",
        })
    return factors


def build_alert(detection, created_at):
    """Alerta (sin case_id, que asigna la correlacion) a partir de una deteccion detection.v1."""
    for field in ("detection_id", "account", "typology"):
        if not detection.get(field):
            raise InvalidDetection(f"missing {field}")
    evidence = detection.get("evidence") or {}
    context = detection.get("context") or {}
    occurred_at = (
        to_utc_iso(context.get("transaction_timestamp"))
        or to_utc_iso(evidence.get("ultima_operacion"))
        or to_utc_iso(detection.get("detected_at"))
        or created_at
    )
    factors = risk_factors(detection)
    score = min(100, sum(f["weight"] for f in factors))
    typology = detection["typology"]
    return {
        "alert_id": alert_id_for(detection["detection_id"]),
        "detection_id": detection["detection_id"],
        "account": detection["account"],
        "typology": typology,
        "aml_stage": STAGES.get(typology, "unknown"),
        "rule": detection.get("rule"),
        "severity": detection.get("severity"),
        "risk_score": score,
        "priority": priority_for(score),
        "priority_reason": priority_reason(score),
        "risk_factors": factors,
        "amount": flagged_amount(evidence),
        "transaction_id": evidence.get("transaction_id"),
        "occurred_at": occurred_at,
        "detected_at": detection.get("detected_at"),
        "created_at": created_at,
        "evidence": evidence,
        "context": context,
    }
