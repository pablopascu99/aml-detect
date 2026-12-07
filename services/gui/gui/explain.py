"""Explicabilidad: catálogo de reglas, justificación de cada detección y modelo de puntuación.

Todo lo que se afirma aquí sale de la evidencia que guarda el detector (umbrales incluidos)
o de las constantes del alert-engine, replicadas abajo para la página de reglas y el modo
demo. Si se cambian en services/alert-engine/alert_engine/{scoring,cases}.py hay que
cambiarlas también aquí.
"""
from . import fmt

# ---------------------------------------------------------------- etiquetas
TYPOLOGY_LABEL = {"structuring": "Fraccionamiento", "layering": "Estratificación", "integration": "Integración"}
STAGE_LABEL = {"placement": "Colocación", "layering": "Estratificación", "integration": "Integración"}
STAGES = {"structuring": "placement", "layering": "layering", "integration": "integration"}
STAGE_ORDER = ("placement", "layering", "integration")
SEVERITY_LABEL = {"high": "Alta", "medium": "Media", "low": "Baja"}
PRIORITY_LABEL = {"critical": "Crítica", "high": "Alta", "medium": "Media", "low": "Baja"}
STATUS_LABEL = {"open": "Abierto", "escalated": "Escalado", "closed": "Cerrado"}
PRIORITY_RANK = {"critical": 3, "high": 2, "medium": 1, "low": 0}

# ------------------------------------------------- modelo de puntuación (alert-engine)
SEVERITY_BASE = {"high": 60, "medium": 45, "low": 30}
HIGH_RISK_COUNTRY_WEIGHT = 20
PRIORITY_THRESHOLDS = (("critical", 85), ("high", 60), ("medium", 40))
EXTRA_TYPOLOGY_WEIGHT = 15
EXTRA_ALERT_WEIGHT = 5
EXTRA_ALERT_CAP = 15
CASE_WINDOW_DAYS = 30

# ------------------------------------------------------------ catálogo de reglas
RULES = {
    "structuring.v1": {
        "typology": "structuring",
        "severity": "medium",
        "with_state": True,
        "what": "Reparto de una cantidad relevante en varias transferencias, cada una por debajo del "
                "umbral de referencia, de modo que ninguna lo supera por sí sola.",
        "conditions": [
            "La operación es una transferencia SEPA_CT.",
            "Cada transferencia es inferior al umbral (10.000 €).",
            "En una ventana deslizante de 48 h por cuenta de origen hay al menos 2 transferencias.",
            "El importe acumulado en la ventana alcanza el mínimo (10.000 €).",
            "Tras notificar una cuenta no se vuelve a notificar durante 168 h (enfriamiento).",
        ],
        "why": "Lo sospechoso no es una operación sino el conjunto: por eso la regla recuerda lo que la "
               "cuenta ha hecho en la ventana y alerta sobre la cuenta.",
        "limits": "La ventana se mide en tiempo del evento; en reproducción acelerada abarca más tráfico "
                  "del real y genera más detecciones.",
    },
    "layering.v1": {
        "typology": "layering",
        "severity": "medium",
        "with_state": True,
        "what": "Dispersión de fondos: una cuenta reparte en pocos días varias transferencias materiales "
                "entre destinos distintos, la huella que deja la estratificación en el emisor.",
        "conditions": [
            "La operación es una transferencia SEPA_CT.",
            "Cada transferencia es de al menos 1.000 € (suelo de materialidad).",
            "En una ventana deslizante de 72 h hay al menos 3 transferencias.",
            "Esas transferencias van a al menos 3 destinos distintos.",
            "Tras notificar una cuenta no se vuelve a notificar durante 168 h (enfriamiento).",
        ],
        "why": "El suelo de 1.000 € descarta la actividad menuda, que también reparte importes entre "
               "muchos destinos en una cuenta corriente ordinaria.",
        "limits": "El dataset no contiene cadenas A→B→C de varios saltos, así que la regla mide la "
                  "dispersión en el origen y no el recorrido completo del dinero.",
    },
    "integration.v2": {
        "typology": "integration",
        "severity": "high",
        "with_state": False,
        "what": "Pago de importe elevado a un comercio: la vía por la que los fondos vuelven a la "
                "economía legal.",
        "conditions": [
            "El destino es un comercio (el enriquecimiento adjunta su ficha `merchant`).",
            "El importe supera el umbral (10.000 €).",
        ],
        "why": "Sin estado: se resuelve con la transacción en curso. Es la regla de mayor gravedad "
               "porque es la más precisa de las tres.",
        "limits": "No valora el historial del cliente con ese comercio.",
    },
}


def rule_info(rule):
    return RULES.get(rule, {"typology": None, "severity": None, "what": "Regla sin ficha en el catálogo.",
                            "conditions": [], "why": "", "limits": ""})


# -------------------------------------------------------- explicación de una detección
def _check(criterion, observed, required, ok):
    return {"Criterio": criterion, "Observado": observed, "Requisito": required, "Cumple": "Sí" if ok else "No"}


def explain_detection(typology, evidence, operations=None):
    """Criterios de la regla contrastados con lo observado.

    Devuelve (frase, filas). `operations` es el DataFrame de las operaciones de la ventana,
    si se dispone de él, para verificar condiciones operación a operación.
    """
    ev = evidence or {}
    rows = []
    if typology == "structuring":
        threshold = ev.get("threshold", 10000)
        minimum = ev.get("minimo_acumulado", 10000)
        min_transfers = ev.get("transferencias_minimas", 2)
        n, total = ev.get("transferencias"), ev.get("importe_acumulado")
        max_amount = operations["amount"].max() if operations is not None and not operations.empty else None
        rows = [
            _check("Tipo de operación", ev.get("tipo_operacion", "SEPA_CT"), "SEPA_CT", True),
            _check("Importe de cada transferencia", f"máximo {fmt.eur(max_amount)}" if max_amount is not None
                   else "todas por debajo (por construcción)", f"< {fmt.eur(threshold)}",
                   max_amount is None or max_amount < threshold),
            _check(f"Transferencias en {fmt.hours(ev.get('ventana_horas'))}", fmt.integer(n),
                   f"≥ {fmt.integer(min_transfers)}", (n or 0) >= min_transfers),
            _check("Importe acumulado", fmt.eur(total), f"≥ {fmt.eur(minimum)}", (total or 0) >= minimum),
        ]
        sentence = (f"{fmt.integer(n)} transferencias, todas por debajo de {fmt.eur(threshold)}, suman "
                    f"{fmt.eur(total)} en {fmt.hours(ev.get('ventana_horas'))}: el conjunto alcanza el mínimo "
                    f"de {fmt.eur(minimum)} sin que ninguna operación lo supere por sí sola.")
    elif typology == "layering":
        floor = ev.get("suelo_importe", 1000)
        min_transfers = ev.get("transferencias_minimas", 3)
        min_dest = ev.get("destinos_minimos", 3)
        n, dest = ev.get("transferencias"), ev.get("destinos_distintos")
        min_amount = operations["amount"].min() if operations is not None and not operations.empty else None
        rows = [
            _check("Tipo de operación", ev.get("tipo_operacion", "SEPA_CT"), "SEPA_CT", True),
            _check("Importe de cada transferencia", f"mínimo {fmt.eur(min_amount)}" if min_amount is not None
                   else "todas por encima (por construcción)", f"≥ {fmt.eur(floor)}",
                   min_amount is None or min_amount >= floor),
            _check(f"Transferencias en {fmt.hours(ev.get('ventana_horas'))}", fmt.integer(n),
                   f"≥ {fmt.integer(min_transfers)}", (n or 0) >= min_transfers),
            _check("Destinos distintos", fmt.integer(dest), f"≥ {fmt.integer(min_dest)}", (dest or 0) >= min_dest),
        ]
        sentence = (f"{fmt.integer(n)} transferencias de al menos {fmt.eur(floor)} repartidas entre "
                    f"{fmt.integer(dest)} destinos distintos en {fmt.hours(ev.get('ventana_horas'))}, por "
                    f"{fmt.eur(ev.get('importe_acumulado'))} en total.")
    elif typology == "integration":
        threshold = ev.get("threshold", 10000)
        amount = ev.get("amount")
        rows = [
            _check("Destino", f"comercio · {ev.get('merchant_category') or 'categoría desconocida'} · riesgo "
                   f"{ev.get('merchant_risk_level') or 'desconocido'}", "comercio", True),
            _check("Importe", fmt.eur(amount), f"> {fmt.eur(threshold)}", (amount or 0) > threshold),
        ]
        sentence = (f"Pago de {fmt.eur(amount)} al comercio {ev.get('nameDest') or ''} "
                    f"({ev.get('merchant_category') or 'categoría desconocida'}), por encima del umbral de "
                    f"{fmt.eur(threshold)}.")
    else:
        sentence = "Tipología sin explicación específica."
    return sentence, rows


# ------------------------------------------------------- alertas y casos (modo demo)
def priority_for(score):
    for name, threshold in PRIORITY_THRESHOLDS:
        if score >= threshold:
            return name
    return "low"


def priority_reason(score):
    name = priority_for(score)
    if name == "low":
        return f"{score} puntos, por debajo de {PRIORITY_THRESHOLDS[-1][1]}: prioridad baja."
    threshold = dict(PRIORITY_THRESHOLDS)[name]
    return f"{score} puntos, igual o superior a {threshold}: prioridad {PRIORITY_LABEL[name].lower()}."


def alert_factors(severity, rule, context):
    factors = [{"factor": "rule_severity", "weight": SEVERITY_BASE.get(severity, 45),
                "detail": f"Regla {rule} con gravedad {SEVERITY_LABEL.get(severity, severity).lower()}"}]
    if (context or {}).get("counterparty_is_high_risk"):
        factors.append({"factor": "high_risk_third_country", "weight": HIGH_RISK_COUNTRY_WEIGHT,
                        "detail": f"Contraparte en tercer país de alto riesgo ({context.get('counterparty_country')})"})
    return factors


FACTOR_LABEL = {
    "rule_severity": "Gravedad de la regla",
    "high_risk_third_country": "Tercer país de alto riesgo",
    "max_alert_score": "Alerta más grave",
    "extra_typologies": "Tipologías adicionales",
    "extra_alerts": "Alertas adicionales",
    "cap": "Límite de 100",
}


def case_breakdown(alerts):
    """Mismos componentes que CaseBook._score_breakdown del alert-engine."""
    top = max(alerts, key=lambda a: a["risk_score"])
    typologies = {a["typology"] for a in alerts}
    items = [{"component": "max_alert_score", "points": top["risk_score"],
              "detail": f"Puntuación de la alerta más grave ({top['typology']}, {top['alert_id']})"}]
    if len(typologies) > 1:
        items.append({"component": "extra_typologies", "points": EXTRA_TYPOLOGY_WEIGHT * (len(typologies) - 1),
                      "detail": f"{len(typologies) - 1} tipología(s) adicional(es) × {EXTRA_TYPOLOGY_WEIGHT}"})
    if len(alerts) > 1:
        items.append({"component": "extra_alerts",
                      "points": min(EXTRA_ALERT_CAP, EXTRA_ALERT_WEIGHT * (len(alerts) - 1)),
                      "detail": f"{len(alerts) - 1} alerta(s) adicional(es) × {EXTRA_ALERT_WEIGHT}, "
                                f"máximo {EXTRA_ALERT_CAP}"})
    total = sum(i["points"] for i in items)
    if total > 100:
        items.append({"component": "cap", "points": 100 - total, "detail": "Límite de 100 puntos"})
    return items
