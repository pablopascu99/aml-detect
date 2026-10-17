"""Regla integration.v1

Detecta la fase de integracion del blanqueo: transferencias de importe elevado
dirigidas a cuentas de comercio.

El umbral por defecto (10.000) se corresponde con el umbral de declaracion
obligatoria de AUSTRAC y con el limite al uso de efectivo del Reglamento (UE)
2024/1624. La justificacion empirica esta en notebooks/validacion_integration.ipynb
"""

NOMBRE = "integration"
VERSION = "integration.v1"


def evaluar(evento, settings):
    """Evalua una transaccion contra la regla.

    Devuelve un diccionario con la evidencia si la regla se activa, o None.
    """
    if not settings.integration_enabled:
        return None

    destino = str(evento.get("nameDest") or "")
    try:
        importe = float(evento.get("amount"))
    except (TypeError, ValueError):
        return None

    if not destino.startswith(settings.merchant_prefix):
        return None
    if importe <= settings.integration_amount_threshold:
        return None

    return {
        "typology": NOMBRE,
        "severity": "high",
        "rule": VERSION,
        "evidence": {
            "transaction_id": evento.get("transaction_id"),
            "amount": importe,
            "nameDest": destino,
            "threshold": settings.integration_amount_threshold,
        },
    }
