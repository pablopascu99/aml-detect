"""Regla de integracion: pago de importe elevado a un comercio.

La fase de integracion devuelve los fondos a la economia legal mediante pagos a
negocios reales o pantalla. La senal es doble: el destino es un comercio y el
importe se sale del rango habitual de ese tipo de operacion.

El caracter de comercio del destino no se deduce del identificador de cuenta
(desde la europeizacion del dataset las cuentas son IBAN y no lo revelan), sino
del enriquecimiento: el enricher adjunta una ficha `merchant` cuando la
contrapartida esta dada de alta como comercio, y `null` en caso contrario.
"""

NOMBRE = "integration"
VERSION = "integration.v2"


def evaluar(evento, settings):
    """Devuelve la deteccion si el evento cumple la regla, o None si no."""
    if not settings.integration_enabled:
        return None

    enriquecimiento = evento.get("enrichment") or {}
    comercio = enriquecimiento.get("merchant")
    if not comercio:
        return None

    try:
        importe = float(evento.get("amount"))
    except (TypeError, ValueError):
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
            "nameDest": evento.get("nameDest"),
            "merchant_category": comercio.get("category"),
            "merchant_risk_level": comercio.get("risk_level"),
            "threshold": settings.integration_amount_threshold,
        },
    }
