"""Regla de integracion: pago de importe elevado a un comercio.

La fase de integracion devuelve los fondos a la economia legal mediante pagos a
negocios reales o pantalla. La senal es doble: el destino es un comercio y el
importe se sale del rango habitual de ese tipo de operacion.

El caracter de comercio del destino no se deduce del identificador de cuenta
(desde la europeizacion del dataset las cuentas son IBAN y no lo revelan), sino
del enriquecimiento: el enricher adjunta una ficha `merchant` cuando la
contrapartida esta dada de alta como comercio, y `null` en caso contrario.

Esta regla no mantiene estado: se resuelve con la transaccion en curso.
"""

NOMBRE = "integration"
VERSION = "integration.v2"


class Regla:
    nombre = NOMBRE
    version = VERSION

    def __init__(self, settings):
        self.settings = settings

    def evaluar(self, evento):
        """Devuelve la deteccion si el evento cumple la regla, o None si no."""
        if not self.settings.integration_enabled:
            return None

        enriquecimiento = evento.get("enrichment") or {}
        comercio = enriquecimiento.get("merchant")
        if not comercio:
            return None

        try:
            importe = float(evento.get("amount"))
        except (TypeError, ValueError):
            return None

        if importe <= self.settings.integration_amount_threshold:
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
                "threshold": self.settings.integration_amount_threshold,
            },
        }

    def resumen(self, evidencia):
        """Linea de registro especifica de esta regla."""
        return "importe=%.2f destino=%s" % (evidencia["amount"], evidencia["nameDest"])

    def purgar(self):
        """Sin estado que purgar."""
        return 0
