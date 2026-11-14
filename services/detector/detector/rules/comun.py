"""Utilidades compartidas por las reglas que mantienen estado.

Las reglas de fraccionamiento y estratificacion calculan sus ventanas sobre el
tiempo del evento y no sobre el reloj del servicio. La diferencia importa porque
el inyector admite reproduccion acelerada: con el reloj del servidor, una ventana
de 48 horas del conjunto de datos transcurriria en segundos reales y no llegaria
a cerrarse nunca.
"""
from datetime import datetime, timezone


def instante_de(evento):
    """Marca temporal del evento, normalizada a UTC.

    Devuelve None si el campo falta o no se puede interpretar, de modo que la
    regla que lo invoque descarte el evento en lugar de fallar.
    """
    valor = evento.get("timestamp")
    if not valor:
        return None
    try:
        momento = datetime.fromisoformat(str(valor).replace("Z", "+00:00"))
    except ValueError:
        return None
    if momento.tzinfo is None:
        momento = momento.replace(tzinfo=timezone.utc)
    return momento.astimezone(timezone.utc)


def importe_de(evento):
    """Importe del evento como numero, o None si no es interpretable."""
    try:
        return float(evento.get("amount"))
    except (TypeError, ValueError):
        return None
