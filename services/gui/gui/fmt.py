"""Formato de números y fechas para la interfaz: convención española en todas las vistas.

Miles con punto y decimales con coma ("22.466,90 €"), igual que los textos que redacta el
alert-engine. Las tablas reciben las cifras ya formateadas con estas funciones para que no
convivan "8.059" (miles) y "8059.87" (decimales) en la misma pantalla.
"""
import math

import pandas as pd

TZ = "Europe/Madrid"


def _is_missing(value):
    return value is None or (isinstance(value, float) and math.isnan(value)) or value is pd.NaT


def number(value, decimals=0):
    if _is_missing(value):
        return "—"
    try:
        text = f"{float(value):,.{decimals}f}"
    except (TypeError, ValueError):
        return str(value)
    return text.replace(",", "_").replace(".", ",").replace("_", ".")


def eur(value, decimals=2):
    text = number(value, decimals)
    return text if text == "—" else f"{text} €"


def integer(value):
    return number(value, 0)


def pct(value, decimals=1):
    text = number(None if _is_missing(value) else float(value) * 100, decimals)
    return text if text == "—" else f"{text} %"


def hours(value):
    if _is_missing(value):
        return "—"
    return f"{number(value, 0 if float(value).is_integer() else 1)} h"


def when(value, seconds=False):
    """Fecha y hora en horario de Madrid (dd/mm/aaaa hh:mm)."""
    if _is_missing(value) or value == "":
        return "—"
    moment = pd.to_datetime(value, utc=True, errors="coerce")
    if pd.isna(moment):
        return str(value)
    return moment.tz_convert(TZ).strftime("%d/%m/%Y %H:%M:%S" if seconds else "%d/%m/%Y %H:%M")


def yes_no(value):
    if _is_missing(value):
        return "—"
    return "Sí" if bool(value) else "No"
