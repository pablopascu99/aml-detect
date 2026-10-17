"""Registro de reglas de deteccion.

Para anadir una tipologia nueva basta con crear el modulo correspondiente,
exponer una funcion `evaluar(evento, settings)` y registrarlo en REGLAS.
"""

from . import integration

REGLAS = [integration]
