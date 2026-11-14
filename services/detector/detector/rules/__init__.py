"""Registro de reglas de deteccion.

Cada tipologia es un modulo de este paquete que expone una clase `Regla` con:

    __init__(self, settings)   recibe la configuracion y prepara su estado
    evaluar(self, evento)      devuelve la deteccion o None
    resumen(self, evidencia)   linea de registro legible para esa tipologia
    purgar(self)               libera el estado que ya no puede disparar

Las reglas se instancian una sola vez al arrancar el detector, de modo que las
que necesitan memoria (como el fraccionamiento y la estratificacion) la conservan
entre eventos. Las que no la necesitan simplemente no la usan.

Para anadir una tipologia nueva basta con crear el modulo y registrarlo en
MODULOS, sin tocar el resto del servicio.

El orden de la lista es el orden de evaluacion. Las tres reglas son
independientes entre si y una misma transaccion puede activar mas de una, de modo
que el orden no altera el resultado.
"""

from . import integration, layering, structuring

MODULOS = [integration, structuring, layering]


def crear_reglas(settings):
    """Instancia todas las reglas con la configuracion del servicio."""
    return [modulo.Regla(settings) for modulo in MODULOS]
