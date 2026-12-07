"""Regla de fraccionamiento: reparto de una cantidad declarable en transferencias menores.

El fraccionamiento consiste en dividir un importe que habria obligado a declarar
en varias transferencias, cada una por debajo del umbral, de modo que ninguna
active la obligacion por si sola. El patron no reside en la transaccion sino en
el conjunto, de manera que esta regla necesita recordar lo que la cuenta ha hecho
antes.

Dos decisiones de diseno la separan de la regla de integracion:

1. Mantiene estado. Cada cuenta de origen conserva una cola con sus
   transferencias candidatas recientes, de la que se descartan las que quedan
   fuera de la ventana temporal. El estado crece con el numero de cuentas
   activas y no con el volumen de transacciones procesadas.

2. Alerta sobre la cuenta, no sobre la transaccion. La operacion que cierra el
   patron no es mas sospechosa que las anteriores: lo sospechoso es el conjunto.
   Tras notificar una cuenta se aplica un periodo de enfriamiento durante el cual
   no se vuelve a notificar, aunque la condicion siga cumpliendose.

La ventana se calcula sobre el tiempo del evento y no sobre el reloj del
servicio, de modo que el resultado no depende de la velocidad de reproduccion.
Para que sea correcto, las operaciones de una misma cuenta deben llegar
ordenadas, lo que garantiza el particionado por `nameOrig`.
"""
from collections import deque
from datetime import timedelta

from .comun import importe_de, instante_de


NOMBRE = "structuring"
VERSION = "structuring.v1"


class Regla:
    nombre = NOMBRE
    version = VERSION

    def __init__(self, settings):
        self.settings = settings
        self.ventana = timedelta(hours=settings.structuring_window_hours)
        self.enfriamiento = timedelta(hours=settings.structuring_cooldown_hours)
        # cuenta -> deque[(instante, importe, transaction_id)] de transferencias dentro de la ventana
        self.colas = {}
        # cuenta -> instante de la ultima deteccion emitida
        self.ultima_deteccion = {}
        self.ultimo_instante = None

    # ------------------------------------------------------------------ estado

    def _registrar(self, cuenta, instante, importe, transaccion):
        cola = self.colas.get(cuenta)
        if cola is None:
            cola = deque()
            self.colas[cuenta] = cola
        cola.append((instante, importe, transaccion))
        limite = instante - self.ventana
        while cola and cola[0][0] < limite:
            cola.popleft()
        return cola

    def purgar(self):
        """Elimina el estado de las cuentas que ya no pueden disparar la regla.

        Una cuenta cuya ultima operacion quedo fuera de la ventana no puede
        contribuir a ninguna deteccion futura hasta que vuelva a operar, momento
        en el que su cola se recrea. Se conserva la marca de la ultima deteccion
        mientras el enfriamiento siga vigente.
        """
        if self.ultimo_instante is None:
            return 0

        corte = self.ultimo_instante - self.ventana
        vacias = [c for c, cola in self.colas.items() if not cola or cola[-1][0] < corte]
        for cuenta in vacias:
            del self.colas[cuenta]

        corte_enfriamiento = self.ultimo_instante - self.enfriamiento
        caducadas = [c for c, m in self.ultima_deteccion.items() if m < corte_enfriamiento]
        for cuenta in caducadas:
            del self.ultima_deteccion[cuenta]

        return len(vacias) + len(caducadas)

    @property
    def cuentas_en_memoria(self):
        return len(self.colas)

    # ------------------------------------------------------------- evaluacion

    def evaluar(self, evento):
        """Devuelve la deteccion si el evento cierra un patron, o None si no."""
        settings = self.settings
        if not settings.structuring_enabled:
            return None
        if evento.get("type") != settings.structuring_transfer_type:
            return None

        importe = importe_de(evento)
        if importe is None or importe >= settings.structuring_threshold:
            return None

        instante = instante_de(evento)
        if instante is None:
            return None
        self.ultimo_instante = instante

        cuenta = str(evento.get("nameOrig") or "")
        if not cuenta:
            return None

        cola = self._registrar(cuenta, instante, importe, evento.get("transaction_id"))
        if len(cola) < settings.structuring_min_transfers:
            return None

        acumulado = sum(valor for _, valor, _ in cola)
        if acumulado < settings.structuring_min_total:
            return None

        anterior = self.ultima_deteccion.get(cuenta)
        if anterior is not None and instante - anterior <= self.enfriamiento:
            return None
        self.ultima_deteccion[cuenta] = instante

        return {
            "typology": NOMBRE,
            "severity": "medium",
            "rule": VERSION,
            "evidence": {
                "transaction_id": evento.get("transaction_id"),
                "amount": round(importe, 2),
                "importe_acumulado": round(acumulado, 2),
                "transferencias": len(cola),
                "ventana_horas": settings.structuring_window_hours,
                "primera_operacion": cola[0][0].isoformat(),
                "ultima_operacion": instante.isoformat(),
                "threshold": settings.structuring_threshold,
                "minimo_acumulado": settings.structuring_min_total,
                "transferencias_minimas": settings.structuring_min_transfers,
                "tipo_operacion": settings.structuring_transfer_type,
                # Operaciones de la ventana que componen el patron, en orden: permiten
                # justificar la deteccion transaccion a transaccion.
                "operaciones": [t for _, _, t in cola],
            },
        }

    def resumen(self, evidencia):
        """Linea de registro especifica de esta regla."""
        return "transferencias=%d acumulado=%.2f en %gh" % (
            evidencia["transferencias"],
            evidencia["importe_acumulado"],
            evidencia["ventana_horas"],
        )
