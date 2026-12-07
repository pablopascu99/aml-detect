"""Regla de estratificacion: dispersion de fondos entre varios destinos.

La estratificacion persigue romper el rastro del dinero interponiendo saltos
entre el origen ilicito y el destino final. La forma canonica del patron es la
cadena (A transfiere a B, B transfiere a C), pero el conjunto de datos no la
contiene: las cuentas receptoras de las operaciones etiquetadas como
estratificacion vuelven a emitir, y sus emisiones estan etiquetadas como
normales, de modo que el generador no construye el segundo salto. Perseguir la
cadena sobre estos datos no habria medido nada.

La regla se formula por tanto sobre la traza que si queda del patron en el lado
del emisor: la dispersion. Una cuenta que reparte en pocos dias un numero
elevado de transferencias materiales entre destinos distintos presenta la
morfologia de un reparto deliberado, y esa morfologia es observable con una sola
pasada sobre el flujo.

La mecanica de estado es la misma que la del fraccionamiento (ventana deslizante
por cuenta de origen, alerta sobre la cuenta y enfriamiento posterior), con una
diferencia en la condicion: donde el fraccionamiento acumula importe por debajo
de un umbral, la estratificacion cuenta destinos distintos por encima de un suelo
de materialidad. El suelo descarta la actividad menuda que de otro modo dominaria
los avisos, ya que la dispersion de importes pequenos entre muchos destinos es
tambien el perfil de una cuenta corriente ordinaria.

Conviene registrar el alcance de la medida: en una muestra con una proporcion
alta de cuentas implicadas la regla alcanza una precision cercana a 0,63,
mientras que sobre una semana de trafico ordinario la misma regla con los mismos
parametros desciende a 0,19. La diferencia no es del algoritmo sino de la
prevalencia del fenomeno en cada muestra.
"""
from collections import deque
from datetime import timedelta

from .comun import importe_de, instante_de


NOMBRE = "layering"
VERSION = "layering.v1"


class Regla:
    nombre = NOMBRE
    version = VERSION

    def __init__(self, settings):
        self.settings = settings
        self.ventana = timedelta(hours=settings.layering_window_hours)
        self.enfriamiento = timedelta(hours=settings.layering_cooldown_hours)
        # cuenta -> deque[(instante, destino, importe, transaction_id)] dentro de la ventana
        self.colas = {}
        # cuenta -> instante de la ultima deteccion emitida
        self.ultima_deteccion = {}
        self.ultimo_instante = None

    # ------------------------------------------------------------------ estado

    def _registrar(self, cuenta, instante, destino, importe, transaccion):
        cola = self.colas.get(cuenta)
        if cola is None:
            cola = deque()
            self.colas[cuenta] = cola
        cola.append((instante, destino, importe, transaccion))
        limite = instante - self.ventana
        while cola and cola[0][0] < limite:
            cola.popleft()
        return cola

    def purgar(self):
        """Elimina el estado de las cuentas que ya no pueden disparar la regla.

        Se descartan las colas cuya ultima operacion quedo fuera de la ventana,
        porque no pueden contribuir a ninguna deteccion futura hasta que la
        cuenta vuelva a operar, y las marcas de deteccion cuyo enfriamiento ya
        expiro. El criterio de corte es el instante del ultimo evento procesado
        y no el reloj del servicio, por coherencia con la ventana.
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
        if not settings.layering_enabled:
            return None
        if evento.get("type") != settings.layering_transfer_type:
            return None

        importe = importe_de(evento)
        if importe is None or importe < settings.layering_amount_floor:
            return None

        instante = instante_de(evento)
        if instante is None:
            return None
        self.ultimo_instante = instante

        cuenta = str(evento.get("nameOrig") or "")
        if not cuenta:
            return None

        destino = str(evento.get("nameDest") or "")
        if not destino:
            return None

        cola = self._registrar(cuenta, instante, destino, importe, evento.get("transaction_id"))
        if len(cola) < settings.layering_min_transfers:
            return None

        distintos = {d for _, d, _, _ in cola}
        if len(distintos) < settings.layering_min_destinations:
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
                "importe_acumulado": round(sum(a for _, _, a, _ in cola), 2),
                "transferencias": len(cola),
                "destinos_distintos": len(distintos),
                "ventana_horas": settings.layering_window_hours,
                "primera_operacion": cola[0][0].isoformat(),
                "ultima_operacion": instante.isoformat(),
                "suelo_importe": settings.layering_amount_floor,
                "destinos_minimos": settings.layering_min_destinations,
                "transferencias_minimas": settings.layering_min_transfers,
                "tipo_operacion": settings.layering_transfer_type,
                # Operaciones de la ventana que componen el patron, en orden
                "operaciones": [t for _, _, _, t in cola],
            },
        }

    def resumen(self, evidencia):
        """Linea de registro especifica de esta regla."""
        return "transferencias=%d destinos=%d acumulado=%.2f en %gh" % (
            evidencia["transferencias"],
            evidencia["destinos_distintos"],
            evidencia["importe_acumulado"],
            evidencia["ventana_horas"],
        )
