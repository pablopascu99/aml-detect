import hashlib
import json
import logging
import signal
import sys
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition

from .config import Settings
from .rules import crear_reglas


log = logging.getLogger("detector")


def _detection_id(transaction_id, rule):
    """Identificador determinista: reprocesar un evento no duplica la deteccion."""
    semilla = f"{transaction_id}:{rule}".encode("utf-8")
    return "det_" + hashlib.sha256(semilla).hexdigest()[:12]


def _contexto(evento):
    """Contexto de la transaccion que disparo la deteccion.

    Viaja junto a la evidencia para que el motor de alertas pueda valorar el
    riesgo sin volver a consultar el flujo ni el enriquecimiento. Describe solo
    la operacion de disparo: en las reglas con estado, las anteriores de la
    ventana no se reflejan aqui.
    """
    enriquecimiento = evento.get("enrichment") or {}
    contraparte = enriquecimiento.get("counterparty") or {}
    riesgo = enriquecimiento.get("risk_indicators") or {}
    ubicacion = enriquecimiento.get("location") or {}
    return {
        "transaction_timestamp": evento.get("timestamp"),
        "type": evento.get("type"),
        "nameDest": evento.get("nameDest"),
        "country": ubicacion.get("country"),
        "counterparty_country": contraparte.get("country"),
        "counterparty_is_eu": contraparte.get("is_eu"),
        "counterparty_is_high_risk": contraparte.get("is_high_risk_third_country"),
        "is_cross_border": enriquecimiento.get("is_cross_border"),
        "customer_risk_score": riesgo.get("customer_risk_score"),
    }


class Detector:
    def __init__(self, settings):
        self.settings = settings
        self.consumer = Consumer({
            "bootstrap.servers": settings.bootstrap_servers,
            "group.id": settings.consumer_group,
            "client.id": settings.client_id,
            "auto.offset.reset": "earliest",
            # Commit manual: solo confirmamos tras publicar las detecciones
            "enable.auto.commit": False,
        })
        self.producer = Producer({
            "bootstrap.servers": settings.bootstrap_servers,
            "client.id": settings.client_id,
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": "lz4",
            "linger.ms": 20,
        })
        self.reglas = crear_reglas(settings)
        self.procesados = 0
        self.detecciones = 0
        self.fallidos = 0
        self.stopping = False
        # Posicion alcanzada en cada particion y todavia sin confirmar. Se
        # guarda por particion porque el consumidor las atiende de forma
        # entrelazada y confirmar una no da por buenas las demas.
        self.posiciones = {}
        self.sin_confirmar = 0

    def stop(self, *_):
        log.info("Shutdown requested")
        self.stopping = True

    def _on_delivery(self, error, message):
        if error is not None:
            self.fallidos += 1
            log.error("Delivery failed key=%s: %s", message.key(), error)

    def _publicar(self, cuenta, deteccion):
        payload = json.dumps(deteccion, separators=(",", ":")).encode("utf-8")
        while True:
            try:
                self.producer.produce(
                    self.settings.output_topic,
                    key=cuenta.encode("utf-8"),
                    value=payload,
                    headers={"schema": "detection.v1", "producer": self.settings.client_id},
                    on_delivery=self._on_delivery,
                )
                self.producer.poll(0)
                return
            except BufferError:
                self.producer.poll(0.5)

    def _procesar(self, evento):
        cuenta = str(evento.get("nameOrig") or "")
        ahora = datetime.now(timezone.utc).isoformat()

        for regla in self.reglas:
            resultado = regla.evaluar(evento)
            if resultado is None:
                continue
            deteccion = {
                "detection_id": _detection_id(evento.get("transaction_id"), resultado["rule"]),
                "account": cuenta,
                "detected_at": ahora,
                **resultado,
                "context": _contexto(evento),
            }
            self._publicar(cuenta, deteccion)
            self.detecciones += 1
            log.info(
                "DETECCION %s cuenta=%s %s",
                resultado["typology"], cuenta, regla.resumen(resultado["evidence"]),
            )

    def _anotar(self, mensaje):
        """Registra que este mensaje ya se ha tratado, sin confirmarlo aun."""
        # Se confirma la posicion SIGUIENTE a la tratada, que es la que el
        # consumidor debe retomar si el servicio se reinicia.
        self.posiciones[(mensaje.topic(), mensaje.partition())] = mensaje.offset() + 1
        self.sin_confirmar += 1

    def _confirmar(self, forzar=False):
        """Confirma por lotes las posiciones alcanzadas.

        La confirmacion se agrupa en lugar de hacerse mensaje a mensaje porque
        cada confirmacion sincrona es una escritura en el topic interno de
        desplazamientos: a una transaccion por confirmacion, el coordinador del
        grupo acaba saturado y empieza a rechazar las peticiones.

        Agrupar no debilita la garantia de entrega. Se mantiene el "al menos una
        vez": si el servicio cae, se reprocesan los mensajes del lote en curso.
        Y reprocesarlos es inocuo, porque el identificador de deteccion se
        deriva del identificador de la transaccion y de la regla, de modo que
        una deteccion repetida produce el mismo identificador.

        Los errores transitorios no se propagan: el coordinador puede estar
        reequilibrando el grupo o momentaneamente ocupado, y en ese caso se
        reintenta. Antes esta excepcion terminaba el proceso y, con el, se
        perdia el estado en memoria de las reglas con ventana.
        """
        if not self.posiciones:
            return
        if not forzar and self.sin_confirmar < self.settings.commit_every:
            return

        # Las detecciones deben estar publicadas antes de dar por leido el
        # evento que las origino; de lo contrario un reinicio las perderia.
        self.producer.flush()
        posiciones = [TopicPartition(t, p, o) for (t, p), o in self.posiciones.items()]

        for intento in range(1, 6):
            try:
                self.consumer.commit(offsets=posiciones, asynchronous=False)
                self.posiciones.clear()
                self.sin_confirmar = 0
                return
            except KafkaException as error:
                if intento == 5:
                    raise
                espera = 0.5 * intento
                log.warning(
                    "Confirmacion fallida (intento %d/5): %s. Reintentando en %.1fs",
                    intento, error, espera,
                )
                time.sleep(espera)

    def _purgar_estado(self):
        """Libera periodicamente el estado que ya no puede producir detecciones."""
        liberadas = sum(regla.purgar() for regla in self.reglas)
        if liberadas:
            log.debug("Estado purgado: %d entradas liberadas", liberadas)

    def run(self):
        settings = self.settings
        self.consumer.subscribe([settings.input_topic])
        log.info(
            "Consumiendo %s -> %s (grupo=%s, reglas=%d)",
            settings.input_topic, settings.output_topic,
            settings.consumer_group, len(self.reglas),
        )
        inicio = time.monotonic()

        while not self.stopping:
            mensaje = self.consumer.poll(settings.poll_timeout)
            if mensaje is None:
                # Sin trafico: se confirma el lote incompleto para que el lag
                # del grupo llegue a cero en lugar de quedar pendiente hasta
                # el siguiente mensaje o la parada.
                self._confirmar(forzar=True)
                continue
            if mensaje.error():
                if mensaje.error().code() == KafkaError._PARTITION_EOF:
                    continue
                log.error("Consumer error: %s", mensaje.error())
                continue

            try:
                evento = json.loads(mensaje.value().decode("utf-8"))
            except (ValueError, UnicodeDecodeError) as error:
                log.warning("Mensaje descartado, JSON invalido: %s", error)
                self._anotar(mensaje)
                self._confirmar()
                continue

            self._procesar(evento)
            self.procesados += 1

            # La posicion se anota ahora y se confirma por lotes, siempre
            # despues de haber publicado las detecciones que origino.
            self._anotar(mensaje)
            self._confirmar()

            if self.procesados % settings.log_every == 0:
                self._purgar_estado()
                transcurrido = time.monotonic() - inicio
                log.info(
                    "procesados=%d detecciones=%d fallidos=%d rate=%.1f ev/s",
                    self.procesados, self.detecciones, self.fallidos,
                    self.procesados / transcurrido if transcurrido else 0,
                )

        # Al salir se confirma lo que quede pendiente del ultimo lote, para no
        # reprocesarlo innecesariamente en el siguiente arranque.
        try:
            self._confirmar(forzar=True)
        except KafkaException as error:
            log.error("No se pudo confirmar la ultima posicion: %s", error)

        self.producer.flush()
        self.consumer.close()
        log.info(
            "Detenido: procesados=%d detecciones=%d fallidos=%d",
            self.procesados, self.detecciones, self.fallidos,
        )


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )
    try:
        settings = Settings.from_env()
    except ValueError as error:
        log.error("Invalid configuration: %s", error)
        return 2

    detector = Detector(settings)
    signal.signal(signal.SIGTERM, detector.stop)
    signal.signal(signal.SIGINT, detector.stop)
    try:
        detector.run()
    except KafkaException as error:
        log.error("Kafka error: %s", error)
        return 1
    return 0 if detector.fallidos == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
