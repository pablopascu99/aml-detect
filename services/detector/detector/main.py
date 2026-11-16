import hashlib
import json
import logging
import signal
import sys
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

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
                self.consumer.commit(mensaje, asynchronous=False)
                continue

            self._procesar(evento)
            self.procesados += 1

            # Confirmamos el offset solo tras haber publicado las detecciones
            self.producer.flush()
            self.consumer.commit(mensaje, asynchronous=False)

            if self.procesados % settings.log_every == 0:
                self._purgar_estado()
                transcurrido = time.monotonic() - inicio
                log.info(
                    "procesados=%d detecciones=%d fallidos=%d rate=%.1f ev/s",
                    self.procesados, self.detecciones, self.fallidos,
                    self.procesados / transcurrido if transcurrido else 0,
                )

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
