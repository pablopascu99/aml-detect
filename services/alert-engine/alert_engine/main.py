"""Motor de alertas: detections.raw -> alerts (alerta por deteccion) + cases (correlacion por cuenta)."""
import json
import logging
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, KafkaException, Producer, TopicPartition

from .cases import CaseBook
from .config import Settings
from .scoring import InvalidDetection, build_alert


log = logging.getLogger("alert_engine")


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class AlertEngine:
    def __init__(self, settings):
        self.settings = settings
        self.consumer = Consumer({
            "bootstrap.servers": settings.bootstrap_servers,
            "group.id": settings.consumer_group,
            "client.id": settings.client_id,
            "auto.offset.reset": "earliest",
            # Commit manual: solo tras publicar la alerta y la nueva version del caso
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
        self.cases = CaseBook(settings.case_window_days)
        self.processed = 0
        self.alerts = 0
        self.duplicates = 0
        self.invalid = 0
        self.failed = 0
        self.stopping = False

    def stop(self, *_):
        log.info("Shutdown requested")
        self.stopping = True

    # ------------------------------------------------------------ recuperacion

    def restore(self):
        """Reconstruye el estado leyendo el topic compactado `cases` hasta su final."""
        topic = self.settings.cases_topic
        reader = Consumer({
            "bootstrap.servers": self.settings.bootstrap_servers,
            "group.id": f"alert-engine-restore-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        })
        try:
            metadata = reader.list_topics(topic, timeout=10).topics.get(topic)
            if metadata is None or metadata.error is not None:
                raise KafkaException(f"Topic {topic} not available: {metadata and metadata.error}")
            ends = {}
            for partition in metadata.partitions:
                low, high = reader.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
                if high > low:
                    ends[partition] = high
            reader.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in ends])
            pending, read = set(ends), 0
            deadline = time.monotonic() + self.settings.restore_timeout
            while pending:
                if time.monotonic() > deadline:
                    raise RuntimeError(f"Restore of {topic} timed out; partitions pending: {sorted(pending)}")
                message = reader.poll(1.0)
                if message is None or message.error():
                    continue
                if message.value() is not None:
                    self.cases.restore(json.loads(message.value()))
                    read += 1
                if message.offset() >= ends[message.partition()] - 1:
                    pending.discard(message.partition())
            log.info("Restored %d case snapshots from %s -> %d accounts with a current case",
                     read, topic, len(self.cases))
        finally:
            reader.close()

    # ------------------------------------------------------------- publicacion

    def _on_delivery(self, error, message):
        if error is not None:
            self.failed += 1
            log.error("Delivery failed topic=%s key=%s: %s", message.topic(), message.key(), error)

    def _publish(self, topic, key, payload, schema):
        data = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        while True:
            try:
                self.producer.produce(
                    topic, key=key.encode("utf-8"), value=data,
                    headers={"schema": schema, "producer": self.settings.client_id},
                    on_delivery=self._on_delivery,
                )
                self.producer.poll(0)
                return
            except BufferError:
                self.producer.poll(0.5)

    # --------------------------------------------------------------- proceso

    def process(self, detection):
        now = _now()
        alert = build_alert(detection, now)
        case = self.cases.correlate(alert, now)
        if case is None:
            self.duplicates += 1
            return
        self._publish(self.settings.alerts_topic, alert["account"], alert, "alert.v1")
        self._publish(self.settings.cases_topic, case["case_id"], case, "case.v1")
        self.alerts += 1
        log.info(
            "ALERTA %s %s score=%d cuenta=%s -> %s v%d (%s, %s, %d alertas)",
            alert["typology"], alert["priority"], alert["risk_score"], alert["account"],
            case["case_id"], case["version"], case["status"], case["priority"], case["alert_count"],
        )

    def run(self):
        settings = self.settings
        self.restore()
        self.consumer.subscribe([settings.input_topic])
        log.info("Consuming %s -> %s + %s (group=%s, case window=%g days)",
                 settings.input_topic, settings.alerts_topic, settings.cases_topic,
                 settings.consumer_group, settings.case_window_days)
        try:
            while not self.stopping:
                message = self.consumer.poll(settings.poll_timeout)
                if message is None:
                    continue
                if message.error():
                    if message.error().code() != KafkaError._PARTITION_EOF:
                        log.error("Consumer error: %s", message.error())
                    continue
                try:
                    self.process(json.loads(message.value()))
                except (ValueError, TypeError, InvalidDetection) as error:
                    self.invalid += 1
                    log.warning("Skipping invalid detection at %s[%d]@%d: %s",
                                message.topic(), message.partition(), message.offset(), error)
                self.processed += 1

                # At-least-once: la alerta y el caso deben estar confirmados antes del offset
                self.producer.flush()
                if self.failed:
                    raise RuntimeError(f"{self.failed} deliveries failed; not committing offsets")
                self.consumer.commit(message, asynchronous=False)

                if self.processed % settings.log_every == 0:
                    log.info("processed=%d alerts=%d duplicates=%d invalid=%d open_cases=%d",
                             self.processed, self.alerts, self.duplicates, self.invalid, len(self.cases))
        finally:
            self.producer.flush()
            self.consumer.close()
            log.info("Stopped: processed=%d alerts=%d duplicates=%d invalid=%d",
                     self.processed, self.alerts, self.duplicates, self.invalid)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s", stream=sys.stdout)
    try:
        settings = Settings.from_env()
    except ValueError as error:
        log.error("Invalid configuration: %s", error)
        return 2
    engine = AlertEngine(settings)
    signal.signal(signal.SIGTERM, engine.stop)
    signal.signal(signal.SIGINT, engine.stop)
    try:
        engine.run()
    except (KafkaException, RuntimeError) as error:
        log.error("Fatal: %s", error)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
