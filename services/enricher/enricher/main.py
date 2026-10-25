import json
import logging
import signal
import sys
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from pymongo.errors import PyMongoError

from .config import Settings
from .store import EnrichmentStore


log = logging.getLogger("enricher")


def _now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class Enricher:
    def __init__(self, settings):
        self.settings = settings
        self.store = EnrichmentStore(settings.mongo_uri, settings.mongo_db, settings.mongo_collection)
        self.consumer = Consumer({
            "bootstrap.servers": settings.bootstrap_servers,
            "group.id": settings.group_id,
            "client.id": settings.client_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "partition.assignment.strategy": "cooperative-sticky",
        })
        self.producer = Producer({
            "bootstrap.servers": settings.bootstrap_servers,
            "client.id": settings.client_id,
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": "lz4",
            "linger.ms": 20,
        })
        self.stopping = False
        self.enriched = 0
        self.dead_lettered = 0
        self.delivery_failures = 0

    def stop(self, *_):
        log.info("Shutdown requested")
        self.stopping = True

    def _on_delivery(self, error, message):
        if error is not None:
            self.delivery_failures += 1
            log.error("Delivery failed topic=%s key=%s: %s", message.topic(), message.key(), error)

    def _produce(self, topic, key, payload, headers):
        data = json.dumps(payload, separators=(",", ":"), default=str).encode("utf-8")
        while True:
            try:
                self.producer.produce(topic, key=key, value=data, headers=headers, on_delivery=self._on_delivery)
                self.producer.poll(0)
                return
            except BufferError:
                self.producer.poll(0.5)

    def _dead_letter(self, message, reason, original=None, detail=None):
        payload = {
            "reason": reason,
            "detail": detail,
            "failed_at": _now_iso(),
            "consumer_group": self.settings.group_id,
            "source": {"topic": message.topic(), "partition": message.partition(), "offset": message.offset()},
            "original": original if original is not None else message.value().decode("utf-8", errors="replace"),
        }
        headers = {"schema": "transaction.dlq.v1", "producer": self.settings.client_id, "reason": reason}
        self._produce(self.settings.dlq_topic, message.key(), payload, headers)
        self.dead_lettered += 1

    def _process_batch(self, messages):
        parsed = []
        for message in messages:
            try:
                event = json.loads(message.value())
                transaction_id = event["transaction_id"]
            except (ValueError, KeyError, TypeError) as error:
                self._dead_letter(message, "invalid_event", detail=str(error))
                continue
            parsed.append((message, event, transaction_id))

        found = self.store.lookup({transaction_id for _, _, transaction_id in parsed}) if parsed else {}
        headers = {"schema": "transaction.enriched.v1", "producer": self.settings.client_id}
        for message, event, transaction_id in parsed:
            enrichment = found.get(transaction_id)
            if enrichment is None:
                self._dead_letter(message, "enrichment_not_found", original=event)
                continue
            event["enrichment"] = enrichment
            event["enriched_at"] = _now_iso()
            self._produce(self.settings.output_topic, message.key(), event, headers)
            self.enriched += 1

    def run(self):
        settings = self.settings
        self.store.ping()
        log.info(
            "Consuming %s -> %s (dlq %s) group=%s mongo=%s/%s (%d documents)",
            settings.input_topic, settings.output_topic, settings.dlq_topic, settings.group_id,
            settings.mongo_db, settings.mongo_collection, self.store.count(),
        )
        self.consumer.subscribe([settings.input_topic])
        started = time.monotonic()
        last_logged = 0
        try:
            while not self.stopping:
                messages = self.consumer.consume(num_messages=settings.batch_size, timeout=settings.poll_timeout)
                if not messages:
                    continue
                valid = []
                for message in messages:
                    if message.error() is None:
                        valid.append(message)
                    elif message.error().code() != KafkaError._PARTITION_EOF:
                        raise KafkaException(message.error())
                if not valid:
                    continue

                self._process_batch(valid)
                # At-least-once: offsets are committed only after every output is acknowledged
                self.producer.flush()
                if self.delivery_failures:
                    raise RuntimeError(f"{self.delivery_failures} output deliveries failed; not committing offsets")
                self.consumer.commit(asynchronous=False)

                processed = self.enriched + self.dead_lettered
                if processed - last_logged >= settings.log_every:
                    last_logged = processed
                    elapsed = time.monotonic() - started
                    log.info("enriched=%d dlq=%d rate=%.1f ev/s", self.enriched, self.dead_lettered, processed / elapsed)
        finally:
            self.consumer.close()
            self.producer.flush()
            self.store.close()
            log.info("Stopped: enriched=%d dlq=%d", self.enriched, self.dead_lettered)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s", stream=sys.stdout)
    settings = Settings.from_env()
    enricher = Enricher(settings)
    signal.signal(signal.SIGTERM, enricher.stop)
    signal.signal(signal.SIGINT, enricher.stop)
    try:
        enricher.run()
    except (KafkaException, PyMongoError, RuntimeError) as error:
        log.error("Fatal: %s", error)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
