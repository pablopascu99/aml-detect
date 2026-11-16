"""Sumidero Kafka -> MongoDB para los registros del sistema (transacciones enriquecidas, detecciones).

Consume los topics declarados en PERSIST_ROUTES, convierte cada mensaje en un documento
y lo inserta en su colección. At-least-once e idempotente: el offset solo se confirma
cuando MongoDB ha aceptado el lote, y la inserción por `_id` con $setOnInsert hace que
un mensaje reentregado no duplique ni modifique el registro.
"""
import json
import logging
import signal
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, KafkaException
from pymongo.errors import PyMongoError

from .config import Settings
from .documents import COLLECTIONS, InvalidEvent, to_document
from .store import RecordStore


log = logging.getLogger("persister")


def _header(message, name):
    for key, value in message.headers() or []:
        if key == name and value is not None:
            return value.decode("utf-8", errors="replace")
    return None


class Persister:
    def __init__(self, settings):
        self.settings = settings
        self.store = RecordStore(settings.mongo_uri, settings.mongo_db)
        self.consumer = Consumer({
            "bootstrap.servers": settings.bootstrap_servers,
            "group.id": settings.group_id,
            "client.id": settings.client_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "partition.assignment.strategy": "cooperative-sticky",
        })
        self.stopping = False
        self.inserted = Counter()
        self.duplicates = Counter()
        self.skipped = 0

    def stop(self, *_):
        log.info("Shutdown requested")
        self.stopping = True

    def _documents(self, messages):
        """Agrupa los mensajes válidos del lote por colección de destino."""
        persisted_at = datetime.now(timezone.utc)
        grouped = defaultdict(list)
        for message in messages:
            collection = self.settings.routes[message.topic()]
            try:
                event = json.loads(message.value())
                meta = {
                    "topic": message.topic(),
                    "partition": message.partition(),
                    "offset": message.offset(),
                    "schema": _header(message, "schema"),
                    "persisted_at": persisted_at,
                }
                grouped[collection].append(to_document(COLLECTIONS[collection], event, meta))
            except (ValueError, TypeError, InvalidEvent) as error:
                # Un mensaje que no es un registro válido no tiene dónde guardarse; se registra y se avanza
                self.skipped += 1
                log.warning(
                    "Skipping invalid message at %s[%d]@%d: %s",
                    message.topic(), message.partition(), message.offset(), error,
                )
        return grouped

    def _write(self, grouped):
        for collection, documents in grouped.items():
            spec = COLLECTIONS[collection]
            if spec.version_field:
                inserted, duplicates = self.store.upsert_latest(collection, documents, spec.version_field)
            else:
                inserted, duplicates = self.store.insert_new(collection, documents)
            self.inserted[collection] += inserted
            self.duplicates[collection] += duplicates

    def _stats(self):
        return " ".join(
            f"{name}=+{self.inserted[name]}(dup {self.duplicates[name]})"
            for name in sorted(set(self.settings.routes.values()))
        )

    def run(self):
        settings = self.settings
        self.store.ping()
        for collection in sorted(set(settings.routes.values())):
            self.store.ensure_indexes(collection, COLLECTIONS[collection])
        log.info(
            "Consuming %s -> mongo %s (group=%s)",
            ", ".join(f"{t}->{c}" for t, c in settings.routes.items()),
            settings.mongo_db, settings.group_id,
        )
        self.consumer.subscribe(list(settings.routes))
        started = time.monotonic()
        processed = last_logged = 0
        try:
            while not self.stopping:
                messages = self.consumer.consume(num_messages=settings.batch_size, timeout=settings.poll_timeout)
                valid = []
                for message in messages:
                    if message.error() is None:
                        valid.append(message)
                    elif message.error().code() != KafkaError._PARTITION_EOF:
                        raise KafkaException(message.error())
                if not valid:
                    continue

                self._write(self._documents(valid))
                # At-least-once: el offset se confirma solo cuando MongoDB ha aceptado el lote
                self.consumer.commit(asynchronous=False)

                processed += len(valid)
                if processed - last_logged >= settings.log_every:
                    last_logged = processed
                    elapsed = time.monotonic() - started
                    log.info("processed=%d %s skipped=%d rate=%.1f msg/s",
                             processed, self._stats(), self.skipped, processed / elapsed)
        finally:
            self.consumer.close()
            self.store.close()
            log.info("Stopped: %s skipped=%d", self._stats(), self.skipped)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s", stream=sys.stdout)
    try:
        settings = Settings.from_env()
    except ValueError as error:
        log.error("Invalid configuration: %s", error)
        return 2
    persister = Persister(settings)
    signal.signal(signal.SIGTERM, persister.stop)
    signal.signal(signal.SIGINT, persister.stop)
    try:
        persister.run()
    except (KafkaException, PyMongoError) as error:
        log.error("Fatal: %s", error)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
