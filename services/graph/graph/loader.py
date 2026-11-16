"""Consumidor que mantiene el grafo Neo4j al día (at-least-once, idempotente).

Topics:
- transactions.enriched -> Account, Transaction, SENT/TO y agregados TRANSFERRED_TO
- alerts                -> Alert, ON_ACCOUNT, TRIGGERED_BY (opcional, ALERTS_TOPIC vacío lo desactiva)
- cases                 -> Case, CONCERNS, INCLUDES      (opcional, CASES_TOPIC vacío lo desactiva)
"""
import json
import logging
import os
import signal
import sys
import time

from confluent_kafka import Consumer, KafkaError, KafkaException
from neo4j import GraphDatabase
from neo4j.exceptions import Neo4jError, ServiceUnavailable

from . import schema
from .events import alert_to_row, case_to_row, event_to_row
from .seed import wait_for_neo4j


log = logging.getLogger("graph.loader")


def _env(name, default):
    value = os.getenv(name)
    return default if value is None or value == "" else value


class GraphLoader:
    def __init__(self):
        self.topic = _env("INPUT_TOPIC", "transactions.enriched")
        self.alerts_topic = os.getenv("ALERTS_TOPIC", "alerts")
        self.cases_topic = os.getenv("CASES_TOPIC", "cases")
        self.batch_size = int(_env("BATCH_SIZE", 200))
        self.poll_timeout = float(_env("POLL_TIMEOUT_SECONDS", 1.0))
        self.log_every = int(_env("LOG_EVERY", 1000))
        self.source_tz = _env("SOURCE_TIMEZONE", "Europe/Madrid")
        self.consumer = Consumer({
            "bootstrap.servers": _env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            "group.id": _env("CONSUMER_GROUP", "graph-loader"),
            "client.id": _env("CLIENT_ID", "aml-graph-loader"),
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "partition.assignment.strategy": "cooperative-sticky",
        })
        self.driver = GraphDatabase.driver(
            _env("NEO4J_URI", "bolt://localhost:7687"),
            auth=(_env("NEO4J_USER", "neo4j"), _env("NEO4J_PASSWORD", "aml-detect")),
        )
        # Orden de aplicación dentro de cada lote: primero las transacciones, para que las
        # alertas encuentren su Transaction, y después las alertas, para que los casos las enlacen
        self.routes = [(self.topic, "transactions", lambda e: event_to_row(e, self.source_tz),
                        schema.UPSERT_EVENTS)]
        if self.alerts_topic:
            self.routes.append((self.alerts_topic, "alerts", alert_to_row, schema.UPSERT_ALERTS))
        if self.cases_topic:
            self.routes.append((self.cases_topic, "cases", case_to_row, schema.UPSERT_CASES))
        self.stopping = False
        self.processed = 0
        self.created = 0
        self.skipped = 0

    def stop(self, *_):
        log.info("Shutdown requested")
        self.stopping = True

    def _rows(self, messages):
        """Agrupa los mensajes del lote por tipo, ya convertidos en parámetros Cypher."""
        mappers = {topic: (kind, mapper) for topic, kind, mapper, _ in self.routes}
        rows = {kind: [] for _, kind, _, _ in self.routes}
        for message in messages:
            kind, mapper = mappers[message.topic()]
            try:
                rows[kind].append(mapper(json.loads(message.value())))
            except (ValueError, KeyError, TypeError) as error:
                # Malformed events were already dead-lettered upstream; here we only log and move on
                self.skipped += 1
                log.warning("Skipping unparseable event at %s[%d]@%d: %s", message.topic(), message.partition(), message.offset(), error)
        return rows

    def _write(self, rows):
        def work(tx):
            created = 0
            for _, kind, _, statement in self.routes:
                if not rows[kind]:
                    continue
                record = tx.run(statement, rows=rows[kind]).single()
                if kind == "transactions":
                    created = record["created"]
            return created
        with self.driver.session() as session:
            return session.execute_write(work)

    def run(self):
        wait_for_neo4j(self.driver)
        with self.driver.session() as session:
            for statement in schema.CONSTRAINTS + schema.INDEXES:
                session.run(statement).consume()
        topics = [topic for topic, _, _, _ in self.routes]
        log.info("Consuming %s -> Neo4j (batch=%d)", ", ".join(topics), self.batch_size)
        self.consumer.subscribe(topics)
        started = time.monotonic()
        last_logged = 0
        try:
            while not self.stopping:
                messages = self.consumer.consume(num_messages=self.batch_size, timeout=self.poll_timeout)
                valid = []
                for message in messages:
                    if message.error() is None:
                        valid.append(message)
                    elif message.error().code() != KafkaError._PARTITION_EOF:
                        raise KafkaException(message.error())
                if not valid:
                    continue
                rows = self._rows(valid)
                if any(rows.values()):
                    self.created += self._write(rows)
                # At-least-once: commit only after Neo4j has committed the batch
                self.consumer.commit(asynchronous=False)
                self.processed += sum(len(r) for r in rows.values())
                if self.processed - last_logged >= self.log_every:
                    last_logged = self.processed
                    elapsed = time.monotonic() - started
                    log.info("processed=%d created=%d skipped=%d rate=%.1f ev/s",
                             self.processed, self.created, self.skipped, self.processed / elapsed)
        finally:
            self.consumer.close()
            self.driver.close()
            log.info("Stopped: processed=%d created=%d skipped=%d", self.processed, self.created, self.skipped)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s", stream=sys.stdout)
    loader = GraphLoader()
    signal.signal(signal.SIGTERM, loader.stop)
    signal.signal(signal.SIGINT, loader.stop)
    try:
        loader.run()
    except (KafkaException, Neo4jError, ServiceUnavailable, RuntimeError) as error:
        log.error("Fatal: %s", error)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
