"""Consumidor de transactions.enriched que mantiene el grafo Neo4j al día (at-least-once, idempotente)."""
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
from .events import event_to_row
from .seed import wait_for_neo4j


log = logging.getLogger("graph.loader")


def _env(name, default):
    value = os.getenv(name)
    return default if value is None or value == "" else value


class GraphLoader:
    def __init__(self):
        self.topic = _env("INPUT_TOPIC", "transactions.enriched")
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
        self.stopping = False
        self.processed = 0
        self.created = 0
        self.skipped = 0

    def stop(self, *_):
        log.info("Shutdown requested")
        self.stopping = True

    def _rows(self, messages):
        rows = []
        for message in messages:
            try:
                rows.append(event_to_row(json.loads(message.value()), self.source_tz))
            except (ValueError, KeyError, TypeError) as error:
                # Malformed events were already dead-lettered upstream; here we only log and move on
                self.skipped += 1
                log.warning("Skipping unparseable event at %s[%d]@%d: %s", message.topic(), message.partition(), message.offset(), error)
        return rows

    def _write(self, rows):
        def work(tx):
            return tx.run(schema.UPSERT_EVENTS, rows=rows).single()["created"]
        with self.driver.session() as session:
            return session.execute_write(work)

    def run(self):
        wait_for_neo4j(self.driver)
        with self.driver.session() as session:
            for statement in schema.CONSTRAINTS + schema.INDEXES:
                session.run(statement).consume()
        log.info("Consuming %s -> Neo4j (batch=%d)", self.topic, self.batch_size)
        self.consumer.subscribe([self.topic])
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
                if rows:
                    self.created += self._write(rows)
                # At-least-once: commit only after Neo4j has committed the batch
                self.consumer.commit(asynchronous=False)
                self.processed += len(rows)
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
