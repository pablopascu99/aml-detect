import json
import logging
import signal
import sys
import time
from datetime import datetime, timezone

from confluent_kafka import KafkaException, Producer

from .config import Settings
from .replay import ReplaySchedule, build_event, read_transactions


log = logging.getLogger("injector")


class Injector:
    def __init__(self, settings):
        self.settings = settings
        self.producer = Producer({
            "bootstrap.servers": settings.bootstrap_servers,
            "client.id": settings.client_id,
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": "lz4",
            "linger.ms": 20,
            "batch.num.messages": 1000,
        })
        self.sent = 0
        self.failed = 0
        self.stopping = False

    def _on_delivery(self, error, message):
        if error is not None:
            self.failed += 1
            log.error("Delivery failed key=%s: %s", message.key(), error)

    def stop(self, *_):
        log.info("Shutdown requested, flushing pending messages")
        self.stopping = True

    def run_once(self):
        settings = self.settings
        schedule = ReplaySchedule(settings.replay_mode, settings.events_per_second, settings.speed_factor)
        log.info(
            "Replaying %s -> topic=%s mode=%s eps=%s factor=%s",
            settings.data_file, settings.topic, settings.replay_mode,
            settings.events_per_second, settings.speed_factor,
        )
        started = time.monotonic()
        for index, record in enumerate(read_transactions(settings.data_file)):
            if self.stopping or (settings.max_events and index >= settings.max_events):
                break
            when = schedule.scheduled_time(index, record["source_timestamp"])
            delay = (when - datetime.now(timezone.utc)).total_seconds()
            if delay > 0:
                time.sleep(delay)

            event = build_event(record, when)
            self._produce(record["nameOrig"], event, when)
            self.sent += 1
            if self.sent % settings.log_every == 0:
                elapsed = time.monotonic() - started
                log.info("sent=%d failed=%d rate=%.1f ev/s", self.sent, self.failed, self.sent / elapsed)
        self.producer.flush()
        log.info("Replay finished: sent=%d failed=%d elapsed=%.1fs", self.sent, self.failed, time.monotonic() - started)

    def _produce(self, key, event, event_time):
        payload = json.dumps(event, separators=(",", ":")).encode("utf-8")
        while True:
            try:
                # Partition by originating account so per-account ordering is preserved
                self.producer.produce(
                    self.settings.topic,
                    key=key.encode("utf-8"),
                    value=payload,
                    timestamp=int(event_time.timestamp() * 1000),
                    headers={"schema": "transaction.raw.v1", "producer": self.settings.client_id},
                    on_delivery=self._on_delivery,
                )
                self.producer.poll(0)
                return
            except BufferError:
                self.producer.poll(0.5)

    def run(self):
        while True:
            self.run_once()
            if self.stopping or not self.settings.loop:
                return
            self.sent = 0
            self.failed = 0
            log.info("LOOP enabled, restarting replay")


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )
    try:
        settings = Settings.from_env()
    except (ValueError, FileNotFoundError) as error:
        log.error("Invalid configuration: %s", error)
        return 2

    injector = Injector(settings)
    signal.signal(signal.SIGTERM, injector.stop)
    signal.signal(signal.SIGINT, injector.stop)
    try:
        injector.run()
    except KafkaException as error:
        log.error("Kafka error: %s", error)
        return 1
    return 0 if injector.failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
