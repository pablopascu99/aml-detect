import json
import logging
import signal
import sys
import time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from confluent_kafka import KafkaException, Producer

from .config import Settings
from .replay import ReplaySchedule, build_event, read_transactions, resolve_time_shift_years


log = logging.getLogger("injector")

# Beyond this lag an event is considered "already happened" in realtime mode
PAST_TOLERANCE_SECONDS = 2.0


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
        self.skipped = 0
        self.stopping = False

    def _on_delivery(self, error, message):
        if error is not None:
            self.failed += 1
            log.error("Delivery failed key=%s: %s", message.key(), error)

    def stop(self, *_):
        log.info("Shutdown requested, flushing pending messages")
        self.stopping = True

    def _build_schedule(self):
        settings = self.settings
        if settings.replay_mode != "realtime":
            return ReplaySchedule(settings.replay_mode, settings.events_per_second, settings.speed_factor)
        source_tz = ZoneInfo(settings.source_timezone)
        years = resolve_time_shift_years(settings.time_shift_years, settings.data_file, datetime.now(source_tz))
        log.info(
            "Realtime mapping: source +%d year(s) %+d day(s), timezone=%s, past events=%s",
            years, settings.time_shift_days, settings.source_timezone, settings.past_events,
        )
        return ReplaySchedule(
            "realtime", settings.events_per_second, settings.speed_factor,
            time_shift_years=years, time_shift_days=settings.time_shift_days, source_tz=source_tz,
        )

    def run_once(self):
        settings = self.settings
        schedule = self._build_schedule()
        skip_past = settings.replay_mode == "realtime" and settings.past_events == "skip"
        log.info(
            "Replaying %s -> topic=%s mode=%s eps=%s factor=%s",
            settings.data_file, settings.topic, settings.replay_mode,
            settings.events_per_second, settings.speed_factor,
        )
        started = time.monotonic()
        for index, record in enumerate(read_transactions(settings.data_file)):
            if self.stopping or (settings.max_events and self.sent >= settings.max_events):
                break
            when = schedule.scheduled_time(index, record["source_timestamp"])
            delay = (when - datetime.now(timezone.utc)).total_seconds()
            if skip_past and delay < -PAST_TOLERANCE_SECONDS:
                self.skipped += 1
                continue
            if self.skipped and self.sent == 0:
                log.info("Skipped %d past events; first live event scheduled at %s", self.skipped, when.isoformat())
            self._wait_until(when)
            if self.stopping:
                break

            event = build_event(record, when)
            self._produce(record["nameOrig"], event, when)
            self.sent += 1
            if self.sent % settings.log_every == 0:
                elapsed = time.monotonic() - started
                log.info("sent=%d failed=%d rate=%.1f ev/s", self.sent, self.failed, self.sent / elapsed)
        self.producer.flush()
        log.info(
            "Replay finished: sent=%d skipped=%d failed=%d elapsed=%.1fs",
            self.sent, self.skipped, self.failed, time.monotonic() - started,
        )

    def _wait_until(self, when):
        # Sleep in slices so a shutdown signal is honoured during long realtime gaps
        while not self.stopping:
            remaining = (when - datetime.now(timezone.utc)).total_seconds()
            if remaining <= 0:
                return
            time.sleep(min(remaining, 1.0))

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
            if self.stopping or not self.settings.loop or self.settings.replay_mode == "realtime":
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
