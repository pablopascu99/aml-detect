import os
from dataclasses import dataclass


def _env(name, default):
    value = os.getenv(name)
    return default if value is None or value == "" else value


@dataclass(frozen=True)
class Settings:
    bootstrap_servers: str
    input_topic: str
    alerts_topic: str
    cases_topic: str
    consumer_group: str
    client_id: str
    case_window_days: float
    poll_timeout: float
    restore_timeout: float
    log_every: int

    @classmethod
    def from_env(cls):
        settings = cls(
            bootstrap_servers=_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            input_topic=_env("INPUT_TOPIC", "detections.raw"),
            alerts_topic=_env("ALERTS_TOPIC", "alerts"),
            cases_topic=_env("CASES_TOPIC", "cases"),
            consumer_group=_env("CONSUMER_GROUP", "alert-engine"),
            client_id=_env("CLIENT_ID", "aml-alert-engine"),
            case_window_days=float(_env("CASE_WINDOW_DAYS", 30)),
            poll_timeout=float(_env("POLL_TIMEOUT", 1.0)),
            restore_timeout=float(_env("RESTORE_TIMEOUT", 60)),
            log_every=int(_env("LOG_EVERY", 100)),
        )
        if settings.case_window_days <= 0:
            raise ValueError("CASE_WINDOW_DAYS must be > 0")
        if settings.log_every <= 0:
            raise ValueError("LOG_EVERY must be > 0")
        return settings
