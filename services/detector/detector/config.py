import os
from dataclasses import dataclass


def _env(name, default):
    value = os.getenv(name)
    return default if value is None or value == "" else value


def _bool(value):
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    bootstrap_servers: str
    input_topic: str
    output_topic: str
    consumer_group: str
    client_id: str
    log_every: int
    poll_timeout: float
    integration_enabled: bool
    integration_amount_threshold: float
    merchant_prefix: str

    @classmethod
    def from_env(cls):
        settings = cls(
            bootstrap_servers=_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            input_topic=_env("KAFKA_INPUT_TOPIC", "transactions.raw"),
            output_topic=_env("KAFKA_OUTPUT_TOPIC", "detections.raw"),
            consumer_group=_env("CONSUMER_GROUP", "aml-detector"),
            client_id=_env("CLIENT_ID", "aml-detector"),
            log_every=int(_env("LOG_EVERY", 1000)),
            poll_timeout=float(_env("POLL_TIMEOUT", 1.0)),
            integration_enabled=_bool(_env("INTEGRATION_ENABLED", "true")),
            integration_amount_threshold=float(_env("INTEGRATION_AMOUNT_THRESHOLD", 10000)),
            merchant_prefix=_env("MERCHANT_PREFIX", "M"),
        )
        if settings.integration_amount_threshold <= 0:
            raise ValueError("INTEGRATION_AMOUNT_THRESHOLD must be > 0")
        if settings.log_every <= 0:
            raise ValueError("LOG_EVERY must be > 0")
        return settings
