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
    commit_every: int
    # --- Regla de integracion ---
    integration_enabled: bool
    integration_amount_threshold: float
    # --- Regla de fraccionamiento ---
    structuring_enabled: bool
    structuring_transfer_type: str
    structuring_threshold: float
    structuring_min_transfers: int
    structuring_min_total: float
    structuring_window_hours: float
    structuring_cooldown_hours: float
    # --- Regla de estratificacion ---
    layering_enabled: bool
    layering_transfer_type: str
    layering_amount_floor: float
    layering_min_transfers: int
    layering_min_destinations: int
    layering_window_hours: float
    layering_cooldown_hours: float

    @classmethod
    def from_env(cls):
        settings = cls(
            bootstrap_servers=_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            input_topic=_env("INPUT_TOPIC", "transactions.enriched"),
            output_topic=_env("OUTPUT_TOPIC", "detections.raw"),
            consumer_group=_env("CONSUMER_GROUP", "detector"),
            client_id=_env("CLIENT_ID", "aml-detector"),
            log_every=int(_env("LOG_EVERY", 1000)),
            commit_every=int(_env("COMMIT_EVERY", 500)),
            poll_timeout=float(_env("POLL_TIMEOUT", 1.0)),
            integration_enabled=_bool(_env("INTEGRATION_ENABLED", "true")),
            integration_amount_threshold=float(_env("INTEGRATION_AMOUNT_THRESHOLD", 10000)),
            structuring_enabled=_bool(_env("STRUCTURING_ENABLED", "true")),
            structuring_transfer_type=_env("STRUCTURING_TRANSFER_TYPE", "SEPA_CT"),
            structuring_threshold=float(_env("STRUCTURING_THRESHOLD", 10000)),
            structuring_min_transfers=int(_env("STRUCTURING_MIN_TRANSFERS", 2)),
            structuring_min_total=float(_env("STRUCTURING_MIN_TOTAL", 10000)),
            structuring_window_hours=float(_env("STRUCTURING_WINDOW_HOURS", 48)),
            structuring_cooldown_hours=float(_env("STRUCTURING_COOLDOWN_HOURS", 168)),
            layering_enabled=_bool(_env("LAYERING_ENABLED", "true")),
            layering_transfer_type=_env("LAYERING_TRANSFER_TYPE", "SEPA_CT"),
            layering_amount_floor=float(_env("LAYERING_AMOUNT_FLOOR", 1000)),
            layering_min_transfers=int(_env("LAYERING_MIN_TRANSFERS", 3)),
            layering_min_destinations=int(_env("LAYERING_MIN_DESTINATIONS", 3)),
            layering_window_hours=float(_env("LAYERING_WINDOW_HOURS", 72)),
            layering_cooldown_hours=float(_env("LAYERING_COOLDOWN_HOURS", 168)),
        )
        if settings.integration_amount_threshold <= 0:
            raise ValueError("INTEGRATION_AMOUNT_THRESHOLD must be > 0")
        if settings.structuring_threshold <= 0:
            raise ValueError("STRUCTURING_THRESHOLD must be > 0")
        if settings.structuring_min_transfers < 2:
            raise ValueError("STRUCTURING_MIN_TRANSFERS must be >= 2")
        if settings.structuring_min_total <= 0:
            raise ValueError("STRUCTURING_MIN_TOTAL must be > 0")
        if settings.structuring_window_hours <= 0:
            raise ValueError("STRUCTURING_WINDOW_HOURS must be > 0")
        if settings.structuring_cooldown_hours < 0:
            raise ValueError("STRUCTURING_COOLDOWN_HOURS must be >= 0")
        if settings.layering_amount_floor < 0:
            raise ValueError("LAYERING_AMOUNT_FLOOR must be >= 0")
        if settings.layering_min_transfers < 2:
            raise ValueError("LAYERING_MIN_TRANSFERS must be >= 2")
        if settings.layering_min_destinations < 2:
            raise ValueError("LAYERING_MIN_DESTINATIONS must be >= 2")
        if settings.layering_min_destinations > settings.layering_min_transfers:
            raise ValueError("LAYERING_MIN_DESTINATIONS must be <= LAYERING_MIN_TRANSFERS")
        if settings.layering_window_hours <= 0:
            raise ValueError("LAYERING_WINDOW_HOURS must be > 0")
        if settings.layering_cooldown_hours < 0:
            raise ValueError("LAYERING_COOLDOWN_HOURS must be >= 0")
        if settings.log_every <= 0:
            raise ValueError("LOG_EVERY must be > 0")
        if settings.commit_every <= 0:
            raise ValueError("COMMIT_EVERY must be > 0")
        return settings
