import os
from dataclasses import dataclass
from pathlib import Path


def _env(name, default):
    value = os.getenv(name)
    return default if value is None or value == "" else value


def _bool(value):
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    bootstrap_servers: str
    topic: str
    data_file: Path
    replay_mode: str
    events_per_second: float
    speed_factor: float
    max_events: int
    loop: bool
    log_every: int
    client_id: str

    @classmethod
    def from_env(cls):
        samples_dir = Path(_env("SAMPLES_DIR", "/data/samples"))
        sample = _env("SAMPLE", "dev_week")
        data_file = Path(_env("DATA_FILE", samples_dir / sample / "transactions.csv"))
        replay_mode = _env("REPLAY_MODE", "rate").lower()
        if replay_mode not in {"rate", "accelerated"}:
            raise ValueError(f"REPLAY_MODE must be 'rate' or 'accelerated', got {replay_mode!r}")
        settings = cls(
            bootstrap_servers=_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            topic=_env("KAFKA_TOPIC", "transactions.raw"),
            data_file=data_file,
            replay_mode=replay_mode,
            events_per_second=float(_env("EVENTS_PER_SECOND", 50)),
            speed_factor=float(_env("SPEED_FACTOR", 1000)),
            max_events=int(_env("MAX_EVENTS", 0)),
            loop=_bool(_env("LOOP", "false")),
            log_every=int(_env("LOG_EVERY", 1000)),
            client_id=_env("CLIENT_ID", "aml-injector"),
        )
        if settings.events_per_second <= 0 or settings.speed_factor <= 0:
            raise ValueError("EVENTS_PER_SECOND and SPEED_FACTOR must be > 0")
        if not settings.data_file.exists():
            raise FileNotFoundError(f"Data file not found: {settings.data_file}")
        return settings
