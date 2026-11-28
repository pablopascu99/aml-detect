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
    demo: bool
    bootstrap_servers: str
    detections_topic: str
    alerts_topic: str
    cases_topic: str
    neo4j_uri: str
    neo4j_user: str
    neo4j_password: str
    samples_dir: Path
    demo_sample: str
    max_messages: int
    cache_seconds: int

    @classmethod
    def from_env(cls):
        return cls(
            demo=_bool(_env("GUI_DEMO", "false")),
            bootstrap_servers=_env("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
            detections_topic=_env("DETECTIONS_TOPIC", "detections.raw"),
            alerts_topic=_env("ALERTS_TOPIC", "alerts"),
            cases_topic=_env("CASES_TOPIC", "cases"),
            neo4j_uri=_env("NEO4J_URI", "bolt://neo4j:7687"),
            neo4j_user=_env("NEO4J_USER", "neo4j"),
            neo4j_password=_env("NEO4J_PASSWORD", "aml-detect"),
            samples_dir=Path(_env("SAMPLES_DIR", "/data/samples")),
            demo_sample=_env("GUI_DEMO_SAMPLE", "laundering_cases"),
            max_messages=int(_env("GUI_MAX_MESSAGES", 20000)),
            cache_seconds=int(_env("GUI_CACHE_SECONDS", 10)),
        )
