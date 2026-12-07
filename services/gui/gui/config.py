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
    mongo_uri: str
    mongo_db: str
    neo4j_uri: str
    neo4j_user: str
    neo4j_password: str
    samples_dir: Path
    demo_sample: str
    cache_seconds: int

    @classmethod
    def from_env(cls):
        return cls(
            demo=_bool(_env("GUI_DEMO", "false")),
            mongo_uri=_env("MONGO_URI", "mongodb://mongo:27017"),
            mongo_db=_env("MONGO_DB", "aml"),
            neo4j_uri=_env("NEO4J_URI", "bolt://neo4j:7687"),
            neo4j_user=_env("NEO4J_USER", "neo4j"),
            neo4j_password=_env("NEO4J_PASSWORD", "aml-detect"),
            samples_dir=Path(_env("SAMPLES_DIR", "/data/samples")),
            demo_sample=_env("GUI_DEMO_SAMPLE", "laundering_cases"),
            cache_seconds=int(_env("GUI_CACHE_SECONDS", 10)),
        )
