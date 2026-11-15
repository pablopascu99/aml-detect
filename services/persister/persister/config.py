import os
from dataclasses import dataclass, field

from .documents import COLLECTIONS


def _env(name, default):
    value = os.getenv(name)
    return default if value is None or value == "" else value


def parse_routes(value):
    """Interpreta "topic=coleccion,topic=coleccion" como {topic: coleccion}."""
    routes = {}
    for item in str(value).split(","):
        item = item.strip()
        if not item:
            continue
        topic, sep, collection = item.partition("=")
        topic, collection = topic.strip(), collection.strip()
        if not sep or not topic or not collection:
            raise ValueError(f"Invalid route {item!r}, expected topic=collection")
        if collection not in COLLECTIONS:
            raise ValueError(
                f"Unknown collection {collection!r} in route {item!r}; known: {sorted(COLLECTIONS)}"
            )
        routes[topic] = collection
    if not routes:
        raise ValueError("PERSIST_ROUTES must declare at least one topic=collection route")
    return routes


@dataclass(frozen=True)
class Settings:
    bootstrap_servers: str
    group_id: str
    client_id: str
    routes: dict = field(hash=False)
    batch_size: int = 500
    poll_timeout: float = 1.0
    mongo_uri: str = "mongodb://localhost:27017"
    mongo_db: str = "aml"
    log_every: int = 1000

    @classmethod
    def from_env(cls):
        settings = cls(
            bootstrap_servers=_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            group_id=_env("CONSUMER_GROUP", "persister"),
            client_id=_env("CLIENT_ID", "aml-persister"),
            routes=parse_routes(_env(
                "PERSIST_ROUTES",
                "transactions.enriched=transactions,detections.raw=detections,alerts=alerts,cases=cases",
            )),
            batch_size=int(_env("BATCH_SIZE", 500)),
            poll_timeout=float(_env("POLL_TIMEOUT_SECONDS", 1.0)),
            mongo_uri=_env("MONGO_URI", "mongodb://localhost:27017"),
            mongo_db=_env("MONGO_DB", "aml"),
            log_every=int(_env("LOG_EVERY", 1000)),
        )
        if settings.batch_size <= 0:
            raise ValueError("BATCH_SIZE must be > 0")
        if settings.log_every <= 0:
            raise ValueError("LOG_EVERY must be > 0")
        return settings
