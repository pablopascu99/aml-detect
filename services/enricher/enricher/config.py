import os
from dataclasses import dataclass


def _env(name, default):
    value = os.getenv(name)
    return default if value is None or value == "" else value


@dataclass(frozen=True)
class Settings:
    bootstrap_servers: str
    input_topic: str
    output_topic: str
    dlq_topic: str
    group_id: str
    batch_size: int
    poll_timeout: float
    mongo_uri: str
    mongo_db: str
    mongo_collection: str
    client_id: str
    log_every: int

    @classmethod
    def from_env(cls):
        return cls(
            bootstrap_servers=_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            input_topic=_env("INPUT_TOPIC", "transactions.raw"),
            output_topic=_env("OUTPUT_TOPIC", "transactions.enriched"),
            dlq_topic=_env("DLQ_TOPIC", "transactions.enriched.dlq"),
            group_id=_env("CONSUMER_GROUP", "enricher"),
            batch_size=int(_env("BATCH_SIZE", 500)),
            poll_timeout=float(_env("POLL_TIMEOUT_SECONDS", 1.0)),
            mongo_uri=_env("MONGO_URI", "mongodb://localhost:27017"),
            mongo_db=_env("MONGO_DB", "aml"),
            mongo_collection=_env("MONGO_COLLECTION", "enrichment"),
            client_id=_env("CLIENT_ID", "aml-enricher"),
            log_every=int(_env("LOG_EVERY", 1000)),
        )
