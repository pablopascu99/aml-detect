"""Loads samples/*/enrichment.csv into the MongoDB reference collection (idempotent upsert)."""
import glob
import logging
import os
import sys
import time

from pymongo.errors import PyMongoError

from .config import Settings
from .store import EnrichmentStore, read_documents


log = logging.getLogger("enricher.seed")
BATCH = 2000


def wait_for_mongo(store, attempts=30):
    for attempt in range(1, attempts + 1):
        try:
            store.ping()
            return
        except PyMongoError as error:
            log.info("MongoDB not ready (%s/%s): %s", attempt, attempts, error)
            time.sleep(2)
    raise RuntimeError("MongoDB did not become available")


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s", stream=sys.stdout)
    settings = Settings.from_env()
    pattern = os.getenv("ENRICHMENT_GLOB", "/data/samples/*/enrichment.csv")
    files = sorted(glob.glob(pattern))
    if not files:
        log.error("No enrichment files match %s", pattern)
        return 2

    store = EnrichmentStore(settings.mongo_uri, settings.mongo_db, settings.mongo_collection)
    wait_for_mongo(store)
    if os.getenv("SEED_DROP_FIRST", "false").lower() in {"1", "true", "yes"}:
        log.info("SEED_DROP_FIRST set: dropping %d existing documents", store.count())
        store.drop()
    total = 0
    for path in files:
        batch, written = [], 0
        for document in read_documents(path):
            batch.append(document)
            if len(batch) >= BATCH:
                written += store.upsert_many(batch)
                batch = []
        written += store.upsert_many(batch)
        total += written
        log.info("%s -> %d documents inserted/updated", path, written)
    log.info("Seed finished: %d written, collection now holds %d documents", total, store.count())
    store.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
