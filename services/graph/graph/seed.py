"""Carga batch del grafo AML: directorio de cuentas + transacciones enriquecidas de un recorte."""
import csv
import logging
import os
import sys
import time
from pathlib import Path

from neo4j import GraphDatabase
from neo4j.exceptions import ServiceUnavailable

from . import schema


log = logging.getLogger("graph.seed")
BATCH = 2000


def _env(name, default):
    value = os.getenv(name)
    return default if value is None or value == "" else value


def _bool(value):
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


def _float(value):
    return None if value in (None, "") else float(value)


def _int(value):
    return None if value in (None, "") else int(float(value))


def _text(value):
    return None if value in (None, "") else value


def read_csv(path):
    with open(path, newline="", encoding="utf-8") as handle:
        yield from csv.DictReader(handle)


def batches(iterable, size=BATCH):
    batch = []
    for item in iterable:
        batch.append(item)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch


def wait_for_neo4j(driver, attempts=30):
    for attempt in range(1, attempts + 1):
        try:
            driver.verify_connectivity()
            return
        except ServiceUnavailable as error:
            log.info("Neo4j not ready (%s/%s): %s", attempt, attempts, error)
            time.sleep(3)
    raise RuntimeError("Neo4j did not become available")


def run_batches(session, statement, rows, label):
    total = 0
    for batch in batches(rows):
        session.execute_write(lambda tx: tx.run(statement, rows=batch).consume())
        total += len(batch)
    log.info("%s: %d rows", label, total)


# ---- Reference data ----------------------------------------------------------------------------

def load_directory(session, path):
    directory = list(read_csv(path))
    countries = {}
    cities = {}
    for row in directory:
        countries[row["country"]] = {
            "code": row["country"], "is_eu": _bool(row["is_eu"]), "is_high_risk": _bool(row["is_high_risk_third_country"]),
        }
        key = f"{row['country']}|{row['city']}"
        cities[key] = {"key": key, "name": row["city"], "region": row["region"], "country": row["country"]}
    run_batches(session, schema.MERGE_COUNTRIES, countries.values(), "Country")
    run_batches(session, schema.MERGE_CITIES, cities.values(), "City")
    accounts = (
        {
            "iban": row["iban"], "account_id": row["account_id"], "kind": row["kind"], "country": row["country"],
            "postcode": row["postcode"], "community": _int(row["community"]), "city_key": f"{row['country']}|{row['city']}",
        }
        for row in directory
    )
    run_batches(session, schema.MERGE_ACCOUNTS, accounts, "Account")


# ---- Transactions ------------------------------------------------------------------------------

def transaction_rows(transactions_path, enrichment_path):
    enrichment = {row["transaction_id"]: row for row in read_csv(enrichment_path)}
    for tx in read_csv(transactions_path):
        en = enrichment.get(tx["transaction_id"], {})
        props = {
            "type": tx["type"],
            "amount": _float(tx["amount"]),
            "currency": tx.get("currency") or "EUR",
            "category": tx["category"],
            "oldbalance_orig": _float(tx["oldbalanceOrg"]),
            "newbalance_orig": _float(tx["newbalanceOrig"]),
            "source_row_number": _int(tx["source_row_number"]),
            "payment_method": _text(en.get("payment_method")),
            "is_cross_border": _bool(en.get("is_cross_border")),
            "counterparty_is_eu": _bool(en.get("counterparty_is_eu")),
            "counterparty_is_high_risk": _bool(en.get("counterparty_is_high_risk")),
            "device_type": _text(en.get("device_type")),
            "device_os": _text(en.get("device_os")),
            "ip_address": _text(en.get("ip_address")),
            "amount_vs_average": _float(en.get("amount_vs_average")),
            "customer_risk_score": _float(en.get("customer_risk_score")),
            "category_risk": _text(en.get("category_risk")),
            "risk_score": _float(en.get("risk_score")),
            "unusual_time": _bool(en.get("unusual_time")),
            "unusual_location": _bool(en.get("unusual_location")),
            "sender_degree": _int(en.get("sender_degree")),
            "sender_clustering": _float(en.get("sender_clustering")),
            "merchant_category": _text(en.get("merchant_category")),
            "merchant_risk_level": _text(en.get("merchant_risk_level")),
            "merchant_avg_transaction": _float(en.get("merchant_avg_transaction")),
        }
        yield {
            "transaction_id": tx["transaction_id"],
            "orig": tx["nameOrig"],
            "dest": tx["nameDest"],
            # Source timestamps are naive local time (Europe/Madrid); Neo4j needs an ISO string with zone
            "timestamp": tx["timestamp"].replace(" ", "T") + "[" + os.getenv("SOURCE_TIMEZONE", "Europe/Madrid") + "]",
            "props": {k: v for k, v in props.items() if v is not None},
        }


def load_transactions(session, sample_dir):
    rows = transaction_rows(sample_dir / "transactions.csv", sample_dir / "enrichment.csv")
    run_batches(session, schema.MERGE_TRANSACTIONS, rows, "Transaction")


def rebuild_aggregates(session):
    session.run(schema.DELETE_TRANSFERRED_TO).consume()
    session.run(schema.REBUILD_TRANSFERRED_TO).consume()
    log.info("TRANSFERRED_TO aggregates rebuilt")


def summary(session):
    nodes = {r["label"]: r["count"] for r in session.run(schema.SUMMARY_NODES)}
    rels = {r["type"]: r["count"] for r in session.run(schema.SUMMARY_RELS)}
    log.info("Nodes: %s", nodes)
    log.info("Relationships: %s", rels)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s", stream=sys.stdout)
    uri = _env("NEO4J_URI", "bolt://localhost:7687")
    auth = (_env("NEO4J_USER", "neo4j"), _env("NEO4J_PASSWORD", "aml-detect"))
    samples_dir = Path(_env("SAMPLES_DIR", "/data/samples"))
    directory_path = Path(_env("ACCOUNT_DIRECTORY", "/data/reference/account_directory.csv"))
    sample_dirs = [samples_dir / name.strip() for name in _env("GRAPH_SAMPLES", "").split(",") if name.strip()]
    reset = _bool(_env("GRAPH_RESET", "false"))

    for path in [directory_path, *(d / "transactions.csv" for d in sample_dirs), *(d / "enrichment.csv" for d in sample_dirs)]:
        if not path.exists():
            log.error("Missing input: %s", path)
            return 2

    driver = GraphDatabase.driver(uri, auth=auth)
    wait_for_neo4j(driver)
    started = time.monotonic()
    with driver.session() as session:
        if reset:
            log.info("GRAPH_RESET set: deleting every node and relationship")
            session.run(schema.RESET_GRAPH).consume()
        for statement in schema.CONSTRAINTS + schema.INDEXES:
            session.run(statement).consume()
        load_directory(session, directory_path)
        for sample_dir in sample_dirs:
            log.info("Loading sample %s", sample_dir.name)
            load_transactions(session, sample_dir)
        if sample_dirs:
            rebuild_aggregates(session)
        summary(session)
    driver.close()
    log.info("Graph load finished in %.1fs", time.monotonic() - started)
    return 0


if __name__ == "__main__":
    sys.exit(main())
