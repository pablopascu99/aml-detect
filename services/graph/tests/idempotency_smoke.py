"""Smoke test: applying the same event repeatedly must create the Transaction once and never inflate aggregates."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from neo4j import GraphDatabase

from graph import schema
from graph.events import event_to_row

EVENT = {
    "transaction_id": "tx_test_dup", "timestamp": "2026-10-20T19:00:00+00:00", "type": "SEPA_CT", "amount": 10.0,
    "currency": "EUR", "category": "Food", "nameOrig": "ES0955127736731093837369", "nameDest": "PT12883903640536486306609",
    "oldbalanceOrg": 1, "newbalanceOrig": 0, "source": {"row_number": 1, "timestamp": "2025-10-20T19:00:00"},
    "enrichment": {
        "location": {"city": "Madrid", "region": "Comunidad de Madrid", "country": "ES", "postcode": "28001"},
        "counterparty": {"country": "PT", "is_eu": True, "is_high_risk_third_country": False},
        "is_cross_border": True, "merchant": None,
    },
}
AGG = ("MATCH (:Account {iban: $o})-[a:TRANSFERRED_TO]->(:Account {iban: $d}) RETURN a.count AS count, a.total_amount AS total")

driver = GraphDatabase.driver(sys.argv[1] if len(sys.argv) > 1 else "bolt://localhost:7687", auth=("neo4j", "aml-detect"))
with driver.session() as session:
    try:
        for attempt in range(3):
            record = session.execute_write(lambda tx: tx.run(schema.UPSERT_EVENTS, rows=[event_to_row(EVENT)]).single())
            print(f"run {attempt}: created={record['created'] if record else 0}")
        print("aggregate:", session.run(AGG, o=EVENT["nameOrig"], d=EVENT["nameDest"]).single().data())
    finally:
        session.run("MATCH (t:Transaction {transaction_id: $id}) DETACH DELETE t", id=EVENT["transaction_id"]).consume()
        session.run("MATCH (:Account {iban: $o})-[a:TRANSFERRED_TO]->(:Account {iban: $d}) DELETE a",
                    o=EVENT["nameOrig"], d=EVENT["nameDest"]).consume()
driver.close()
