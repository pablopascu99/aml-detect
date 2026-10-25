import csv
from datetime import datetime, timezone
from pathlib import Path

from pymongo import MongoClient, ReplaceOne


def _float(value):
    return None if value in (None, "") else float(value)


def _int(value):
    return None if value in (None, "") else int(float(value))


def _bool(value):
    return None if value in (None, "") else value.strip().lower() == "true"


def _text(value):
    return None if value in (None, "") else value


def row_to_document(row, source_sample):
    """Shapes a flat enrichment.csv row into the nested document stored in MongoDB."""
    merchant = None
    if _text(row.get("merchant_id")):
        merchant = {
            "id": row["merchant_id"],
            "category": _text(row.get("merchant_category")),
            "risk_level": _text(row.get("merchant_risk_level")),
            "avg_transaction": _float(row.get("merchant_avg_transaction")),
        }
    return {
        "_id": row["transaction_id"],
        "location": {
            "city": _text(row.get("city")),
            "region": _text(row.get("region")),
            "country": _text(row.get("country")),
            "postcode": _text(row.get("postcode")),
        },
        "counterparty": {
            "country": _text(row.get("counterparty_country")),
            "is_eu": _bool(row.get("counterparty_is_eu")),
            "is_high_risk_third_country": _bool(row.get("counterparty_is_high_risk")),
        },
        "is_cross_border": _bool(row.get("is_cross_border")),
        "device": {
            "type": _text(row.get("device_type")),
            "os": _text(row.get("device_os")),
            "ip_address": _text(row.get("ip_address")),
        },
        "payment_method": _text(row.get("payment_method")),
        "risk_indicators": {
            "amount_vs_average": _float(row.get("amount_vs_average")),
            "customer_risk_score": _float(row.get("customer_risk_score")),
            "category_risk": _text(row.get("category_risk")),
            "risk_score": _float(row.get("risk_score")),
            "unusual_time": _bool(row.get("unusual_time")),
            "unusual_location": _bool(row.get("unusual_location")),
        },
        "network_metrics": {
            "sender_degree": _int(row.get("sender_degree")),
            "sender_clustering": _float(row.get("sender_clustering")),
        },
        "merchant": merchant,
        "_meta": {"source_sample": source_sample, "loaded_at": datetime.now(timezone.utc)},
    }


def read_documents(csv_path):
    source_sample = Path(csv_path).parent.name
    with open(csv_path, newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            yield row_to_document(row, source_sample)


class EnrichmentStore:
    def __init__(self, uri, database, collection, server_selection_timeout_ms=5000):
        self.client = MongoClient(uri, serverSelectionTimeoutMS=server_selection_timeout_ms)
        self.collection = self.client[database][collection]

    def ping(self):
        self.client.admin.command("ping")

    def count(self):
        return self.collection.estimated_document_count()

    def drop(self):
        self.collection.drop()

    def upsert_many(self, documents):
        operations = [ReplaceOne({"_id": doc["_id"]}, doc, upsert=True) for doc in documents]
        if not operations:
            return 0
        result = self.collection.bulk_write(operations, ordered=False)
        return result.upserted_count + result.modified_count

    def lookup(self, transaction_ids):
        """Returns {transaction_id: enrichment} without internal fields, for the ids that exist."""
        cursor = self.collection.find({"_id": {"$in": list(transaction_ids)}}, projection={"_meta": False})
        found = {}
        for doc in cursor:
            transaction_id = doc.pop("_id")
            found[transaction_id] = doc
        return found

    def close(self):
        self.client.close()
