from pymongo import ASCENDING, DESCENDING, MongoClient, UpdateOne


_DIRECTIONS = {1: ASCENDING, -1: DESCENDING}


class RecordStore:
    """Almacén de registros inmutables: cada documento se inserta una sola vez por `_id`."""

    def __init__(self, uri, database, server_selection_timeout_ms=5000):
        self.client = MongoClient(uri, serverSelectionTimeoutMS=server_selection_timeout_ms, tz_aware=True)
        self.db = self.client[database]

    def ping(self):
        self.client.admin.command("ping")

    def ensure_indexes(self, collection, spec):
        for keys in spec.indexes:
            self.db[collection].create_index([(name, _DIRECTIONS[order]) for name, order in keys])

    def count(self, collection):
        return self.db[collection].estimated_document_count()

    def insert_new(self, collection, documents):
        """Inserta los documentos cuyo `_id` no exista; los ya presentes no se modifican.

        Devuelve (insertados, duplicados). Un evento reentregado por Kafka cae en
        duplicados, de modo que la escritura es idempotente bajo at-least-once y el
        registro conserva la primera versión recibida.
        """
        if not documents:
            return 0, 0
        operations = [
            UpdateOne({"_id": doc["_id"]}, {"$setOnInsert": doc}, upsert=True) for doc in documents
        ]
        result = self.db[collection].bulk_write(operations, ordered=False)
        inserted = result.upserted_count
        return inserted, len(documents) - inserted

    def close(self):
        self.client.close()
