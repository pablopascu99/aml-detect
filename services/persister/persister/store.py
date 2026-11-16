from pymongo import ASCENDING, DESCENDING, MongoClient, ReplaceOne, UpdateOne
from pymongo.errors import BulkWriteError

DUPLICATE_KEY = 11000


_DIRECTIONS = {1: ASCENDING, -1: DESCENDING}


class RecordStore:
    """Almacén de registros: inmutables (insert_new) o versionados (upsert_latest)."""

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

    def upsert_latest(self, collection, documents, version_field):
        """Guarda cada instantánea solo si es más nueva que la almacenada.

        El filtro exige `_id` igual y versión menor; si ya existe una versión igual o
        mayor, el filtro no encuentra nada, el upsert intenta insertar un `_id` repetido
        y MongoDB lo rechaza con clave duplicada, que aquí se cuenta como obsoleta.
        Devuelve (escritas, obsoletas).
        """
        if not documents:
            return 0, 0
        latest = {}
        for doc in documents:  # dentro del lote solo interesa la versión más alta de cada caso
            kept = latest.get(doc["_id"])
            if kept is None or doc[version_field] > kept[version_field]:
                latest[doc["_id"]] = doc
        operations = [
            ReplaceOne({"_id": doc["_id"], version_field: {"$lt": doc[version_field]}}, doc, upsert=True)
            for doc in latest.values()
        ]
        try:
            result = self.db[collection].bulk_write(operations, ordered=False)
            written = result.upserted_count + result.modified_count
        except BulkWriteError as error:
            details = error.details
            other = [e for e in details.get("writeErrors", []) if e.get("code") != DUPLICATE_KEY]
            if other:
                raise
            written = details.get("nUpserted", 0) + details.get("nModified", 0)
        return written, len(documents) - written

    def close(self):
        self.client.close()
