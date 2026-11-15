"""Especificacion de las colecciones de registro y conversion evento -> documento.

Cada colección que el persister puede alimentar se declara aquí con:

    id_field       campo del evento que pasa a ser `_id` (idempotencia por clave natural)
    date_fields    campos de primer nivel con fecha ISO-8601 que se guardan como fecha BSON,
                   para poder filtrar y ordenar por rango en MongoDB
    indexes        índices secundarios que se crean al arrancar (idempotente)
    version_field  None = registro inmutable (se inserta una vez y no se modifica).
                   Con valor = entidad versionada (los casos): cada mensaje es una
                   instantánea completa y sustituye a la guardada solo si su versión es
                   mayor, de modo que reentregas o desorden no hacen retroceder el estado.

Para persistir un topic nuevo basta con declarar aquí su colección y añadir la ruta
`topic=coleccion` a PERSIST_ROUTES.

Este módulo no depende de pymongo para poder probarse sin MongoDB.
"""
from dataclasses import dataclass
from datetime import datetime, timezone


@dataclass(frozen=True)
class CollectionSpec:
    id_field: str
    date_fields: tuple = ()
    indexes: tuple = ()  # ((("campo", 1), ("otro", -1)), ...)
    version_field: str = None


COLLECTIONS = {
    # Transacción enriquecida tal como circuló por transactions.enriched (transaction.enriched.v1)
    "transactions": CollectionSpec(
        id_field="transaction_id",
        date_fields=("timestamp", "enriched_at"),
        indexes=(
            (("nameOrig", 1), ("timestamp", -1)),
            (("nameDest", 1), ("timestamp", -1)),
            (("timestamp", -1),),
        ),
    ),
    # Detección emitida por el detector (detection.v1)
    "detections": CollectionSpec(
        id_field="detection_id",
        date_fields=("detected_at",),
        indexes=(
            (("account", 1), ("detected_at", -1)),
            (("typology", 1), ("detected_at", -1)),
            (("detected_at", -1),),
            (("evidence.transaction_id", 1),),
        ),
    ),
    # Alerta emitida por el alert-engine (alert.v1): una por detección
    "alerts": CollectionSpec(
        id_field="alert_id",
        date_fields=("occurred_at", "detected_at", "created_at"),
        indexes=(
            (("account", 1), ("occurred_at", -1)),
            (("case_id", 1),),
            (("priority", 1), ("created_at", -1)),
            (("typology", 1), ("created_at", -1)),
        ),
    ),
    # Caso de investigación (case.v1): instantánea versionada, la última versión prevalece
    "cases": CollectionSpec(
        id_field="case_id",
        date_fields=("opened_at", "updated_at", "first_activity_at", "last_activity_at"),
        indexes=(
            (("account", 1), ("last_activity_at", -1)),
            (("status", 1), ("priority", 1), ("updated_at", -1)),
            (("alert_ids", 1),),
        ),
        version_field="version",
    ),
}


class InvalidEvent(ValueError):
    """El mensaje no se puede convertir en documento (JSON inválido o sin clave)."""


def parse_datetime(value):
    """Fecha ISO-8601 -> datetime en UTC; devuelve el valor original si no es interpretable."""
    if not isinstance(value, str) or not value:
        return value
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return value
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


def to_document(spec, event, meta):
    """Construye el documento a insertar a partir del evento y su procedencia en Kafka."""
    if not isinstance(event, dict):
        raise InvalidEvent("event is not a JSON object")
    key = event.get(spec.id_field)
    if key in (None, ""):
        raise InvalidEvent(f"missing {spec.id_field}")
    document = dict(event)
    document["_id"] = str(key)
    for name in spec.date_fields:
        if name in document:
            document[name] = parse_datetime(document[name])
    document["_meta"] = meta
    return document
