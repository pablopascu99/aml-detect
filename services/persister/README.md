# persister

Sumidero de Kafka hacia MongoDB. Convierte en registro persistente lo que el sistema produce: las transacciones enriquecidas, las detecciones, las alertas y los casos del motor de alertas. Cada topic se vuelca en su colección de la base `aml`, junto a la colección de referencia `enrichment`.

```mermaid
flowchart LR
    T[[transactions.enriched]] --> P[persister]
    D[[detections.raw]] --> P
    A[[alerts]] --> P
    C[[cases]] --> P
    P --> MT[(aml.transactions)]
    P --> MD[(aml.detections)]
    P --> MA[(aml.alerts)]
    P --> MC[(aml.cases)]
```

## Por qué persistir en MongoDB

Kafka no es un almacén de registros: los topics retienen 7 días (`retention.ms` en [infra/kafka/topics.txt](../../infra/kafka/topics.txt)) y después los mensajes desaparecen.

- **Detecciones.** Hoy solo existían en `detections.raw`. Son el resultado que un analista revisa y debe poder justificar meses después: el AMLR (Reglamento (UE) 2024/1624) exige conservar la documentación de la vigilancia de operaciones durante cinco años. Persistirlas también resuelve la limitación de la interfaz, que relee el topic completo en cada recarga.
- **Transacciones enriquecidas.** Neo4j ya contiene cada transacción, pero como **proyección** para el análisis de grafo: atributos aplanados, aristas agregadas, sin los identificadores del evento. MongoDB guarda el **evento tal como circuló**, es el registro de auditoría de lo que vio el detector y sirve de fuente para reconstruir Neo4j o reevaluar reglas nuevas sobre el histórico cuando Kafka ya lo haya purgado. No duplica el inventario `enrichment`: ese es el dato de referencia que consulta el enricher; `transactions` es el resultado de aplicarlo.

Se implementa como servicio independiente y no dentro del enricher o del detector porque la escritura en el registro es una responsabilidad distinta del procesamiento: el detector no depende de MongoDB, una caída de MongoDB no detiene la detección (el persister retoma desde su offset) y añadir un topic nuevo no obliga a tocar el productor.

## Colecciones

| Colección | Topic | `_id` | Fechas BSON | Índices |
|---|---|---|---|---|
| `transactions` | `transactions.enriched` | `transaction_id` | `timestamp`, `enriched_at` | `(nameOrig, timestamp)`, `(nameDest, timestamp)`, `timestamp` |
| `detections` | `detections.raw` | `detection_id` | `detected_at` | `(account, detected_at)`, `(typology, detected_at)`, `detected_at`, `evidence.transaction_id` |
| `alerts` | `alerts` | `alert_id` | `occurred_at`, `detected_at`, `created_at` | `(account, occurred_at)`, `case_id`, `(priority, created_at)`, `(typology, created_at)` |
| `cases` | `cases` | `case_id` | `opened_at`, `updated_at`, `first_activity_at`, `last_activity_at` | `(account, last_activity_at)`, `(status, priority, updated_at)`, `alert_ids` |

Hay dos modos de escritura, que se declaran por colección en [persister/documents.py](persister/documents.py):

| Modo | Colecciones | Comportamiento |
|---|---|---|
| Registro inmutable | `transactions`, `detections`, `alerts` | `$setOnInsert` por `_id`: se guarda la primera versión recibida y no se modifica nunca |
| Entidad versionada (`version_field`) | `cases` | Cada mensaje es una instantánea completa del caso. Se sustituye la guardada solo si la versión entrante es mayor (`ReplaceOne` con filtro `version < entrante`); una versión igual o menor se cuenta como obsoleta |

Un caso cambia cada vez que se le suma una alerta, así que no puede tratarse como registro inmutable; pero tampoco basta con sobrescribir, porque una reentrega o un reproceso harían retroceder el caso a una versión anterior. Comparar versiones hace la escritura idempotente e insensible al orden.

El documento es el evento íntegro (`transaction.enriched.v1`, `detection.v1`, `alert.v1` o `case.v1`, ver el README raíz, [services/detector/README.md](../detector/README.md) y [services/alert-engine/README.md](../alert-engine/README.md)) con tres cambios:

- `_id` es la clave natural del evento.
- Las fechas de primer nivel se guardan como fecha BSON en UTC para poder filtrar por rango; las anidadas (`source.timestamp`, `evidence.primera_operacion`…) se mantienen como texto.
- Se añade `_meta` con la procedencia: `topic`, `partition`, `offset`, `schema` (cabecera Kafka) y `persisted_at`.

```json
{
  "_id": "det_b3dd26986d99",
  "detection_id": "det_b3dd26986d99",
  "typology": "structuring",
  "severity": "medium",
  "account": "IT9698430201877036534789729",
  "detected_at": { "$date": "2026-11-14T19:51:03.704Z" },
  "rule": "structuring.v1",
  "evidence": { "transaction_id": "tx_0000076666", "amount": 8200.75, "importe_acumulado": 10392.52, "...": "..." },
  "_meta": { "topic": "detections.raw", "partition": 1, "offset": 10, "schema": "detection.v1", "persisted_at": { "$date": "2026-11-15T17:54:53.548Z" } }
}
```

## Garantías

- **At-least-once.** Lee lotes (`BATCH_SIZE`), hace una escritura `bulk_write` por colección y lote, y solo entonces confirma el offset.
- **Idempotente.** En los registros inmutables, un mensaje reentregado no duplica ni modifica nada. En los casos, una versión repetida o anterior no sobrescribe la guardada. Verificado reprocesando los topics completos tras una ingesta de `dev_week`: 42 116 mensajes, 0 inserciones, recuentos idénticos.
- Un mensaje que no es JSON o no trae la clave se registra en el log y se salta (`skipped`); en `transactions.enriched` no debería ocurrir porque el enricher ya los desvía a su DLQ.
- Al arrancar por primera vez (consumer group nuevo, `auto.offset.reset=earliest`) vuelca todo lo que aún retengan los topics.

## Variables

| Variable | Por defecto | Significado |
|---|---|---|
| `PERSIST_ROUTES` | `transactions.enriched=transactions,detections.raw=detections,alerts=alerts,cases=cases` | Rutas `topic=colección` separadas por comas |
| `CONSUMER_GROUP` | `persister` | Grupo de consumo |
| `BATCH_SIZE` | `500` | Mensajes por lote (`PERSISTER_BATCH_SIZE` en `.env`) |
| `MONGO_URI` / `MONGO_DB` | `mongodb://mongo:27017` / `aml` | Destino |
| `LOG_EVERY` | `1000` | Frecuencia de registro de progreso |

## Añadir otro topic

1. Declarar la colección en [persister/documents.py](persister/documents.py): `CollectionSpec(id_field=..., date_fields=(...), indexes=(...))`, con `version_field=...` si el topic publica instantáneas versionadas en lugar de registros.
2. Añadir la ruta `topic=colección` a `PERSIST_ROUTES`.
3. `docker compose up -d --build persister`.

## Operación

```bash
docker compose up -d --build persister
docker compose logs -f persister          # processed / inserted / dup / skipped

# Reprocesar los topics desde el inicio (idempotente)
docker compose stop persister
docker exec aml-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --group persister --reset-offsets --to-earliest --all-topics --execute
docker compose start persister
```

Ejecución local y tests:

```bash
cd services/persister
pip install -r requirements.txt pytest
python -m pytest tests
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 MONGO_URI=mongodb://localhost:27017 python -m persister.main
```

## Limitaciones

- Sin política de caducidad: las colecciones crecen indefinidamente. Para el prototipo es lo deseable (registro); en producción se añadiría un índice TTL o archivado acorde al plazo legal de conservación.
- Solo persiste lo que siga en Kafka cuando el servicio arranca: si estuvo parado más de la retención del topic, ese hueco no se recupera.
