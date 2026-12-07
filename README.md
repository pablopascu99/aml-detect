# aml-detect

Plataforma de detección AML basada en microservicios sobre Kafka, diseñada para el marco europeo (AMLR / AMLA). Este repositorio contiene la infraestructura (Kafka + UI, MongoDB + UI, Neo4j), el inyector de transacciones en streaming, el motor de enriquecimiento, el grafo, el detector de tipologías, el motor de alertas y casos, el registro persistente en MongoDB, la interfaz gráfica y los datos de muestra. El dataset es sintético y está europeizado: IBAN, raíles SEPA, importes en EUR y países UE / terceros países de alto riesgo (ver [source/README.md](source/README.md) §8). Deriva de AMLNet v2.0 (Huda et al., Zenodo, [10.5281/zenodo.21237971](https://doi.org/10.5281/zenodo.21237971)), licencia CC BY-NC 4.0: ver [Dataset](#dataset).

```mermaid
flowchart LR
    S[(samples/*/transactions.csv)] --> I[injector]
    I -->|JSON, key=nameOrig| T[[transactions.raw]]
    T --> E[enricher]
    M[(MongoDB aml.enrichment)] --> E
    SE[(samples/*/enrichment.csv)] -->|mongo-seed| M
    E -->|encontrado| T2[[transactions.enriched]]
    E -->|no encontrado / inválido| DLQ[[transactions.enriched.dlq]]
    SE -->|neo4j-seed: cuentas y geografía| G[(Neo4j<br/>grafo de cuentas y transacciones)]
    T2 -->|graph-loader| G
    T2 --> D[detector]
    D --> DR[[detections.raw]]
    DR --> AE[alert-engine]
    AE --> A[[alerts]]
    AE --> CS[[cases<br/>compactado]]
    A & CS -->|graph-loader| G
    T2 -->|persister| MR[(MongoDB<br/>aml.transactions · aml.detections<br/>aml.alerts · aml.cases)]
    DR -->|persister| MR
    A & CS -->|persister| MR
    MR --> GUI[gui :8501]
    G --> GUI
    UI[Kafbat UI :8080] --- K{{Kafka :9092}}
    MUI[Mongo Express :8081] --- M
    MUI --- MR
    NB[Neo4j Browser :7474] --- G
```

## Estructura

```text
docker-compose.yml        # Kafka (KRaft), topics, Kafbat UI, MongoDB, Mongo Express, seed, enricher, Neo4j, neo4j-seed, graph-loader, detector, alert-engine, persister, gui, injector
.env.example              # parámetros de los servicios
infra/kafka/topics.txt    # topics declarados (uno por línea)
services/injector/        # publica las transacciones en transactions.raw
services/enricher/        # consume transactions.raw, enriquece desde MongoDB y publica en transactions.enriched
services/detector/        # reglas AML sobre transactions.enriched; publica detections.raw (ver services/detector/README.md)
services/alert-engine/    # alertas priorizadas por detección y casos (tickets) por correlación (ver services/alert-engine/README.md)
services/persister/       # registro en MongoDB de transacciones, detecciones, alertas y casos (ver services/persister/README.md)
services/gui/             # interfaz gráfica (Streamlit): casos, alertas explicadas, cuentas, reglas y evaluación
services/graph/           # esquema Neo4j, graph-loader (streaming) y seed de referencia (ver services/graph/README.md)
samples/                  # recortes ligeros del dataset (ver source/README.md §9)
source/                   # preparación y europeización del dataset completo (no versionado salvo scripts y reference/)
```

## Arranque

```bash
docker compose up -d                          # todo salvo el inyector: kafka, topics, UIs, mongo + seed, enricher, neo4j + seed, graph-loader, detector, alert-engine, persister, gui
docker compose --profile inject up injector   # lanza el inyector con la config de .env
```

- Kafbat UI: <http://localhost:8080> (cluster `aml-local`).
- Mongo Express: <http://localhost:8081> (base `aml`; colecciones `enrichment`, `transactions`, `detections`, `alerts` y `cases`).
- Neo4j Browser: <http://localhost:7474> (`neo4j` / `aml-detect`).
- Interfaz gráfica: <http://localhost:8501> (ver [services/gui/README.md](services/gui/README.md)).
- Kafka desde el host: `localhost:9092`. Desde otros contenedores de la red `aml-net`: `kafka:29092`. MongoDB: `localhost:27017` / `mongo:27017`. Neo4j Bolt: `localhost:7687` / `neo4j:7687`.
- Datos persistidos en los volúmenes `kafka-data`, `mongo-data` y `neo4j-data`. Para borrarlos y repetir desde cero usa `docker compose --profile inject down -v`: sin `--profile inject`, `down` no elimina el contenedor del inyector, que queda apuntando a una red que ya no existe y el siguiente `up injector` falla con `network … not found`.

## Topics

Se declaran en [infra/kafka/topics.txt](infra/kafka/topics.txt) y los crea el servicio `kafka-init` de forma idempotente (`--if-not-exists`). La autocreación de topics está desactivada en el broker, así que cualquier topic nuevo debe añadirse ahí y aplicarse con `docker compose up kafka-init`.

| Topic | Particiones | Clave | Productor | Descripción |
|---|---|---|---|---|
| `transactions.raw` | 6 | `nameOrig` | injector | Transacciones tal como llegan, sin enriquecer |
| `transactions.enriched` | 6 | `nameOrig` | enricher | Transacción original + bloque `enrichment` |
| `transactions.enriched.dlq` | 1 | `nameOrig` | enricher | Eventos que no se pudieron enriquecer (retención 30 días) |
| `detections.raw` | 6 | `account` | detector | Detecciones `detection.v1` (ver [services/detector/README.md](services/detector/README.md)) |
| `alerts` | 6 | `account` | alert-engine | Alertas `alert.v1`: una por detección, con prioridad y factores de riesgo |
| `cases` | 6 | `case_id` | alert-engine | Casos `case.v1` (instantáneas versionadas). **Compactado**: es el changelog del que el motor reconstruye su estado |

Convención propuesta para los siguientes: `features.account`, `alerts.dlq`.

Los topics retienen 7 días (30 la DLQ): son transporte, no almacenamiento. Lo que debe conservarse se vuelca a MongoDB (ver [Persistencia](#persistencia-mongodb)). La excepción es `cases`, que conserva indefinidamente la última versión de cada caso porque de ella depende el estado del motor de alertas.

## Persistencia (MongoDB)

Base `aml`. Cada colección tiene un único escritor:

| Colección | Escritor | Contenido | `_id` | Naturaleza |
|---|---|---|---|---|
| `enrichment` | `mongo-seed` (batch) | Inventario de enriquecimiento por transacción, leído por el enricher | `transaction_id` | Dato de referencia (entrada) |
| `transactions` | `persister` (streaming) | Evento `transaction.enriched.v1` íntegro, tal como circuló | `transaction_id` | Registro (salida), inmutable |
| `detections` | `persister` (streaming) | Evento `detection.v1` íntegro | `detection_id` | Registro (salida), inmutable |
| `alerts` | `persister` (streaming) | Evento `alert.v1` íntegro | `alert_id` | Registro (salida), inmutable |
| `cases` | `persister` (streaming) | Última versión de cada caso `case.v1`: fundamento, cronología, prioridad | `case_id` | Entidad versionada: prevalece la versión más alta |

Reparto con Neo4j: MongoDB conserva los **eventos** como registro de auditoría (qué vio y qué emitió el sistema, con su procedencia en Kafka); Neo4j es una **proyección** de las mismas transacciones, alertas y casos optimizada para recorrer relaciones entre cuentas, y se puede reconstruir desde MongoDB. La cronología completa de un caso (lista de alertas con su descripción) solo está en MongoDB: Neo4j no admite listas de mapas como propiedad y la sustituye por las relaciones `(:Case)-[:INCLUDES]->(:Alert)`. Las fechas de primer nivel se guardan como fecha BSON en UTC y cada documento lleva `_meta` con `topic`, `partition`, `offset`, `schema` y `persisted_at`.

La escritura es at-least-once e idempotente: los registros se insertan una sola vez por `_id` (`$setOnInsert`) y los casos solo se sustituyen por una versión mayor, de modo que reprocesar un topic no duplica ni hace retroceder nada. Esquema completo, índices y operación en [services/persister/README.md](services/persister/README.md).

```js
// Mongo Express o mongosh: cola de trabajo del analista, el ticket completo y sus piezas
db.cases.find({ status: "escalated" }).sort({ risk_score: -1, updated_at: -1 })
db.cases.findOne({ _id: "case_f480ad892fd6" }, { summary: 1, rationale: 1, recommended_action: 1 })
db.alerts.find({ case_id: "case_f480ad892fd6" }).sort({ occurred_at: 1 })
db.transactions.findOne({ _id: "tx_0000002584" })
```

## Motor de alertas

Cada detección se convierte en una **alerta** con fase del ciclo de blanqueo, factores de riesgo explicados, puntuación y prioridad, y las alertas de una misma cuenta se correlacionan en un **caso**: el ticket que revisa el analista, con el fundamento redactado, la cronología y la acción recomendada. La prioridad del caso crece cuando la cuenta activa tipologías distintas (colocación, estratificación, integración), que es la señal que mejor separa el blanqueo de la operativa normal en este conjunto. Diseño, esquemas, validación y limitaciones en [services/alert-engine/README.md](services/alert-engine/README.md).

> **Reproducción acelerada y reglas con ventana.** Los modos `rate` y `accelerated` del inyector reescriben `timestamp` comprimiendo el tiempo, y el detector y el motor de alertas miden sus ventanas sobre ese campo. En esos modos las ventanas (48 h, 72 h, 30 días) abarcan mucho más tráfico del dataset del que abarcarían en tiempo real y el número de detecciones y la agrupación en casos difieren de los valores de referencia, que se calculan con las fechas originales. Solo `realtime` reproduce esos valores.

## Injector

Lee `samples/<SAMPLE>/transactions.csv` (ya ordenado cronológicamente) y publica un evento JSON por transacción. Solo publica la capa `transactions`; `enrichment` lo aplicará otro servicio y `labels` nunca entra en el stream.

### Evento (`schema: transaction.raw.v1` en cabecera)

```json
{
  "transaction_id": "tx_0000050761",
  "timestamp": "2026-10-16T09:12:03.512+00:00",
  "type": "SEPA_CT",
  "amount": 1532.4,
  "currency": "EUR",
  "category": "Housing",
  "nameOrig": "ES0955127736731093837369",
  "nameDest": "PT12883903640536486306609",
  "oldbalanceOrg": 10000.0,
  "newbalanceOrig": 8467.6,
  "source": { "row_number": 50763, "timestamp": "2025-10-20T00:00:14" }
}
```

`type` toma los valores `SEPA_CT`, `SEPA_INST`, `SEPA_DD`, `CARD_POS`, `CARD_DEBIT`, `CASH_WITHDRAWAL`, `PAYMENT`. `nameOrig`/`nameDest` son IBAN sintéticos (o `CC-` + dígitos en países sin IBAN); la clave de partición sigue siendo `nameOrig`.

`timestamp` es el instante de emisión (rebasado al reloj actual); el original queda en `source.timestamp` para trazabilidad. El timestamp del registro Kafka coincide con `timestamp`.

### Modos de replay

| `REPLAY_MODE` | Comportamiento | Cuándo usarlo |
|---|---|---|
| `rate` | `EVENTS_PER_SECOND` eventos/seg, espaciado uniforme | Pruebas de carga y funcionales predecibles |
| `accelerated` | Conserva los huecos entre transacciones originales divididos por `SPEED_FACTOR` | Reproducir la forma real del tráfico (picos diarios, noches) comprimido en minutos |
| `realtime` | Velocidad 1x: cada transacción se emite cuando el reloj llega a su fecha/hora del dataset desplazada al calendario actual | Simular producción: el sistema recibe hoy lo que el banco recibió "hace un año" a la misma hora |

Referencia: `dev_week` son 42k eventos ≈ 14 min a 50 ev/s, o ≈ 10 min a factor 1000. En `rate` y `accelerated` el tiempo se comprime, así que una ventana "24h" del dataset equivale a 86 s a factor 1000. En `realtime` no hay compresión: un día de datos tarda un día.

### Modo `realtime` (simulación de producción)

**Qué hace.** El dataset va del 2025-10-13 al 2026-04-13. El inyector suma N años enteros a cada timestamp (por defecto N se calcula solo) y espera a que el reloj llegue a ese instante para publicar. Ejemplo: si hoy es 2026-10-16 y son las 13:05:02 (hora de Madrid), en ese momento se publica la transacción cuyo `timestamp` del dataset es `2025-10-16 13:05:02`. El evento sale con `timestamp = 2026-10-16T13:05:02+02:00` y el original en `source.timestamp`.

**Cómo lanzarlo.**

```bash
# 1. Asegúrate de que el recorte cubre la fecha de hoy (ver manifest.json; se regenera cada semana)
cat samples/realtime_week/manifest.json

# 2. En .env
REPLAY_MODE=realtime
SAMPLE=realtime_week

# 3. Lanza el inyector en segundo plano y déjalo correr
docker compose --profile inject up -d injector
docker compose logs -f injector
```

Al arrancar verás dos líneas clave:

```text
Realtime mapping: source +1 year(s) +0 day(s), timezone=Europe/Madrid, past events=skip
Skipped 23410 past events; first live event scheduled at 2026-10-16T13:05:02+02:00
```

**Qué datos usar.** `samples/realtime_week` es una ventana rodante de 7 días que empieza en (hoy − 1 año).

> **Limitación: el recorte versionado caduca.** El `realtime_week` del repositorio se generó el 19 de octubre de 2026 y cubre del 2025-10-19 al 2025-10-25 del dataset, así que en modo `realtime` solo emite eventos entre el 19 y el 25 de octubre de 2026; fuera de esas fechas el inyector salta todos los eventos y termina con `sent=0`. No es un fallo: el recorte es una ventana fija sobre un dataset que en tiempo real avanza a 1x. Para usar el modo `realtime` otro día hay que regenerar el recorte desde el dataset original (ver [samples/LICENSE.md](samples/LICENSE.md#reproducir-los-datos-desde-la-fuente)) o apuntar `DATA_FILE` al dataset completo. Los modos `rate` y `accelerated` (el por defecto es `rate`) funcionan con cualquier recorte y no dependen de la fecha.

Quien tenga el dataset completo (`source/transactions/`, no versionado) la regenera y la sube con `python source/make_samples.py`; si la ventana ya no cubre la fecha actual el inyector saltará todos los eventos y terminará con `sent=0`. Cualquier otro recorte vale si contiene la fecha de hoy menos N años (por ejemplo `dev_week` servirá del 20 al 26 de octubre de 2026; `laundering_cases` cubre todo el rango pero con poca densidad). Para el dataset completo, `DATA_FILE=/ruta/transactions.csv`.

**Variables específicas.**

| Variable | Por defecto | Significado |
|---|---|---|
| `TIME_SHIFT_YEARS` | `auto` | Años que se suman al dataset. `auto` elige el menor N ≥ 1 que deja el final del fichero en el futuro (hoy: 1; a partir de mayo de 2027: 2). Un entero fijo fuerza el valor. |
| `TIME_SHIFT_DAYS` | `0` | Días extra. Con `-1`, el 2025-10-16 (jueves) cae en 2026-10-15 (jueves): usa esto si tus reglas dependen del día de la semana. |
| `SOURCE_TIMEZONE` | `Europe/Madrid` | Zona en la que se interpretan las horas del dataset. Con `UTC`, el 13:05 del dataset saldría a las 15:05 de Madrid en octubre. |
| `REALTIME_PAST_EVENTS` | `skip` | Qué hacer al arrancar con lo que ya debería haber salido: `skip` lo ignora (comportamiento de producción); `emit` lo vuelca de golpe y después continúa en tiempo real (útil para que el sistema arranque con contexto del día). |

Notas: `LOOP` se ignora en este modo; `MAX_EVENTS` cuenta solo eventos emitidos, no saltados; al terminar el fichero el contenedor sale con código 0 (usa `restart: unless-stopped` o relanza tras regenerar el recorte). El inyector respeta `SIGTERM` incluso durante esperas largas, así que `docker compose stop injector` es seguro.

### Variables

Ver [.env.example](.env.example). `MAX_EVENTS` limita el número de eventos (útil para smoke tests), `LOOP=true` reinicia el replay al terminar. Para un fichero arbitrario usa `DATA_FILE=/ruta/transactions.csv`.

Ejecución local sin Docker (Kafka ya levantado):

```bash
cd services/injector
pip install -r requirements.txt
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 SAMPLES_DIR=../../samples SAMPLE=smoke_day python -m injector.main
```

## Enricher

Consume `transactions.raw`, busca el `transaction_id` en MongoDB (`aml.enrichment`) y publica el evento original con un bloque `enrichment` en `transactions.enriched`. Es stateless: se puede escalar con `docker compose up -d --scale enricher=3` (consumer group `enricher`, hasta 6 instancias útiles por las 6 particiones). La clave del mensaje se conserva, así que el orden por cuenta se mantiene.

### Datos de referencia (MongoDB)

El job `mongo-seed` carga todos los `samples/*/enrichment.csv` en la colección `enrichment` con upsert por `_id = transaction_id`; es idempotente y se ejecuta en cada `docker compose up`. Si añades o regeneras un recorte, basta con `docker compose up mongo-seed`; tras regenerar el dataset entero usa `SEED_DROP_FIRST=true docker compose up mongo-seed` para eliminar documentos obsoletos. El documento conserva la estructura anidada del `metadata` original más la dimensión geográfica europea:

```json
{
  "_id": "tx_0000031504",
  "location": { "city": "Cork", "region": "Munster", "country": "IE", "postcode": "T12 I8H7" },
  "counterparty": { "country": "CH", "is_eu": false, "is_high_risk_third_country": false },
  "is_cross_border": true,
  "device": { "type": "Mobile", "os": "Android", "ip_address": "142.199.240.217" },
  "payment_method": "IBAN",
  "risk_indicators": { "amount_vs_average": 0.18, "customer_risk_score": 100.0, "category_risk": "medium", "risk_score": 68.28, "unusual_time": false, "unusual_location": false },
  "network_metrics": { "sender_degree": 49, "sender_clustering": 0.0 },
  "merchant": null,
  "_meta": { "source_sample": "smoke_day", "loaded_at": "..." }
}
```

`location` es la residencia de la cuenta origen (fija por cuenta); `counterparty` describe la cuenta destino, con `is_high_risk_third_country` según la lista de la Comisión ([source/reference/high_risk_third_countries.txt](source/reference/high_risk_third_countries.txt)). `merchant` es `null` en ~73% de las transacciones. `_meta` no se propaga al evento.

### Evento (`schema: transaction.enriched.v1` en cabecera)

El evento de `transactions.raw` íntegro más:

```json
{
  "...": "campos de transaction.raw.v1",
  "enrichment": { "location": {}, "counterparty": {}, "is_cross_border": true, "device": {}, "payment_method": "", "risk_indicators": {}, "network_metrics": {}, "merchant": null },
  "enriched_at": "2026-10-16T16:40:12.345+00:00"
}
```

### Dead letter queue

Un evento va a `transactions.enriched.dlq` (y **no** a `transactions.enriched`) cuando no hay documento para su `transaction_id` (`reason: enrichment_not_found`, típico al inyectar un fichero fuera de `samples/` sin haber cargado su enrichment) o cuando el payload no es JSON válido / no tiene `transaction_id` (`reason: invalid_event`). El mensaje DLQ incluye `reason`, `detail`, `source` (topic/partición/offset) y `original` (el evento tal cual), con cabecera `reason` para filtrar en Kafka UI.

### Garantías

At-least-once: lee lotes (`BATCH_SIZE`, por defecto 500), hace una sola consulta `$in` a MongoDB por lote, produce, espera la confirmación de todas las escrituras y solo entonces hace commit del offset. Si el servicio cae a mitad de un lote, ese lote se reprocesa y puede duplicar eventos en `transactions.enriched`: **los consumidores aguas abajo deben ser idempotentes por `transaction_id`**.

### Variables

| Variable | Por defecto | Significado |
|---|---|---|
| `INPUT_TOPIC` / `OUTPUT_TOPIC` / `DLQ_TOPIC` | `transactions.raw` / `transactions.enriched` / `transactions.enriched.dlq` | Topics |
| `CONSUMER_GROUP` | `enricher` | Grupo de consumo |
| `BATCH_SIZE` | `500` | Mensajes por lote (una consulta a Mongo por lote) |
| `MONGO_URI` / `MONGO_DB` / `MONGO_COLLECTION` | `mongodb://mongo:27017` / `aml` / `enrichment` | Almacén de referencia |
| `ENRICHMENT_GLOB` (solo seed) | `/data/samples/*/enrichment.csv` | Ficheros a cargar |

## Grafo (Neo4j)

Base sobre la que trabajará el detector de tipologías. Modelo híbrido: `(:Account)-[:SENT]->(:Transaction)-[:TO]->(:Account)` con todos los atributos de la transacción y el enriquecimiento, más la arista agregada `(:Account)-[:TRANSFERRED_TO {count, total_amount, first_at, last_at}]->(:Account)` para caminos y ciclos; geografía en `(:Account)-[:LOCATED_IN]->(:City)-[:IN_COUNTRY]->(:Country)`; y la capa de investigación `(:Case)-[:INCLUDES]->(:Alert)-[:TRIGGERED_BY]->(:Transaction)`, con `(:Alert)-[:ON_ACCOUNT]->(:Account)` y `(:Case)-[:CONCERNS]->(:Account)`. Neo4j 5.26 con APOC y Graph Data Science.

Se alimenta en **streaming**: `graph-loader` consume `transactions.enriched`, `alerts` y `cases` y aplica un upsert idempotente por lotes (at-least-once sin duplicados ni agregados inflados, ~1.000 ev/s). El job `neo4j-seed` carga los datos de referencia (cuentas y geografía del directorio) y, opcionalmente, recortes en batch para desarrollo offline (`GRAPH_SAMPLES`).

Modelo, decisiones, proceso de carga y consultas por tipología: [services/graph/README.md](services/graph/README.md).

## Dataset

**Origen.** Los datos derivan de *AMLNet – Synthetic Anti-Money Laundering Benchmark Dataset, Version 2.0* (Huda, S. et al., Zenodo, 2026, DOI [10.5281/zenodo.21237971](https://doi.org/10.5281/zenodo.21237971)), un dataset bancario íntegramente sintético con transacciones de blanqueo etiquetadas por tipología.

**Licencia.** AMLNet se publica bajo [CC BY-NC 4.0](https://creativecommons.org/licenses/by-nc/4.0/): permite redistribuir y adaptar los datos con atribución y sin fines comerciales. Los recortes de `samples/` y el directorio de `source/reference/` son obras derivadas (normalizadas y europeizadas) y se distribuyen bajo la misma licencia; el detalle de las modificaciones y la cita están en [samples/LICENSE.md](samples/LICENSE.md). El fichero original (~765 MB) y las capas completas no se suben al repositorio.

**Qué incluye el repositorio.** Todo lo que el sistema necesita para ejecutarse: los cuatro recortes de `samples/` (~53 MB) y `source/reference/`. Tras clonar, `docker compose up -d` y `docker compose --profile inject up injector` funcionan sin descargar nada más. El dataset completo solo hace falta para regenerar los recortes (por ejemplo `realtime_week`, ver [Modo realtime](#modo-realtime-simulación-de-producción)) o para reproducir sobre todo el histórico.

La preparación del dataset completo y la generación de los recortes están documentadas en [source/README.md](source/README.md).
