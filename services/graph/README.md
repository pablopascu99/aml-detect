# Grafo AML en Neo4j

Base de datos de grafos de la plataforma: la red de cuentas y transacciones sobre la que se investigan las tipologías (layering, structuring, integration) y, encima, la capa de investigación con las alertas y los casos del motor de alertas. Este directorio contiene el esquema ([graph/schema.py](graph/schema.py)), el consumidor de streaming que mantiene el grafo al día ([graph/loader.py](graph/loader.py)), el cargador batch de datos de referencia ([graph/seed.py](graph/seed.py)) y consultas de validación ([cypher/](cypher/)).

El grafo se alimenta de dos fuentes:

| Fuente | Servicio | Qué carga | Cuándo |
|---|---|---|---|
| `source/reference/account_directory.csv` | `neo4j-seed` (job) | Países, ciudades y las 11.000 cuentas con su ubicación | Cada `docker compose up`; idempotente |
| Topic `transactions.enriched` | `graph-loader` (consumidor) | Transacciones, `SENT`/`TO` y los agregados `TRANSFERRED_TO` | Continuamente, según llegan |
| Topics `alerts` y `cases` | `graph-loader` (consumidor) | Alertas y casos del `alert-engine`, enlazados con cuentas y transacciones | Continuamente, según llegan |

El seed también puede cargar recortes de `samples/` en batch (`GRAPH_SAMPLES`), pensado solo para desarrollo offline del detector.

## 1. Modelo

```mermaid
graph LR
    A1[Account<br/>Customer] -->|SENT| T[Transaction]
    T -->|TO| A2[Account<br/>Customer / Merchant]
    A1 -.->|TRANSFERRED_TO<br/>count, total_amount, first_at, last_at| A2
    A1 -->|LOCATED_IN| C1[City]
    A2 -->|LOCATED_IN| C2[City]
    C1 -->|IN_COUNTRY| P1[Country]
    C2 -->|IN_COUNTRY| P2[Country]
    K[Case] -->|INCLUDES| AL[Alert]
    AL -->|TRIGGERED_BY| T
    AL -->|ON_ACCOUNT| A1
    K -->|CONCERNS| A1
```

### Nodos

| Etiqueta | Clave | Propiedades | Origen |
|---|---|---|---|
| `Country` | `code` (ISO-3166-2) | `is_eu`, `is_high_risk_third_country` | `source/reference/account_directory.csv` |
| `City` | `key` = `país\|ciudad` | `name`, `region`, `country` | ídem |
| `Account` + `Customer` o `Merchant` | `iban` | `kind`, `country`, `postcode`, `community` (comunidad Louvain usada en la europeización) | ídem |
| `Transaction` | `transaction_id` | `timestamp` (datetime con zona), `source_timestamp` (fecha original del dataset), `type`, `amount`, `currency`, `category`, `oldbalance_orig`, `newbalance_orig`, `payment_method`, `is_cross_border`, `counterparty_is_eu`, `counterparty_is_high_risk`, `device_type`, `device_os`, `ip_address`, `amount_vs_average`, `customer_risk_score`, `category_risk`, `risk_score`, `unusual_time`, `unusual_location`, `sender_degree`, `sender_clustering`, `merchant_category`, `merchant_risk_level`, `merchant_avg_transaction` | `transactions.enriched` (o `samples/<x>/transactions.csv` + `enrichment.csv` en batch) |
| `Alert` | `alert_id` | `detection_id`, `typology`, `aml_stage`, `rule`, `severity`, `risk_score`, `priority`, `risk_factors` (nombres), `amount`, `case_id`, `occurred_at`, `created_at` | `alerts` |
| `Case` | `case_id` | `version`, `account`, `status`, `priority`, `risk_score`, `alert_count`, `typologies`, `aml_stages`, `amount_flagged`, `risk_factors` (nombres), `summary`, `rationale` (párrafos del fundamento), `recommended_action`, `opened_at`, `updated_at`, `first_activity_at`, `last_activity_at` | `cases` |

### Relaciones

| Tipo | De → A | Propiedades | Para qué |
|---|---|---|---|
| `SENT` | `Account` → `Transaction` | — | Quién origina |
| `TO` | `Transaction` → `Account` | — | Quién recibe |
| `TRANSFERRED_TO` | `Account` → `Account` | `count`, `total_amount`, `first_at`, `last_at`, `cross_border_count` | Arista agregada: caminos, ciclos, fan-in/fan-out sin pasar por los nodos `Transaction` |
| `LOCATED_IN` | `Account` → `City` | — | Riesgo geográfico |
| `IN_COUNTRY` | `City` → `Country` | — | Riesgo geográfico |
| `ON_ACCOUNT` | `Alert` → `Account` | — | Cuenta señalada |
| `TRIGGERED_BY` | `Alert` → `Transaction` | — | Operación que cerró el patrón |
| `INCLUDES` | `Case` → `Alert` | — | Alertas correlacionadas en el caso |
| `CONCERNS` | `Case` → `Account` | — | Cuenta investigada; punto de partida para unir casos a través de `TRANSFERRED_TO` |

### Decisiones de diseño

- **Híbrido nodo + arista agregada.** `Transaction` como nodo permite colgar atributos y relaciones (hoy, `(:Alert)-[:TRIGGERED_BY]->(:Transaction)`). `TRANSFERRED_TO` da caminos de un salto por transferencia: layering de 3 saltos = `(a)-[:TRANSFERRED_TO*3]->(d)`. En streaming se actualiza de forma incremental; en carga batch se recalcula completa.
- **Idempotente bajo entrega at-least-once.** El `MERGE` de `Transaction` marca si el nodo se acaba de crear y los contadores de `TRANSFERRED_TO` solo se incrementan en ese caso, de modo que un evento reentregado por Kafka no duplica nodos ni infla agregados. Verificado reentregando los 42k eventos de una semana completa: `created=0`, cero aristas infladas ([tests/idempotency_smoke.py](tests/idempotency_smoke.py)).
- **Dos ejes temporales.** `Transaction.timestamp` es el instante del evento en el stream (rebasado al reloj actual por el inyector) y es el que deben usar las ventanas del detector; `Transaction.source_timestamp` conserva la fecha original del dataset para trazabilidad. La carga batch desde `samples/` solo tiene la fecha original, así que no conviene mezclar batch y stream en el mismo grafo sin `GRAPH_RESET`.
- **IP y dispositivo como propiedades, no nodos.** En el dataset las IPs son prácticamente únicas por transacción (1.089.859 IPs para 1.090.000 operaciones, 141 compartidas entre cuentas) y el dispositivo son 12 combinaciones tipo/SO: como nodos solo añadirían ruido. Si un dataset futuro tuviera IPs reutilizadas, bastaría con añadir `(:Transaction)-[:FROM_IP]->(:IP)` en `schema.py`.
- **Comercios son `Account`.** `nameDest` de un pago a comercio es el IBAN del comercio, así que vive en el mismo espacio de identificadores con etiqueta `Merchant`. La categoría y el nivel de riesgo del comercio varían por operación en el generador, por eso van en `Transaction` (`merchant_*`).
- **Sin identificadores del dataset original.** El id original de AMLNet (`C9666`, `M757`) y el número de fila del CSV fuente no se cargan: en producción no existirían y en el grafo solo confunden (parecen ids australianos). El único identificador de cuenta es el IBAN. La correspondencia IBAN ↔ id original queda fuera del sistema, en `source/reference/account_directory.csv`, igual que las etiquetas.
- **Alertas y casos como nodos.** Permiten preguntas que ni MongoDB ni el motor de alertas responden solos: qué casos abiertos están conectados por transferencias, o qué contrapartes comparten varias cuentas señaladas. Las alertas y los casos **no crean** cuentas ni transacciones (solo las enlazan si existen), para no dejar nodos `Account` o `Transaction` sin los atributos que el upsert de transacciones solo fija al crearlos. Los enlaces caso–alerta se escriben desde ambos lados, así que el orden de llegada no importa. El caso es una instantánea versionada: una versión igual o anterior a la cargada se ignora. La cronología detallada del caso (lista de mapas) no cabe como propiedad en Neo4j y queda en MongoDB.
- **Etiquetas de verdad conocida fuera del grafo.** Ni `isMoneyLaundering` ni la tipología se cargan; la evaluación del detector se hace cruzando `transaction_id` con `samples/<x>/labels.csv`.
- **Timestamps con zona.** Los CSV traen hora local naive; el cargador la etiqueta con `SOURCE_TIMEZONE` (`Europe/Madrid`), de modo que `datetime` en Neo4j es correcto incluso con el cambio de hora (la semana `dev_week` pasa de `+02:00` a `+01:00` el 26 de octubre).
- **Idempotencia.** Todo es `MERGE` por clave; relanzar la carga no duplica nada. Las cuentas que aparezcan en transacciones pero no en el directorio las crea el `graph-loader` con el país y la ciudad del enrichment (origen) o solo el país (destino).

### Constraints e índices

Unicidad: `Country.code`, `City.key`, `Account.iban`, `Transaction.transaction_id`, `Alert.alert_id`, `Case.case_id`. Índices: `Account.kind`, `Transaction.timestamp`, `Transaction.type`, `Transaction.amount`, `Transaction.category`, `Alert.priority`, `Case.status`.

## 2. Despliegue

Servicio `neo4j` en [docker-compose.yml](../../docker-compose.yml): Neo4j 5.26 Community con plugins **APOC** y **Graph Data Science** (Louvain, PageRank, WCC, similitud… utilizables desde Python vía `CALL gds.*`). Memoria por defecto 1 GB heap + 512 MB page cache (`NEO4J_HEAP`, `NEO4J_PAGECACHE`).

- Neo4j Browser: <http://localhost:7474> (usuario `neo4j`, contraseña `NEO4J_PASSWORD`, por defecto `aml-detect`).
- Bolt: `bolt://localhost:7687` desde el host, `bolt://neo4j:7687` desde la red `aml-net`.
- Datos en el volumen `neo4j-data`.

La contraseña por defecto es solo para desarrollo local; cámbiala en `.env` si el puerto sale del portátil.

## 3. Carga

### 3.1 Streaming (`graph-loader`)

Consumidor de `transactions.enriched` (grupo `graph-loader`). Por cada lote de hasta `GRAPH_LOADER_BATCH_SIZE` eventos (200 por defecto) ejecuta una única sentencia `UNWIND ... MERGE` ([`UPSERT_EVENTS`](graph/schema.py)) que:

1. asegura las cuentas origen y destino (y su país/ciudad si no estaban en el directorio);
2. crea o actualiza el nodo `Transaction` con todos los atributos del evento y del enrichment;
3. crea `SENT` y `TO`;
4. solo si la transacción es nueva, incrementa `TRANSFERRED_TO` (`count`, `total_amount`, `first_at`, `last_at`, `cross_border_count`).

Consume además `alerts` y `cases` (`ALERTS_TOPIC` / `CASES_TOPIC`; vacíos los desactivan). Dentro de cada lote aplica, en una misma transacción y en este orden, [`UPSERT_EVENTS`](graph/schema.py), [`UPSERT_ALERTS`](graph/schema.py) y [`UPSERT_CASES`](graph/schema.py): primero las transacciones, para que las alertas encuentren su `Transaction`, y después las alertas, para que los casos las enlacen.

El offset se confirma en Kafka después de que Neo4j haya hecho commit del lote. Si el servicio cae a mitad, el lote se reprocesa sin efectos secundarios. Eventos no parseables se registran y se saltan (ya fueron a la DLQ del enricher). Rendimiento observado: ~1.000-1.400 ev/s en backlog, latencia de pocos segundos en directo. Escalable con `docker compose up -d --scale graph-loader=2` (los `MERGE` concurrentes sobre la misma arista se serializan por bloqueo; con más instancias el driver reintenta los deadlocks transitorios).

```bash
docker compose up -d                 # arranca todo, incluido graph-loader
docker compose logs -f graph-loader  # processed / created / skipped
```

Para reprocesar el topic completo (p. ej. tras un `GRAPH_RESET`):

```bash
docker compose stop graph-loader
docker exec aml-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --group graph-loader --reset-offsets --to-earliest --topic transactions.enriched --execute
docker compose start graph-loader
```

### 3.2 Batch (`neo4j-seed`)

Se ejecuta en cada `docker compose up` y hace, en orden:

1. Espera a que Neo4j acepte conexiones.
2. Si `GRAPH_RESET=true`, borra todos los nodos y relaciones.
3. Crea constraints e índices (`IF NOT EXISTS`).
4. Carga el directorio completo (`source/reference/account_directory.csv`): 14 `Country`, 75 `City`, 11.000 `Account`.
5. Solo si `GRAPH_SAMPLES` no está vacío: para cada recorte une `transactions.csv` con `enrichment.csv` por `transaction_id`, hace `MERGE` de `Transaction`, `SENT` y `TO` en lotes de 2.000 y recalcula `TRANSFERRED_TO` desde cero.
6. Imprime el recuento de nodos y relaciones.

```bash
docker compose up -d neo4j-seed                              # solo directorio (por defecto)
GRAPH_SAMPLES=laundering_cases docker compose up neo4j-seed  # desarrollo offline del detector
GRAPH_RESET=true docker compose up neo4j-seed                # empezar de cero
```

**Cuidado con `GRAPH_RESET`:** el valor queda grabado en el contenedor `aml-neo4j-seed`, y `docker compose start graph-loader` vuelve a ejecutar sus dependencias, así que un seed creado con `GRAPH_RESET=true` volvería a vaciar el grafo. Tras usarlo, recrea el contenedor sin la variable: `docker compose up -d --no-deps --force-recreate neo4j-seed`.

Referencia: `dev_week` (42k transacciones) carga en ~35 s. `laundering_cases` cubre seis meses con ~430 cuentas origen y contiene todos los casos de blanqueo: es el recorte adecuado para desarrollar el detector offline; `dev_week` para medir falsos positivos en una semana completa.

| Variable | Por defecto | Servicio | Significado |
|---|---|---|---|
| `GRAPH_SAMPLES` | vacío | seed | Recortes a cargar en batch, separados por comas |
| `GRAPH_RESET` | `false` | seed | Vaciar el grafo antes de cargar |
| `GRAPH_LOADER_BATCH_SIZE` | `200` | loader | Eventos por `UNWIND` |
| `ENRICHED_TOPIC` | `transactions.enriched` | loader | Topic de transacciones |
| `ALERTS_TOPIC` / `CASES_TOPIC` | `alerts` / `cases` | loader | Topics de alertas y casos (vacío = no cargarlos) |
| `NEO4J_PASSWORD` | `aml-detect` | ambos | Contraseña del usuario `neo4j` |
| `SOURCE_TIMEZONE` | `Europe/Madrid` | ambos | Zona de las fechas originales del dataset |
| `NEO4J_HEAP` / `NEO4J_PAGECACHE` | `1G` / `512M` | neo4j | Memoria del servidor |

Ejecución local sin Docker (Neo4j y Kafka levantados):

```bash
cd services/graph
pip install -r requirements.txt
NEO4J_URI=bolt://localhost:7687 SAMPLES_DIR=../../samples ACCOUNT_DIRECTORY=../../source/reference/account_directory.csv python -m graph.seed
NEO4J_URI=bolt://localhost:7687 KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python -m graph.loader
```

## 4. Validación y consultas de ejemplo

- [cypher/explore.cypher](cypher/explore.cypher): consultas **visuales** para Neo4j Browser: metamodelo con `CALL db.schema.visualization()`, muestra de N nodos, caminos completos país→cuenta→transacción→cuenta→país, vecindario de una cuenta, red agregada `TRANSFERRED_TO`, flujos a alto riesgo y lo último recibido por el stream. Devuelven nodos/relaciones, no tablas; pégalas en Browser para ver el dibujo.
- [cypher/loader_checks.cypher](cypher/loader_checks.cypher): recuentos, ejes temporales y comprobación de que los agregados incrementales coinciden con el recálculo desde `SENT`/`TO`.
- [cypher/validation.cypher](cypher/validation.cypher): una consulta por tipología.
- [cypher/examples.cypher](cypher/examples.cypher): patrones más elaborados y uso de GDS.

Para ejecutar cualquiera de ellos:

```bash
docker cp services/graph/cypher/validation.cypher aml-neo4j:/tmp/validation.cypher
docker exec aml-neo4j cypher-shell -u neo4j -p aml-detect --format plain -f /tmp/validation.cypher
```

Resultado sobre `dev_week`: APOC 5.26 y GDS 2.13 disponibles; 146.285 cadenas de tres saltos entre clientes; flujos a comercios de riesgo medio/alto en los sectores `Shell Company` y `Property Investment`; 685 transferencias a cuentas en terceros países de alto riesgo (`MC`, `VE`).

Patrones que el detector podrá explotar (fichero ejecutable: [cypher/examples.cypher](cypher/examples.cypher), mismo procedimiento con `docker cp`):

```cypher
// Layering: cadena a->b->c->d en ventana de 72 h con importes decrecientes
MATCH (a:Account)-[:SENT]->(t1:Transaction)-[:TO]->(b:Customer)-[:SENT]->(t2:Transaction)-[:TO]->(c:Customer)
WHERE t2.timestamp > t1.timestamp AND t2.timestamp < t1.timestamp + duration('PT72H')
  AND t2.amount <= t1.amount AND t2.amount >= t1.amount * 0.5
RETURN a.iban, b.iban, c.iban, t1.amount, t2.amount, t1.timestamp, t2.timestamp LIMIT 20;

// Structuring: suma por cuenta en ventanas de 24 h de operaciones bajo el umbral de 10.000 EUR
MATCH (a:Account)-[:SENT]->(t:Transaction)
WHERE t.amount < 10000 AND t.amount >= 2000 AND t.type IN ['CASH_WITHDRAWAL', 'SEPA_CT', 'SEPA_INST']
WITH a, t ORDER BY t.timestamp
WITH a, collect(t) AS txs
UNWIND range(0, size(txs) - 1) AS i
WITH a, txs[i] AS head, [x IN txs WHERE x.timestamp >= txs[i].timestamp AND x.timestamp < txs[i].timestamp + duration('P1D')] AS win
WHERE size(win) >= 3 AND reduce(s = 0.0, x IN win | s + x.amount) >= 10000
RETURN a.iban, head.timestamp, size(win) AS ops, reduce(s = 0.0, x IN win | s + x.amount) AS total LIMIT 20;

// Integration: fan-in hacia un comercio de alto riesgo desde muchas cuentas distintas
MATCH (src:Account)-[r:TRANSFERRED_TO]->(m:Merchant)<-[:TO]-(t:Transaction)
WHERE t.merchant_risk_level = 'high'
WITH m, count(DISTINCT src) AS sources, sum(r.total_amount) AS inflow
WHERE sources >= 3
RETURN m.iban, m.country, sources, round(inflow) AS inflow ORDER BY inflow DESC;

// GDS desde Python: proyección del grafo de transferencias y PageRank
CALL gds.graph.project('transfers', 'Account', {TRANSFERRED_TO: {properties: 'total_amount'}});
CALL gds.pageRank.stream('transfers', {relationshipWeightProperty: 'total_amount'})
YIELD nodeId, score RETURN gds.util.asNode(nodeId).iban AS iban, score ORDER BY score DESC LIMIT 10;
```

## 5. Siguiente paso previsto

El detector: consumidor de `transactions.enriched` (o disparado por el propio `graph-loader`) que, por cada transacción o ventana, ejecute las consultas de tipología sobre el grafo y publique en `alerts`.
