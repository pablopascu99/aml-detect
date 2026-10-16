# aml-detect

Plataforma de detección AML basada en microservicios sobre Kafka. Este repositorio contiene la infraestructura (Kafka + UI), el inyector de transacciones en streaming y los datos de muestra.

```mermaid
flowchart LR
    S[(samples/*/transactions.csv)] --> I[injector]
    I -->|JSON, key=nameOrig| T[[transactions.raw]]
    T -.->|futuro| E[enricher]
    E -.-> T2[[transactions.enriched]]
    T2 -.-> D[detector]
    D -.-> A[[alerts]]
    UI[Kafbat UI :8080] --- K{{Kafka :9092}}
    T --- K
```

## Estructura

```text
docker-compose.yml        # Kafka (KRaft), creación de topics, Kafbat UI, injector
.env.example              # parámetros del injector
infra/kafka/topics.txt    # topics declarados (uno por línea)
services/injector/        # microservicio Python que publica las transacciones
samples/                  # recortes ligeros del dataset (ver source/README.md §8)
source/                   # preparación del dataset completo (no versionado)
```

## Arranque

```bash
docker compose up -d                  # kafka + kafka-init (topics) + kafka-ui
docker compose --profile inject up injector   # lanza el inyector con la config de .env
```

- Kafbat UI: <http://localhost:8080> (cluster `aml-local`).
- Kafka desde el host: `localhost:9092`. Desde otros contenedores de la red `aml-net`: `kafka:29092`.
- Datos persistidos en el volumen `kafka-data`; `docker compose down -v` lo borra.

## Topics

Se declaran en [infra/kafka/topics.txt](infra/kafka/topics.txt) y los crea el servicio `kafka-init` de forma idempotente (`--if-not-exists`). La autocreación de topics está desactivada en el broker, así que cualquier topic nuevo debe añadirse ahí y aplicarse con `docker compose up kafka-init`.

| Topic | Particiones | Clave | Productor | Descripción |
|---|---|---|---|---|
| `transactions.raw` | 6 | `nameOrig` | injector | Transacciones tal como llegan, sin enriquecer |

Convención propuesta para los siguientes: `transactions.enriched`, `features.account`, `alerts`, `alerts.dlq`.

## Injector

Lee `samples/<SAMPLE>/transactions.csv` (ya ordenado cronológicamente) y publica un evento JSON por transacción. Solo publica la capa `transactions`; `enrichment` lo aplicará otro servicio y `labels` nunca entra en el stream.

### Evento (`schema: transaction.raw.v1` en cabecera)

```json
{
  "transaction_id": "tx_0000050761",
  "timestamp": "2026-10-16T09:12:03.512+00:00",
  "type": "TRANSFER",
  "amount": 1532.4,
  "category": "Housing",
  "nameOrig": "C1234",
  "nameDest": "C9876",
  "oldbalanceOrg": 10000.0,
  "newbalanceOrig": 8467.6,
  "source": { "row_number": 50763, "timestamp": "2025-10-20T00:00:14" }
}
```

`timestamp` es el instante de emisión (rebasado al reloj actual); el original queda en `source.timestamp` para trazabilidad. El timestamp del registro Kafka coincide con `timestamp`.

### Modos de replay

| `REPLAY_MODE` | Comportamiento | Cuándo usarlo |
|---|---|---|
| `rate` | `EVENTS_PER_SECOND` eventos/seg, espaciado uniforme | Pruebas de carga y funcionales predecibles |
| `accelerated` | Conserva los huecos entre transacciones originales divididos por `SPEED_FACTOR` | Reproducir la forma real del tráfico (picos diarios, noches) |

Referencia: `dev_week` son 42k eventos ≈ 14 min a 50 ev/s, o ≈ 10 min a factor 1000. Ten en cuenta que en ambos modos el tiempo se comprime, así que una ventana "24h" del dataset equivale a 86 s a factor 1000.

### Variables

Ver [.env.example](.env.example). `MAX_EVENTS` limita el número de eventos (útil para smoke tests), `LOOP=true` reinicia el replay al terminar. Para un fichero arbitrario usa `DATA_FILE=/ruta/transactions.csv`.

Ejecución local sin Docker (Kafka ya levantado):

```bash
cd services/injector
pip install -r requirements.txt
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 SAMPLES_DIR=../../samples SAMPLE=smoke_day python -m injector.main
```

## Dataset

La preparación del dataset completo y la generación de los recortes están documentadas en [source/README.md](source/README.md).
