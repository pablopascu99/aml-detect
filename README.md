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

**Qué datos usar.** `samples/realtime_week` es una ventana rodante de 7 días que empieza en (hoy − 1 año). Quien tenga el dataset completo (`source/transactions/`, no versionado) la regenera y la sube con `python source/make_samples.py`; si la ventana ya no cubre la fecha actual el inyector saltará todos los eventos y terminará con `sent=0`. Cualquier otro recorte vale si contiene la fecha de hoy menos N años (por ejemplo `dev_week` servirá del 20 al 26 de octubre de 2026; `laundering_cases` cubre todo el rango pero con poca densidad). Para el dataset completo, `DATA_FILE=/ruta/transactions.csv`.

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

## Dataset

La preparación del dataset completo y la generación de los recortes están documentadas en [source/README.md](source/README.md).
