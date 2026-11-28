# gui

Interfaz gráfica de analista construida con Streamlit. Lee las detecciones del topic `detections.raw` de Kafka y el contexto de cuentas y transacciones del grafo de Neo4j.

| Sección | Contenido |
|---|---|
| Resumen | Indicadores, detecciones por tipología y evolución semanal, cuentas con más detecciones |
| Casos | Cola de casos del alert-engine ordenada por prioridad; al seleccionar uno se ve el fundamento, la acción recomendada y la cronología de alertas |
| Detecciones | Tabla filtrable (tipología, gravedad, fechas, cuenta); al seleccionar una fila se ve la evidencia y el contexto de la transacción |
| Cuenta | Métricas de una cuenta, sus detecciones, red de transferencias (`TRANSFERRED_TO`) y transacciones |
| Sistema | Origen de los datos y estado de las conexiones |

```mermaid
flowchart LR
    K[[detections.raw]] --> G[gui]
    N[(Neo4j)] --> G
    G --> U[Navegador :8501]
    M[(MongoDB<br/>aml.alerts / aml.cases)] -.->|pendiente| G
```

La sección **Casos** lee el topic `cases` (formato `case.v1`, compactado) y se queda con la versión más alta de cada caso. En modo demo los casos se simulan aplicando las mismas reglas de correlación y puntuación del alert-engine.

**Importe mostrado:** en structuring y layering es el `importe_acumulado` de la ventana de la regla; en integration, el `amount` de la operación.

## Uso

```bash
docker compose up -d gui          # http://localhost:8501
```

**Modo demo** (sin Kafka ni Neo4j poblados): las detecciones se simulan a partir de las etiquetas de `samples/`. Sirve solo para ver la interfaz; no es la salida del detector.

```bash
GUI_DEMO=true docker compose up -d gui
```

Sin Docker:

```bash
cd services/gui
pip install -r requirements.txt
GUI_DEMO=true SAMPLES_DIR=../../samples streamlit run gui/app.py
python -m pytest tests
```

## Variables

| Variable | Por defecto | Significado |
|---|---|---|
| `GUI_DEMO` | `false` | `true` = datos simulados desde `samples/` |
| `GUI_DEMO_SAMPLE` | `laundering_cases` | Recorte usado en modo demo |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092` | Broker |
| `CASES_TOPIC` | `cases` | Topic de casos (formato `case.v1`) |
| `DETECTIONS_TOPIC` | `detections.raw` | Topic de detecciones (formato `detection.v1`; no admite `alerts`, que tiene otro esquema) |
| `NEO4J_URI` / `NEO4J_USER` / `NEO4J_PASSWORD` | `bolt://neo4j:7687` / `neo4j` / `aml-detect` | Conexión al grafo |
| `GUI_MAX_MESSAGES` | `20000` | Máximo de mensajes leídos de Kafka por recarga |
| `GUI_CACHE_SECONDS` | `10` | Vigencia de los datos antes de volver a leer |

## Limitaciones

- Lee el topic completo desde el inicio en cada recarga (con caché de 10 s). Es válido para el volumen del prototipo, y además solo ve lo que Kafka retiene (7 días). Las detecciones ya se persisten en MongoDB (`aml.detections`, ver [services/persister/README.md](../persister/README.md)); el siguiente paso es que la interfaz las lea de ahí.
- Sin autenticación: es una herramienta de desarrollo local.
- El formato esperado es `detection.v1` (ver [services/detector/README.md](../detector/README.md)).
