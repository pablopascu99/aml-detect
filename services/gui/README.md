# gui

Interfaz gráfica de analista construida con Streamlit. Lee del registro de MongoDB que escribe el persister (detecciones, alertas, casos y transacciones) y de Neo4j la red de transferencias. Su objetivo es la **explicabilidad**: que cada caso, alerta y detección se pueda justificar sin consultar el código ni el flujo de eventos.

| Sección | Contenido |
|---|---|
| Resumen | Indicadores, alertas por tipología, casos por prioridad y estado, y la cola de los 10 casos más prioritarios |
| Casos | Cola de casos. Al seleccionar uno: desglose de la puntuación (gráfico en cascada con los umbrales de prioridad), por qué está escalado o abierto, fundamento, acción recomendada, cronología por fase del blanqueo, la justificación completa de cada alerta y la red de la cuenta con los destinos señalados y el salto siguiente |
| Alertas | Tabla filtrable de alertas (una por detección). Al seleccionar una se muestra su justificación |
| Cuenta | Casos, alertas, red de transferencias (`TRANSFERRED_TO`) y transacciones de una cuenta |
| Reglas | Catálogo de reglas (qué detecta, condiciones, diseño, limitaciones) y modelo de puntuación de alertas y casos |
| Evaluación | Contraste con las etiquetas del dataset: precisión por prioridad, estado y regla, cobertura por tipología y detalle por alerta |
| Sistema | Recuentos de MongoDB y Neo4j |

```mermaid
flowchart LR
    M[(MongoDB<br/>detections · alerts<br/>cases · transactions)] --> G[gui]
    N[(Neo4j)] --> G
    S[(samples/*/labels.csv)] -.->|solo Evaluación| G
    G --> U[Navegador :8501]
```

### Justificación de una alerta

Cada alerta se explica en tres pasos, siempre con datos guardados en el registro:

1. **Por qué se ha detectado.** Una frase y una tabla que contrasta cada condición de la regla con lo observado (`Observado` / `Requisito` / `Cumple`). Los umbrales se leen de la propia evidencia, no de la configuración actual.
2. **Operaciones que componen la detección.** En fraccionamiento y estratificación, todas las transacciones de la ventana (`evidence.operaciones`), con la de disparo marcada, su fecha en el flujo y en el dataset, el destino y el país de la contraparte. Las detecciones anteriores a ese campo solo muestran la operación de disparo.
3. **Por qué esta prioridad.** Los factores de riesgo con sus puntos y la frase `priority_reason`.

Además, el contexto de la operación de disparo (que se muestra pero no puntúa) y la **cadena de trazabilidad** caso → alerta → detección → transacción, con el topic, la partición y el offset de Kafka de los que procede cada registro.

### Formato

Todas las cifras siguen la convención española (`22.466,90 €`, `42.045`, `78,6 %`) y las fechas se muestran en hora de Madrid (`dd/mm/aaaa hh:mm`). Las tablas conservan los valores numéricos, de modo que siguen ordenándose por importe.

### Evaluación

Usa las etiquetas de `samples/*/labels.csv`, que nunca intervienen en la detección. El criterio es el de la validación del alert-engine: una alerta o un caso es acierto si su cuenta tiene alguna operación de blanqueo entre las transacciones ingeridas. En los modos de reproducción `rate` y `accelerated` las cifras difieren de las de referencia (ver el README raíz).

## Uso

```bash
docker compose up -d gui          # http://localhost:8501
```

**Modo demo** (sin MongoDB ni Neo4j poblados): las detecciones, alertas y casos se simulan a partir de las etiquetas de `samples/`, aplicando las mismas reglas de puntuación y correlación que el alert-engine. Sirve solo para ver la interfaz; no es la salida del detector.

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
| `MONGO_URI` / `MONGO_DB` | `mongodb://mongo:27017` / `aml` | Registro de detecciones, alertas, casos y transacciones |
| `NEO4J_URI` / `NEO4J_USER` / `NEO4J_PASSWORD` | `bolt://neo4j:7687` / `neo4j` / `aml-detect` | Conexión al grafo |
| `SAMPLES_DIR` | `/data/samples` | Recortes del dataset: datos del modo demo y etiquetas de la página Evaluación |
| `GUI_CACHE_SECONDS` | `10` | Vigencia de los datos antes de volver a leer |

## Limitaciones

- Carga todas las alertas y casos en cada recarga (con caché de 10 s). Es válido para el volumen del prototipo; con más volumen habría que paginar y filtrar en MongoDB, que ya tiene los índices necesarios.
- Sin autenticación: es una herramienta de desarrollo local.
- El modelo de puntuación que se describe en la página Reglas replica las constantes del alert-engine ([explain.py](gui/explain.py)); si se cambian allí hay que cambiarlas también aquí.
