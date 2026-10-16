# Dataset AML y estructura de trabajo

Este directorio contiene la versión procesada del dataset bancario simulado para tareas de AML. La idea es separar claramente la fuente original, las transacciones normalizadas, el enriquecimiento derivado del metadata, las etiquetas y el informe de validación.

## Estructura del proyecto

```text
samples/                      # recortes ligeros versionados en git (ver sección 8)
├── smoke_day/
├── dev_week/
└── laundering_cases/
source/
├── prepare_aml_dataset.py
├── make_samples.py
├── README.md
├── original/
│   └── AMLNet_v2_transactions.csv
├── transactions/
│   ├── transactions.csv
│   └── transactions.parquet
├── enrichment/
│   ├── enrichment.csv
│   └── enrichment.parquet
├── labels/
│   ├── labels.csv
│   ├── labels.parquet
│   ├── typology_details.csv
│   └── typology_details.parquet
└── validation/
    └── quality_report.json
```

## 1. Fuente original

La carpeta `original` conserva el CSV sin modificar:

- `AMLNet_v2_transactions.csv`

Es la referencia base para reconstruir el flujo de trabajo y para volver a generar cualquier dataset derivado si hace falta.

## 2. Transacciones

La carpeta `transactions` contiene lo que el sistema suele recibir como entrada operativa.

### Archivos

- `transactions.csv`
- `transactions.parquet`

### Columnas principales

- `transaction_id`: identificador único de cada fila.
- `source_row_number`: línea original del CSV fuente.
- `timestamp`: fecha y hora extraída del metadata.
- `type`: tipo de operación.
- `amount`: importe.
- `category`: categoría de la transacción.
- `nameOrig`: cuenta origen.
- `nameDest`: cuenta destino.
- `oldbalanceOrg`: saldo anterior del origen.
- `newbalanceOrig`: saldo final del origen.

Este conjunto es la capa base para análisis y para construir features dinámicas.

### Columnas del origen que no se propagan

- `step`: constante (siempre 0), no aporta información.
- `hour`, `day_of_week`, `day_of_month`, `month`: derivables directamente de `timestamp`.
- `metadata`: se descompone en `enrichment` y `labels/typology_details`; el texto crudo sigue disponible en `original/` vía `source_row_number`.
- `fraud_probability`: se mueve a `labels` (ver sección 4).

## 3. Enriquecimiento

La carpeta `enrichment` contiene la información extraída del campo `metadata`, convertida a columnas estructuradas para facilitar análisis y reglas AML.

### Archivos

- `enrichment.csv`
- `enrichment.parquet`

### Columnas principales

- `transaction_id`
- `city`
- `state`
- `country`
- `postcode`
- `device_type`
- `device_os`
- `ip_address`
- `payment_method`
- `amount_vs_average`
- `customer_risk_score`
- `category_risk`
- `risk_score`
- `unusual_time`
- `unusual_location`
- `sender_degree`
- `sender_clustering`
- `merchant_id`
- `merchant_category`
- `merchant_risk_level`
- `merchant_avg_transaction`

Las columnas `merchant_*` provienen de `merchant_info` y solo están informadas en las transacciones con comercio (~27% de las filas); en el resto quedan vacías.

Esto se puede entender como un enriquecimiento por transacción: aporta contexto del entorno, perfil y riesgo asociado a cada movimiento.

## 4. Etiquetas

La carpeta `labels` contiene las columnas de verdad conocida que se usan para validar el sistema.

### Archivos

- `labels.csv`
- `labels.parquet`
- `typology_details.csv`
- `typology_details.parquet`

### Columnas de `labels`

- `transaction_id`
- `isFraud`
- `isMoneyLaundering`
- `laundering_typology`
- `fraud_probability`: puntuación del generador, fuertemente correlada con la etiqueta. Se guarda aquí y no en `enrichment` precisamente para que no se use como entrada.

### `typology_details`

El `metadata` original incluye bloques que solo existen en las filas marcadas como blanqueo (`structuring`, `layering`/`layering_sophistication`, `integration_info`/`sophistication`). Describen el patrón simulado, así que son verdad conocida y no contexto operativo: usarlos como feature sería una fuga directa de la etiqueta. Se conservan aplanados en este fichero (una fila por transacción de blanqueo) para análisis de resultados, por ejemplo medir recall por tipología o por `sophistication`.

- `transaction_id`, `laundering_typology`
- `sophistication`: nivel unificado de las tres tipologías.
- `structuring_threshold_proximity`, `structuring_pattern_size`
- `integration_type`, `integration_sector`, `integration_location`, `integration_legitimacy_score`, `integration_detection_risk`, `integration_total_amount`, `integration_num_sources`, `integration_average_amount`
- `layering_num_layers`, `layering_total_accounts`, `layering_layers` (lista completa de capas en JSON: `layer`, `splits`, `num_accounts`, `time_delay`)

La idea es que estas columnas se usen solo para evaluación o entrenamiento supervisado y no se mezclen con los datos de entrada operativa.

## 5. Validación

La carpeta `validation` contiene un primer informe de calidad del dataset.

### Archivo

- `quality_report.json`

### Qué comprueba

- número total de filas;
- tamaño del fichero fuente;
- valores nulos o ausentes;
- consistencia del balance;
- distribución de etiquetas y tipologías;
- filas con `merchant_info` informado y filas volcadas en `typology_details`.

En la ejecución actual, el informe confirma que el dataset se ha cargado correctamente y que la estructura es consistente.

## 6. CSV y Parquet

Se mantienen ambos formatos por una razón práctica:

- CSV: más legible para inspección visual y depuración.
- Parquet: más eficiente para análisis, ingestión y uso en pipelines de datos.

Se recomienda:

- leer CSV para inspección rápida;
- usar Parquet para análisis más pesado o pipelines automatizados.

## 7. Script de preparación

El procesamiento está automatizado en:

- `prepare_aml_dataset.py`

Su función es:

1. leer el fichero original;
2. crear `transaction_id`;
3. extraer `timestamp` del campo `metadata`;
4. normalizar los campos de transacción;
5. convertir el metadata en columnas estructuradas;
6. aislar los bloques específicos de tipología en `labels/typology_details`;
7. guardar los resultados en CSV y Parquet;
8. generar el informe de validación.

Ejecución (desde cualquier directorio; las rutas se resuelven respecto al script):

```bash
python prepare_aml_dataset.py
```

## 8. Muestras para desarrollo (`../samples`)

Los ficheros completos (~1,1M filas, >1 GB con el original) no se suben al repositorio; están excluidos en `.gitignore`. Para desarrollar y probar el sistema y el inyector se generan tres recortes representativos con:

```bash
python make_samples.py
```

Cada recorte vive en `samples/<nombre>/` y contiene los mismos cuatro ficheros (`transactions.csv`, `enrichment.csv`, `labels.csv`, `typology_details.csv`), alineados por `transaction_id` y **ordenados cronológicamente** para poder reproducirlos como un stream, más un `manifest.json` con filas, rango temporal, cuentas y distribución de tipologías.

| Recorte | Criterio | Filas | Blanqueo | Tamaño |
|---|---|---|---|---|
| `smoke_day` | Un día completo (2025-10-17) | ~10k | 30 | ~3 MB |
| `dev_week` | Una semana completa (2025-10-20 → 2025-10-26) | ~42k | 82 (las 3 tipologías) | ~13 MB |
| `laundering_cases` | Todos los casos de blanqueo + historial completo de sus cuentas origen + 150 cuentas normales aleatorias (semilla fija) | ~48k | 1.411 (todos) | ~15 MB |
| `realtime_week` | Ventana rodante de 7 días desde (hoy − 1 año). Es el recorte que consume el inyector en `REPLAY_MODE=realtime`; **regenerar y subir cada semana** | ~42k | ~80 | ~13 MB |

Uso recomendado:

- `smoke_day`: pruebas rápidas de ingestión y del inyector.
- `dev_week`: desarrollo de reglas y features con ventanas temporales en un flujo realista (la densidad de blanqueo es la real, ~0,2%).
- `laundering_cases`: evaluación de cobertura por tipología. Mantiene el historial completo de cada cuenta implicada para que las features por cuenta (volumen 24h, fan-out, proximidad al umbral…) sean coherentes, pero la proporción de positivos está artificialmente inflada, así que no sirve para estimar falsos positivos.
- `realtime_week`: simulación de producción a velocidad real (ver README raíz, "Modo realtime"). La ventana se calcula en el momento de ejecutar `make_samples.py`; comprueba `manifest.json` para ver qué fechas cubre.

Los recortes se definen en el diccionario `SAMPLES` de `make_samples.py`; añadir otra ventana temporal o criterio es una línea.

## 9. Cómo usarlo para empezar con AML

La recomendación inicial es trabajar con estas tres capas:

1. `transactions`: movimientos base.
2. `enrichment`: contexto y riesgo de cada transacción.
3. `labels`: verdad conocida para evaluar el sistema.

A partir de ahí se pueden generar features dinámicas como:

- volumen enviado en 24h;
- destinatarios distintos por cuenta;
- fan-in y fan-out;
- ventanas temporales de actividad;
- patrones de reenvío;
- secuencias de transferencias entre cuentas.

## 10. Observación importante

Este dataset es útil para prototipos, análisis y primeras reglas AML, pero conviene mantener separadas estas capas:

- entrada operativa;
- enriquecimiento;
- features calculadas por el sistema;
- etiquetas de validación.

Eso ayuda a evitar fugas de información y hace el pipeline más realista.

## 11. Objetivo

La estructura principal es:

- conservar la fuente original;
- normalizar la transacción;
- separar el enriquecimiento del metadata;
- mantener las etiquetas por separado;
- dejar un informe de calidad reproducible.

Con esto ya se puede empezar a construir reglas AML, visualizar patrones y preparar un flujo de trabajo más serio para análisis o modelado.
