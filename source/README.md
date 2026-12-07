# Dataset AML y estructura de trabajo

Este directorio contiene la versión procesada del dataset bancario simulado para tareas de AML. La idea es separar claramente la fuente original, las transacciones normalizadas, el enriquecimiento derivado del metadata, las etiquetas y el informe de validación.

El dataset original es *AMLNet – Synthetic Anti-Money Laundering Benchmark Dataset, Version 2.0* (Huda, S. et al., Zenodo, 2026, DOI [10.5281/zenodo.21237971](https://doi.org/10.5281/zenodo.21237971)), con licencia CC BY-NC 4.0; las obras derivadas de este repositorio se distribuyen bajo la misma licencia (ver [samples/LICENSE.md](../samples/LICENSE.md)). Está ambientado en Australia. Como el sistema se enmarca en el régimen europeo (AMLR/AMLD, supervisión de AMLA), se aplica una **etapa de europeización** que lo traslada a un contexto UE conservando ids, etiquetas e importes. Está descrita en la sección 8.

## Estructura del proyecto

```text
samples/                      # recortes ligeros versionados en git (ver sección 9)
├── smoke_day/
├── dev_week/
├── laundering_cases/
└── realtime_week/
source/
├── prepare_aml_dataset.py    # 1) original -> capas normalizadas (contexto AU)
├── europeanize.py            # 2) capas AU -> capas UE (sobrescribe)
├── eu_catalog.py             #    catálogo de países, ciudades, raíles y cuotas
├── make_samples.py           # 3) recortes para desarrollo
├── README.md
├── original/
│   └── AMLNet_v2_transactions.csv
├── reference/                # versionado
│   ├── high_risk_third_countries.txt
│   └── account_directory.csv # id original <-> IBAN, país, ciudad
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
    ├── quality_report.json
    └── europeanization_report.json
```

## 1. Fuente original

La carpeta `original` conserva el CSV sin modificar:

- `AMLNet_v2_transactions.csv` (764,6 MB, md5 `0d3702e54495385bb8f01a688466a4e3`)

No se versiona: se descarga de <https://zenodo.org/records/21237971> y se guarda en `source/original/`. Es la referencia base para reconstruir el flujo de trabajo y para volver a generar cualquier dataset derivado si hace falta.

## 2. Transacciones

La carpeta `transactions` contiene lo que el sistema suele recibir como entrada operativa.

### Archivos

- `transactions.csv`
- `transactions.parquet`

### Columnas principales

- `transaction_id`: identificador único de cada fila.
- `source_row_number`: línea original del CSV fuente.
- `timestamp`: fecha y hora extraída del metadata.
- `type`: raíl de pago europeo (`SEPA_CT`, `SEPA_INST`, `SEPA_DD`, `CARD_POS`, `CARD_DEBIT`, `CASH_WITHDRAWAL`, `PAYMENT`).
- `amount`: importe.
- `currency`: `EUR`.
- `category`: categoría de la transacción.
- `nameOrig`: IBAN de la cuenta origen.
- `nameDest`: IBAN de la cuenta destino (cliente o comercio).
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
- `city`, `region`, `country`, `postcode`: residencia de la cuenta origen (fija por cuenta).
- `counterparty_country`: país de la cuenta destino.
- `counterparty_is_eu`: destino en UE/EEE.
- `counterparty_is_high_risk`: destino en un tercer país de alto riesgo según la lista de la Comisión (`reference/high_risk_third_countries.txt`).
- `is_cross_border`: `country != counterparty_country`.
- `device_type`
- `device_os`
- `ip_address`
- `payment_method`: `IBAN`, `PROXY` (alias tipo Bizum / MB WAY) o `CARD`.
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

Ejecución completa (desde cualquier directorio; las rutas se resuelven respecto al script). El orden importa: `europeanize.py` se niega a ejecutarse sobre capas ya europeizadas, así que ante cualquier cambio se repite la cadena desde el principio.

```bash
python prepare_aml_dataset.py   # original -> capas normalizadas (AU)
python europeanize.py           # capas AU -> capas UE
python make_samples.py          # recortes para desarrollo
```

## 8. Europeización del dataset

### Por qué

AMLNet v2 simula un banco australiano: ciudades y estados de Australia, raíles BPAY/OSKO/NPP/EFTPOS, identificadores BSB/PayID e importes en AUD. El sistema se diseña para el marco europeo (Reglamento (UE) 2024/1624 —AMLR—, Directiva (UE) 2024/1640 y supervisión de AMLA, Reglamento (UE) 2024/1620), donde las reglas giran en torno a conceptos que el dataset original no tenía: Estado miembro de origen y destino, operaciones transfronterizas, terceros países de alto riesgo, límite de efectivo y umbrales en euros. `europeanize.py` traslada el dataset a ese contexto.

### Principios

1. **Transformación determinista, no regeneración.** Mismos `transaction_id`, mismas etiquetas, mismas tipologías, mismo grafo de cuentas. Semilla fija (`SEED = 42`); el original queda intacto en `original/`.
2. **Importes: reetiquetados a EUR, no convertidos.** El generador construyó el *structuring* alrededor del umbral de 10.000 AUD (umbral de reporte de AUSTRAC); la mediana de esas operaciones es ~5.800 y el p75 ~9.200. El AMLR fija el límite de pagos en efectivo y el umbral de diligencia debida en operaciones ocasionales también en **10.000 €** (art. 80 y art. 19). Convertir con tipo de cambio (~0,6) habría desplazado el patrón a 3.500-5.500 € y destruido la *threshold proximity*. Tratando los números como euros la tipología se conserva íntegra.
3. **Un país y una ciudad por cuenta.** En el original la ubicación era aleatoria por transacción y `unusual_location` siempre `False`. Ahora cada cuenta tiene residencia fija y la transacción la hereda; eso hace posibles reglas de riesgo geográfico y de fan-in/fan-out por país.
4. **Países asignados por comunidades del grafo.** Si se asignara país al azar, solo ~22% de las transferencias serían domésticas. Se detectan comunidades (Louvain, modularidad 0,32, 20 comunidades) y cada comunidad entera va a un país según cuotas objetivo (`EU_TARGET_SHARES`), de modo que las relaciones densas quedan dentro de un mismo país. Las comunidades más pequeñas (~6% de las cuentas) se asignan a terceros países; entre ellas, las de mayor densidad de destinos de blanqueo van a jurisdicciones de alto riesgo. Es un sesgo deliberado y leve (destino de alto riesgo: 1,8% global frente a 2,6% en blanqueo), documentado en `validation/europeanization_report.json`.
5. **Sin país sede.** Las cuentas se reparten por nueve Estados miembros; el conjunto se lee como la cartera de un grupo paneuropeo. Consecuencia: ~39% de las operaciones son domésticas y ~96% tienen contraparte en UE/EEE. Si se quisiera una entidad de un solo país bastaría con concentrar `EU_TARGET_SHARES`.
6. **Comercios.** Cada comercio (`M...`) se ubica en un país sorteado proporcionalmente a dónde residen sus pagadores; al ser compartidos por todas las comunidades, una parte notable de los pagos con tarjeta resulta transfronteriza (comercio online).

### Tabla de correspondencia

| Dimensión | Original (AU) | Europeizado |
|---|---|---|
| `type` | `TRANSFER` | `SEPA_CT` |
| | `OSKO`, `NPP` | `SEPA_INST` |
| | `BPAY` | `SEPA_DD` |
| | `EFTPOS` | `CARD_POS` |
| | `DEBIT` | `CARD_DEBIT` |
| | `CASH_OUT` | `CASH_WITHDRAWAL` |
| | `PAYMENT` | `PAYMENT` |
| `payment_method` | `BSB_Account` / `PayID` / `CardNumber` | `IBAN` / `PROXY` / `CARD` |
| `nameOrig`, `nameDest` | `C1234`, `M99` | IBAN sintético con dígitos de control válidos (mod 97); en países sin IBAN, `CC-` + 16 dígitos. Correspondencia en `reference/account_directory.csv` |
| `merchant_id` | `M757` (aleatorio, distinto de `nameDest` en el 99,9% de las filas) | IBAN de `nameDest`: el comercio real de la operación. `merchant_category` siempre coincide con `category` y `risk_level`/`avg_transaction` son una tabla por categoría, así que no se pierde información |
| `city`, `state`, `postcode` | Sydney/NSW/2xxx… | `city`, `region`, `postcode` del país de la cuenta origen, con formatos postales nacionales |
| `country` | `Australia` | ISO-3166 alpha-2 de la cuenta origen |
| nuevas | — | `currency`, `counterparty_country`, `counterparty_is_eu`, `counterparty_is_high_risk`, `is_cross_border` |
| `integration_location` | ciudad AU | ciudad de la cuenta origen |
| importes, saldos, timestamps, dispositivos, IPs, indicadores de riesgo, métricas de red, etiquetas | sin cambios | sin cambios |

Países en uso: UE `ES FR DE IT PT NL BE IE AT`; terceros países `GB CH US` (y `MA TR` en catálogo); alto riesgo `MC VE` (y `NG LB VN ZA` en catálogo). Cuáles se materializan depende del número de comunidades pequeñas disponibles. La lista de alto riesgo está en `reference/high_risk_third_countries.txt` con la fecha de la revisión aplicada; **debe verificarse contra la lista vigente** antes de cualquier uso regulatorio.

### Resultado (`validation/europeanization_report.json`)

- 10.000 clientes y 1.000 comercios en 14 países.
- Operaciones domésticas: 39% (47% en las de blanqueo).
- Contraparte en UE/EEE: 96%.
- Contraparte en tercer país de alto riesgo: 1,8% (2,6% en blanqueo).

### Limitaciones

- La cuota doméstica está limitada por la estructura del grafo original; no se puede subir sin un país dominante o sin alterar las relaciones entre cuentas.
- Las IPs no se geolocalizan al país de la cuenta.
- Los umbrales del AMLR distintos de 10.000 € (p. ej. 1.000 € en transferencias de criptoactivos, Reglamento (UE) 2023/1113) no tienen reflejo específico en el generador.

## 9. Muestras para desarrollo (`../samples`)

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
| `realtime_week` | Ventana rodante de 7 días desde (hoy − 1 año). Es el recorte que consume el inyector en `REPLAY_MODE=realtime`; **regenerar y subir cada semana**. La versión del repositorio cubre 2025-10-19 → 2025-10-25 (válida en `realtime` solo del 19 al 25 de octubre de 2026) | ~42k | 84 | ~13 MB |

Uso recomendado:

- `smoke_day`: pruebas rápidas de ingestión y del inyector.
- `dev_week`: desarrollo de reglas y features con ventanas temporales en un flujo realista (la densidad de blanqueo es la real, ~0,2%).
- `laundering_cases`: evaluación de cobertura por tipología. Mantiene el historial completo de cada cuenta implicada para que las features por cuenta (volumen 24h, fan-out, proximidad al umbral…) sean coherentes, pero la proporción de positivos está artificialmente inflada, así que no sirve para estimar falsos positivos.
- `realtime_week`: simulación de producción a velocidad real (ver README raíz, "Modo realtime"). La ventana se calcula en el momento de ejecutar `make_samples.py`; comprueba `manifest.json` para ver qué fechas cubre.

Los recortes se definen en el diccionario `SAMPLES` de `make_samples.py`; añadir otra ventana temporal o criterio es una línea.

## 10. Cómo usarlo para empezar con AML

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

## 11. Observación importante

Este dataset es útil para prototipos, análisis y primeras reglas AML, pero conviene mantener separadas estas capas:

- entrada operativa;
- enriquecimiento;
- features calculadas por el sistema;
- etiquetas de validación.

Eso ayuda a evitar fugas de información y hace el pipeline más realista.

## 12. Objetivo

La estructura principal es:

- conservar la fuente original;
- normalizar la transacción;
- separar el enriquecimiento del metadata;
- mantener las etiquetas por separado;
- dejar un informe de calidad reproducible.

Con esto ya se puede empezar a construir reglas AML, visualizar patrones y preparar un flujo de trabajo más serio para análisis o modelado.
