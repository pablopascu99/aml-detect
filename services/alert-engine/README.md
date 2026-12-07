# alert-engine

Motor de alertas. Consume las detecciones del topic `detections.raw`, convierte cada una en una **alerta** priorizada y correlaciona las alertas de una misma cuenta en un **caso**: el ticket de investigación, con el fundamento del posible blanqueo, la cronología y la acción recomendada.

```mermaid
flowchart LR
    D[[detections.raw]] --> AE[alert-engine]
    AE -->|alert.v1, key=account| A[[alerts]]
    AE -->|case.v1, key=case_id| C[[cases<br/>compactado]]
    C -.->|reconstrucción del estado al arrancar| AE
    A & C --> P[persister] --> M[(MongoDB<br/>aml.alerts / aml.cases)]
    A & C --> GL[graph-loader] --> N[(Neo4j<br/>Alert / Case)]
```

## Detección, alerta y caso

| Nivel | Lo produce | Unidad | Qué responde |
|---|---|---|---|
| Detección | detector | Una regla que se dispara | ¿Qué patrón técnico se ha observado? |
| Alerta | alert-engine | Una por detección | ¿Cuánto riesgo tiene y con qué prioridad debe mirarse? |
| Caso | alert-engine | Una cuenta durante un periodo | ¿Cuál es la historia completa y qué debe hacer el analista? |

La alerta es la detección valorada: se le asigna la fase del ciclo de blanqueo, unos factores de riesgo explicados, una puntuación y una prioridad. El caso es la unidad de trabajo del analista: agrupa todas las alertas de una cuenta que se suceden dentro de la ventana de correlación, de modo que el analista revisa una cuenta y no cada pieza del patrón por separado.

## Alerta (`schema: alert.v1`)

```json
{
  "alert_id": "alt_5c630aa35481",
  "detection_id": "det_aa985354f6fa",
  "case_id": "case_a9e06e671713",
  "account": "NL9351616515997574",
  "typology": "structuring",
  "aml_stage": "placement",
  "rule": "structuring.v1",
  "severity": "medium",
  "risk_score": 45,
  "priority": "medium",
  "priority_reason": "45 puntos, igual o superior a 40: prioridad media.",
  "risk_factors": [{ "factor": "rule_severity", "weight": 45, "detail": "Regla structuring.v1 con gravedad medium" }],
  "amount": 16375.12,
  "transaction_id": "tx_0000002584",
  "occurred_at": "2026-11-15T18:37:14.125+00:00",
  "detected_at": "2026-11-15T18:37:23.989+00:00",
  "created_at": "2026-11-15T18:37:24.360+00:00",
  "evidence": { "...": "evidencia íntegra de la detección" },
  "context": { "...": "contexto de la transacción de disparo (ver services/detector/README.md)" }
}
```

- `alert_id` es un hash determinista del `detection_id`: reprocesar una detección produce la misma alerta.
- `aml_stage`: `structuring` → `placement` (colocación), `layering` → `layering` (estratificación), `integration` → `integration` (integración).
- `amount` es el importe que la alerta pone en cuestión: el acumulado de la ventana en las reglas con estado, el de la operación en la integración.
- `occurred_at` es el **tiempo del evento** (la transacción de disparo), no el reloj del servicio, por la misma razón que en el detector: la correlación debe dar el mismo resultado sea cual sea la velocidad de reproducción. Si la detección no trae contexto (detecciones anteriores a esta versión), se toma `evidence.ultima_operacion` y en último término `detected_at`.
- `risk_factors` es el desglose de la puntuación: la suma de los pesos (con tope 100) es `risk_score`, y `priority_reason` explica en una frase qué umbral de prioridad alcanza.
- Se publica con clave `account`.

### Puntuación y prioridad

| Componente | Peso | Fundamento |
|---|---|---|
| Gravedad de la regla | `high` 60 · `medium` 45 · `low` 30 | La gravedad que el detector asigna según la fiabilidad medida de cada regla |
| Contraparte en tercer país de alto riesgo | +20 | Factor de diligencia reforzada obligatorio en el AMLR, con independencia de los datos |

| Prioridad | Puntuación |
|---|---|
| `critical` | ≥ 85 |
| `high` | ≥ 60 |
| `medium` | ≥ 40 |
| `low` | < 40 |

**Qué no entra en la puntuación y por qué.** El enriquecimiento ofrece más indicadores de riesgo, y se comprobó si separan el blanqueo de la operativa normal antes de usarlos:

| Indicador (proporción de operaciones) | Integración | Estratificación | Fraccionamiento | Normal |
|---|---|---|---|---|
| `customer_risk_score` ≥ 90 | 0,638 | 0,327 | 0,417 | 0,532 |
| Transfronteriza | 0,828 | 0,506 | 0,537 | 0,615 |
| Contraparte fuera de UE/EEE | 0,034 | 0,049 | 0,057 | 0,052 |
| Contraparte en tercer país de alto riesgo | 0,017 | 0,029 | 0,020 | 0,018 |

*(sobre `samples/laundering_cases`; en `dev_week` el patrón es el mismo)*

Ninguno discrimina: la puntuación de riesgo del cliente es incluso **más alta** en la operativa normal que en la estratificación o el fraccionamiento, y la operativa transfronteriza es igual de frecuente. Sumarlos añadiría ruido con apariencia de rigor, así que se excluyen. El tercer país de alto riesgo tampoco separa en este conjunto, pero se mantiene porque su tratamiento reforzado es una obligación normativa, no una hipótesis estadística. La señal que sí discrimina es la correlación, y se valora en el caso.

## Caso (`schema: case.v1`)

### Correlación

Una alerta se incorpora al caso vigente de su cuenta si este sigue activo (`open` o `escalated`) y la alerta ocurre como máximo `CASE_WINDOW_DAYS` días (tiempo del evento) después de la última actividad del caso. Si no, abre un caso nuevo. El motor nunca cierra casos: los estados de cierre los fijará el analista, y un caso cerrado ya no admite alertas.

**Prioridad del caso:**

```
puntuación = máx(puntuación de sus alertas)
           + 15 por cada tipología distinta adicional
           + 5 por cada alerta adicional (máximo +15)
prioridad  = según la tabla anterior; "critical" si cubre las tres fases del ciclo
estado     = "escalated" si tiene más de una tipología o prioridad crítica; si no, "open"
```

El peso de la correlación responde a lo observado en la validación del detector: las cuentas señaladas por una regla están, con mucha frecuencia, implicadas en blanqueo de otra tipología. Que una misma cuenta active fases distintas del ciclo (colocación, estratificación, integración) es la evidencia más fuerte disponible de actividad coordinada.

### El ticket

```json
{
  "case_id": "case_f480ad892fd6",
  "version": 3,
  "account": "ES1652191319237535425394",
  "status": "escalated",
  "status_reason": "Escalado: la cuenta activa 2 tipologías distintas (colocación, estratificación).",
  "priority": "high",
  "priority_reason": "70 puntos, igual o superior a 60: prioridad alta.",
  "risk_score": 70,
  "score_breakdown": [
    { "component": "max_alert_score", "points": 45, "detail": "Puntuación de la alerta más grave (structuring, alt_…)" },
    { "component": "extra_typologies", "points": 15, "detail": "1 tipología(s) adicional(es) × 15" },
    { "component": "extra_alerts", "points": 10, "detail": "2 alerta(s) adicional(es) × 5, máximo 15" }
  ],
  "typologies": ["layering", "structuring"],
  "aml_stages": ["placement", "layering"],
  "alert_count": 3,
  "alert_ids": ["alt_…", "alt_…", "alt_…"],
  "amount_flagged": 73044.14,
  "opened_at": "…", "updated_at": "…",
  "first_activity_at": "2026-11-14T19:41:…", "last_activity_at": "2026-11-15T18:37:…",
  "risk_factors": [],
  "summary": "Colocación y estratificación en la cuenta ES1652191319237535425394 (3 alertas)",
  "rationale": [
    "La cuenta ES1652191319237535425394 acumula 3 alertas entre 2026-11-14 y 2026-11-15, por un importe señalado de 73.044,14 €.",
    "Las alertas cubren las fases de colocación y estratificación del ciclo de blanqueo. La coincidencia de tipologías distintas sobre la misma cuenta refuerza la hipótesis de una actividad coordinada.",
    "2026-11-14 19:41 UTC — Fraccionamiento: 3 transferencias por debajo de 10.000,00 € que suman 11.941,39 € en 48 h, eludiendo el umbral de declaración.",
    "2026-11-14 19:44 UTC — Estratificación: 3 transferencias de al menos 1.000,00 € repartidas entre 3 destinos distintos en 72 h, por 16.112,10 €.",
    "2026-11-15 18:37 UTC — Estratificación: 3 transferencias de al menos 1.000,00 € repartidas entre 3 destinos distintos en 72 h, por 44.990,65 €."
  ],
  "recommended_action": "Revisión prioritaria: contrastar el origen de los fondos y la relación con las contrapartes.",
  "alerts": [{ "alert_id": "…", "typology": "structuring", "priority": "medium", "occurred_at": "…", "amount": 11941.39, "description": "…" }]
}
```

- `rationale` es el **fundamento** del caso, generado por plantillas a partir de la evidencia ([narrative.py](alert_engine/narrative.py)): cada frase es trazable a un dato de una alerta y no se afirma nada que la evidencia no contenga. Va de lo general (alcance, fases del ciclo) a lo particular (cronología) y termina con los factores agravantes.
- `recommended_action`: con prioridad crítica, escalar a cumplimiento y valorar la comunicación a la UIF; escalado, revisión prioritaria; abierto, revisión ordinaria.
- `alerts` es la cronología con una descripción por alerta.
- `score_breakdown` desglosa la puntuación del caso: sus puntos suman `risk_score` (si la suma supera 100 se añade un componente `cap` negativo). `priority_reason` justifica la prioridad (umbral alcanzado o ciclo completo) y `status_reason` el estado (escalado por varias tipologías o prioridad crítica; abierto en otro caso). Con estos tres campos el caso explica por sí mismo por qué está donde está en la cola.
- `amount_flagged` suma los importes de las alertas. Una misma transferencia puede participar en una alerta de fraccionamiento y en otra de estratificación, de modo que es una magnitud de alcance y no un saldo.
- Cada cambio publica una **instantánea completa** con `version` creciente y clave `case_id`. Los consumidores se quedan con la versión más alta (MongoDB y Neo4j lo hacen así).

## Estado y recuperación

El motor guarda en memoria el caso vigente de cada cuenta. A diferencia del detector, perder ese estado no es aceptable: tras un reinicio, la siguiente alerta de una cuenta abriría un caso duplicado en lugar de ampliar el existente.

El topic `cases` actúa como **changelog compactado** (`cleanup.policy=compact`): Kafka conserva indefinidamente la última instantánea de cada `case_id`. Al arrancar, el motor lee el topic completo hasta su final y reconstruye el caso vigente de cada cuenta (el de actividad más reciente) antes de consumir detecciones. Como el offset de `detections.raw` solo se confirma después de que la alerta y la nueva versión del caso estén confirmadas en Kafka, el estado reconstruido es siempre coherente con lo ya procesado.

Se prefirió a reconstruir el estado desde MongoDB porque el persister escribe de forma asíncrona: tras una caída podría faltar la última versión de un caso, mientras que el topic la contiene siempre. El motor no depende así de ningún almacén externo.

## Garantías

- **At-least-once e idempotente.** Una detección reentregada produce el mismo `alert_id`. Si ya figura en el caso vigente de la cuenta, se descarta (`duplicates`) sin publicar nada. Verificado reprocesando `detections.raw` desde el inicio tras un reinicio: 77 detecciones, 77 duplicadas, 0 alertas nuevas.
- **Orden por cuenta.** `detections.raw` está particionado por `account`, de modo que las alertas de una cuenta se procesan en orden.
- **Instancia única.** El estado es global. Para escalar habría que repartir el estado por partición de `detections.raw` y reconstruir solo la parte asignada en cada rebalanceo.
- Una detección sin `detection_id`, `account` o `typology` se registra y se salta (`invalid`).

## Validación

Simulación offline: los recortes se pasan por las reglas reales del detector y por este motor con las **fechas originales** (sin compresión de tiempo), y cada caso se contrasta con las etiquetas. Un caso es acierto si su cuenta tiene alguna operación de blanqueo.

**`dev_week`** (una semana de tráfico ordinario, 0,3 % de cuentas implicadas): 52 alertas, 45 casos.

| Corte | Casos | Aciertos | Precisión |
|---|---|---|---|
| Prioridad `high` | 14 | 11 | **0,786** |
| Prioridad `medium` | 31 | 10 | 0,323 |
| Estado `escalated` (≥ 2 tipologías) | 7 | 4 | 0,571 |
| Estado `open` (1 tipología) | 38 | 17 | 0,447 |
| Total | 45 | 21 | 0,467 |

La priorización hace su trabajo: un caso de prioridad alta tiene más del doble de probabilidad de ser blanqueo que uno de prioridad media, de modo que el analista que trabaje la cola por prioridad encuentra antes los casos reales. Las 52 alertas coinciden exactamente con los valores de referencia del detector (7 + 14 + 31), lo que confirma que la simulación reproduce las reglas del servicio.

**`laundering_cases`** (concentración deliberada de casos): 348 alertas, 230 casos, precisión 0,970; 0,988 en los escalados frente a 0,960 en los de una tipología. Con el 65 % de las cuentas implicadas casi todo caso es acierto y la muestra apenas discrimina entre prioridades, por el mismo motivo que se explica en la evaluación del detector.

## Variables

| Variable | Por defecto | Significado |
|---|---|---|
| `INPUT_TOPIC` | `detections.raw` | Detecciones de entrada (`DETECTIONS_TOPIC` en `.env`) |
| `ALERTS_TOPIC` | `alerts` | Topic de alertas |
| `CASES_TOPIC` | `cases` | Topic compactado de casos |
| `CONSUMER_GROUP` | `alert-engine` | Grupo de consumo |
| `CASE_WINDOW_DAYS` | `30` | Días (tiempo del evento) sin actividad tras los que una alerta abre caso nuevo |
| `RESTORE_TIMEOUT` | `60` | Segundos máximos para reconstruir el estado al arrancar |
| `LOG_EVERY` | `100` | Frecuencia de registro de progreso (`ALERT_ENGINE_LOG_EVERY` en `.env`) |

Los pesos de la puntuación son constantes documentadas en [scoring.py](alert_engine/scoring.py) y [cases.py](alert_engine/cases.py), no variables de entorno: cambiarlos altera el significado de la prioridad y debe quedar en el historial del código.

## Operación

```bash
docker compose up -d --build alert-engine
docker compose logs -f alert-engine      # ALERTA ... -> case_... vN (estado, prioridad, n alertas)

# Reprocesar las detecciones desde el inicio (idempotente)
docker compose stop alert-engine
docker exec aml-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --group alert-engine --reset-offsets --to-earliest --all-topics --execute
docker compose start alert-engine
```

Empezar de cero los casos exige borrar también el changelog (`cases`): de lo contrario, el motor recupera los casos existentes al arrancar.

Tests:

```bash
cd services/alert-engine
pip install -r requirements.txt pytest
python -m pytest tests
```

## Limitaciones

- **Correlación por cuenta, no por red.** Dos cuentas con alertas que se transfieren fondos entre sí generan casos separados. El grafo ya tiene lo necesario para unirlos (`(:Case)-[:CONCERNS]->(:Account)-[:TRANSFERRED_TO]->(:Account)<-[:CONCERNS]-(:Case)`); es el siguiente paso natural de la correlación.
- **El contexto es el de la transacción de disparo.** En las reglas con estado, un tercer país de alto riesgo en una transferencia anterior de la ventana no se refleja en la alerta.
- **Pesos de partida.** Se han validado en su efecto (la prioridad alta concentra los aciertos), pero no se han optimizado; con una muestra pequeña de casos reales en `dev_week`, ajustarlos sería sobreajustar.
- **Reproducción acelerada.** Las detecciones de los modos `rate` y `accelerated` llevan marcas de tiempo comprimidas (ver la nota del README raíz), y la ventana de 30 días agrupa entonces más de lo que agruparía en tiempo real.
