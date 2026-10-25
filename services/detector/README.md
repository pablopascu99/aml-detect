# detector

Microservicio de detección de patrones AML. Consume transacciones ya
enriquecidas del topic `transactions.enriched`, evalúa un conjunto de reglas
configurables y publica los eventos de detección en `detections.raw`.

```mermaid
flowchart LR
    T[[transactions.enriched]] --> D[detector]
    D --> R1[structuring]
    D --> R2[layering]
    D --> R3[integration]
    R1 & R2 & R3 --> E[[detections.raw]]
    E --> G[gui]
```

## Diseño

Cada tipología se implementa como una regla independiente dentro del mismo
servicio. Todas reciben la misma transacción y deciden por separado si emiten
una detección, de modo que una operación puede activar una, varias o ninguna.
Añadir una tipología nueva consiste en escribir un módulo en `rules/` y
registrarlo, sin modificar el resto.

La alternativa (un servicio por tipología) se descartó porque obligaría a
consumir el mismo flujo tantas veces como reglas existan, multiplicando el
tráfico de red sin aportar aislamiento real: las tres reglas comparten el mismo
ciclo de vida y se despliegan conjuntamente.

El detector se sitúa aguas abajo del enricher y no del inyector. La razón es
que varias de las señales que necesita no viajan en la transacción original
sino que las añade el enriquecimiento: la naturaleza del destino, el país de la
contrapartida o los indicadores de riesgo del cliente. Consumir el flujo en
bruto obligaría a replicar en este servicio las consultas que el enricher ya
resuelve.

## Reglas

### Integration

La integración es la fase final del blanqueo: los fondos, ya desvinculados de su
origen, se reincorporan a la economía legal mediante adquisiciones o inversiones
de apariencia ordinaria.

**Señales discriminantes observadas en `samples/laundering_cases`:**

| Señal | Casos de integración | Transacciones normales |
|---|---|---|
| Destino identificado como comercio | 100 % (58 de 58) | 27 % |
| Importe mínimo | 8 896 € | máximo observado 14 703 € |
| Importe mediano | 42 798 € | p99 = 4 712 € |
| Primer cuartil | 26 593 € | — |

Ninguna de las dos señales resulta suficiente por separado: una cuarta parte de
las operaciones legítimas se dirige también a comercios, y existen operaciones
normales de importe elevado. Es la conjunción de ambas la que discrimina.

**Identificación del destino como comercio.** El carácter comercial de la
contrapartida procede del enriquecimiento, no del identificador de cuenta. El
enricher adjunta un objeto `merchant` —con identificador, categoría y nivel de
riesgo— cuando el destino figura dado de alta como comercio, y `null` cuando no.
La regla comprueba la presencia de ese objeto.

> **Nota de versión.** La primera implementación (`integration.v1`) deducía el
> carácter comercial del prefijo `M` en el identificador de cuenta, convención
> heredada del dataset original. Tras la europeización, las cuentas se
> representan como IBAN y esa convención desaparece. La comprobación se
> trasladó al enriquecimiento (`integration.v2`), que es la fuente correcta:
> el identificador de una cuenta no debería codificar su naturaleza. Las
> métricas de la regla no varían.

**Condición de disparo:**

```
SI el enriquecimiento identifica el destino como comercio
   Y importe > UMBRAL_IMPORTE
ENTONCES emitir detección(INTEGRATION, severidad=ALTA)
```

**Elección del umbral.** Se adopta un valor de 10 000 €, por dos razones de
distinta naturaleza que convergen en la misma cifra.

La primera es empírica. El análisis de sensibilidad documentado en
`notebooks/validacion_integration.ipynb` evalúa la regla sobre ocho valores de
corte y sitúa en 10 000 € el máximo de F1 (0,9744), con una exhaustividad de
0,9828 que identifica 57 de las 58 integraciones presentes en el conjunto.

La segunda, de mayor peso metodológico, es que el valor **no se deriva de los
datos sino de la norma**. Seleccionar el umbral que mejor puntúa sobre una
muestra concreta constituiría un ajuste al conjunto de evaluación, sin garantía
de generalización: el valor óptimo empírico cambiaría con cualquier otra muestra
y la elección carecería de fundamento externo. Los umbrales de declaración
obligatoria son, en cambio, cifras establecidas por la normativa. AUSTRAC (el
regulador sobre el que AMLNet calibra su generador) fija el suyo en 10 000 AUD,
y el Reglamento (UE) 2024/1624 establece el límite europeo al uso de efectivo en
10 000 €. Anclar el parámetro a esa referencia proporciona un criterio estable.

Se acepta en consecuencia un coste de dos falsos positivos sobre 47 282
transacciones evaluadas (0,004 %), proporción que la fase posterior de
correlación de alertas absorbe sin impacto apreciable sobre la carga de trabajo
del analista.

| Parámetro | Defecto | Descripción |
|---|---|---|
| `INTEGRATION_ENABLED` | `true` | Activa o desactiva la regla |
| `INTEGRATION_AMOUNT_THRESHOLD` | `10000` | Umbral de importe en euros |

A diferencia de las otras dos tipologías, esta regla no requiere mantener
estado: se resuelve con la transacción en curso. Es, por tanto, la de menor
coste computacional y la primera que se implementa.

**Limitación conocida.** La regla detecta el momento de la integración, no la
procedencia ilícita de los fondos. Una compra legítima de importe elevado a un
comercio producirá una detección. Esto es esperable en un sistema de vigilancia
transaccional y se mitiga en la fase de correlación de alertas, donde la
detección se cruza con el historial de la cuenta.

### Structuring

Pendiente de implementación. Requiere ventana deslizante por cuenta.

### Layering

Pendiente de implementación. Requiere representación de grafo.

## Configuración del servicio

| Variable | Defecto | Descripción |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092` | Broker |
| `INPUT_TOPIC` | `transactions.enriched` | Topic de entrada |
| `OUTPUT_TOPIC` | `detections.raw` | Topic de salida |
| `CONSUMER_GROUP` | `detector` | Grupo de consumo |
| `LOG_EVERY` | `1000` | Frecuencia de registro de progreso |

## Evento de salida (`schema: detection.v1`)

```json
{
  "detection_id": "det_7f3a9c21",
  "typology": "integration",
  "severity": "high",
  "account": "ES7409296330987092650311",
  "detected_at": "2026-10-25T14:00:00+00:00",
  "rule": "integration.v2",
  "evidence": {
    "transaction_id": "tx_0000007846",
    "amount": 10681.33,
    "nameDest": "AT536678856744393248",
    "merchant_category": "Property Investment",
    "merchant_risk_level": "medium",
    "threshold": 10000
  }
}
```

El campo `evidence` recoge los datos que motivaron la detección, de modo que el
analista de cumplimiento pueda justificar la decisión sin consultar el flujo
original. Desde la versión `v2` incluye la categoría y el nivel de riesgo del
comercio, que permiten priorizar la revisión sin consultas adicionales.

El evento se publica con clave `account`, de forma que todas las detecciones de
una misma cuenta queden en la misma partición y lleguen ordenadas al motor de
alertas y a la interfaz.

## Validación

Las métricas se calculan contra `samples/laundering_cases/labels.csv`, que no
entra en el flujo de procesamiento y se emplea únicamente para evaluación.

**Resultados con el umbral adoptado (10 000 €)**

| Métrica | Valor |
|---|---|
| Precisión | 0,9661 |
| Exhaustividad | 0,9828 |
| F1 | 0,9744 |

Matriz de confusión sobre 47 282 transacciones: 57 verdaderos positivos, 2
falsos positivos, 1 falso negativo.

**Sensibilidad al umbral**

| Umbral | Alertas | Precisión | Exhaustividad | F1 |
|---|---|---|---|---|
| 5 000 € | 385 | 0,1506 | 1,0000 | 0,2619 |
| 8 000 € | 75 | 0,7733 | 1,0000 | 0,8722 |
| **10 000 €** | **59** | **0,9661** | **0,9828** | **0,9744** |
| 12 000 € | 54 | 0,9815 | 0,9138 | 0,9464 |
| 15 000 € | 52 | 1,0000 | 0,8966 | 0,9455 |
| 20 000 € | 46 | 1,0000 | 0,7931 | 0,8846 |
| 25 000 € | 44 | 1,0000 | 0,7586 | 0,8627 |
| 30 000 € | 40 | 1,0000 | 0,6897 | 0,8163 |

El comportamiento es asimétrico: por debajo de 10 000 € la precisión se degrada
con rapidez, mientras que por encima la exhaustividad desciende de forma
gradual.

### Valores de referencia por muestra

Resultados esperados con el umbral de 10 000 €. Sirven como comprobación de
regresión: cualquier modificación de la regla que altere estas cifras debe
justificarse.

| Muestra | Transacciones | Integraciones reales | Detecciones | VP | FP | FN | Precisión | Exhaustividad |
|---|---|---|---|---|---|---|---|---|
| `smoke_day` | 10 222 | 0 | 1 | 0 | 1 | 0 | 0,0000 | n/a |
| `dev_week` | 42 045 | 7 | 7 | 7 | 0 | 0 | 1,0000 | 1,0000 |
| `realtime_week` | 42 019 | 6 | 6 | 6 | 0 | 0 | 1,0000 | 1,0000 |
| `laundering_cases` | 47 282 | 58 | 59 | 57 | 2 | 1 | 0,9661 | 0,9828 |

La muestra `smoke_day` no contiene ningún caso de integración, por lo que la
exhaustividad no está definida. La única detección que produce corresponde a una
operación legítima de importe elevado dirigida a un comercio: es la
materialización de la limitación descrita en el apartado de la regla, y supone
un falso positivo sobre 10 222 transacciones (0,01 %).

**Consideración sobre la representatividad.** El recorte `laundering_cases` se
construyó concentrando deliberadamente los casos de blanqueo, por lo que su tasa
de operativa ilícita supera con amplitud la del conjunto completo. Las métricas
obtenidas no son directamente trasladables a un flujo con la tasa base real,
donde la precisión descendería al aumentar la proporción de operaciones
legítimas expuestas a la regla.

El procedimiento de medición está documentado en
`notebooks/validacion_integration.ipynb`.
