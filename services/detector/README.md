# detector

Microservicio de detección de patrones AML. Consume transacciones ya
enriquecidas del topic `transactions.enriched`, evalúa un conjunto de reglas
configurables y publica los eventos de detección en `detections.raw`.

```mermaid
flowchart LR
    T[[transactions.enriched]] --> D[detector]
    D --> R1[integration]
    D --> R2[structuring]
    D --> R3[layering]
    R1 & R2 & R3 --> E[[detections.raw]]
    E --> G[gui]
```

## Diseño

Cada tipología se implementa como una regla independiente dentro del mismo
servicio. Todas reciben la misma transacción y deciden por separado si emiten
una detección, de modo que una operación puede activar una, varias o ninguna.
Añadir una tipología nueva consiste en escribir un módulo en `rules/` y
registrarlo, sin modificar el resto.

La alternativa, un servicio por tipología, se descartó porque obligaría a
consumir el mismo flujo tantas veces como reglas existan, multiplicando el
tráfico de red sin aportar aislamiento real: las reglas comparten el mismo ciclo
de vida y se despliegan conjuntamente.

El detector se sitúa aguas abajo del enricher y no del inyector. La razón es que
varias de las señales que necesita no viajan en la transacción original sino que
las añade el enriquecimiento: la naturaleza de la cuenta de destino, su país o
los indicadores de riesgo del cliente. Consumir el flujo en bruto obligaría a
replicar en este servicio las consultas que el enricher ya resuelve.

Las reglas se dividen en dos familias según necesiten o no recordar operaciones
anteriores. Las que se resuelven con la transacción en curso no guardan nada
entre eventos; las que evalúan un patrón distribuido en el tiempo mantienen
estado por cuenta, con las implicaciones de memoria y de reinicio que se
describen en cada caso.

## Garantía de entrega

La entrega es *al menos una vez*. El detector desactiva la confirmación
automática de posiciones y confirma él mismo, siempre después de que las
detecciones originadas por un evento se hayan publicado. Si el servicio cae
entre ambos momentos, el evento se vuelve a consumir y sus detecciones se
emiten de nuevo.

Que esa repetición sea inocua depende de cómo se construye el identificador de
la detección. No es un valor aleatorio ni un contador, sino el resumen SHA-256
del identificador de la transacción y de la versión de la regla, de modo que una
detección repetida llega siempre con el mismo identificador y el consumidor
posterior puede descartarla.

La confirmación se agrupa cada `COMMIT_EVERY` mensajes en lugar de hacerse uno a
uno. El motivo es que cada confirmación síncrona supone una escritura en el
registro interno de desplazamientos de Kafka: a una escritura por transacción,
el coordinador del grupo acaba saturándose y empieza a rechazar peticiones con
`COORDINATOR_NOT_AVAILABLE`. En las pruebas de rendimiento, con confirmación por
mensaje el servicio no pasaba de nueve mil eventos antes de abortar; agrupando
cada 500 completó las reproducciones de 42.045 eventos sin interrupciones.

Agrupar no debilita la garantía: lo que se reprocesa tras una caída son como
mucho los mensajes del lote en curso, y por lo dicho arriba ese reproceso no
genera detecciones nuevas. Subir `COMMIT_EVERY` reduce la carga sobre el
coordinador y amplía la ventana de reproceso; bajarlo hace lo contrario.

Un fallo de confirmación no termina el proceso. El coordinador puede estar
reequilibrando el grupo o momentáneamente ocupado, así que se reintenta hasta
cinco veces con espera creciente. La alternativa, abortar, costaba además el
estado en memoria de las reglas con ventana.

## Configuración del servicio

| Variable | Defecto | Descripción |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092` | Broker de Kafka |
| `INPUT_TOPIC` | `transactions.enriched` | Topic de entrada |
| `OUTPUT_TOPIC` | `detections.raw` | Topic de salida |
| `CONSUMER_GROUP` | `detector` | Grupo de consumo |
| `COMMIT_EVERY` | `500` | Mensajes procesados entre confirmaciones de posición |
| `LOG_EVERY` | `1000` | Frecuencia de registro de progreso |

Los parámetros propios de cada regla se documentan en su apartado
correspondiente.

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
original. Su contenido es específico de cada regla por diseño: la de integración
aporta la ficha del comercio, la de fraccionamiento el recuento y la suma de la
ventana, y la de estratificación añade a esas dos el número de destinos
distintos. La versión del esquema permanece en `v1` mientras el sobre del evento
no varíe; la versión de la lógica aplicada viaja en el campo `rule`.

Las dos reglas con estado incorporan además `importe_acumulado`, la suma de la
ventana completa, que es la magnitud relevante para quien revise la alerta: en
una detección de este tipo el campo `amount` recoge únicamente la operación que
cerró el patrón y por sí solo no transmite el alcance de lo señalado.

Para que cada detección se pueda justificar operación a operación, las reglas con
estado guardan también:

| Campo | Contenido |
|---|---|
| `operaciones` | Identificadores de las transacciones de la ventana que componen el patrón, en orden; la última es la de disparo |
| `transferencias_minimas` | Número mínimo de transferencias que exige la regla |
| `tipo_operacion` | Tipo de operación que evalúa la regla (`SEPA_CT`) |

Junto con los umbrales que ya incluía la evidencia (`threshold`, `minimo_acumulado`,
`suelo_importe`, `destinos_minimos`, `ventana_horas`), la detección contiene todos
los parámetros con los que se evaluó, de modo que su justificación no depende de
la configuración vigente cuando se consulta. La interfaz contrasta cada criterio
con lo observado y muestra las operaciones a partir de estos campos.

El campo `severity` tampoco es fijo: cada regla emite con la gravedad que
corresponde a su fiabilidad, según se indica en su apartado.

El evento se publica con clave `account`, de forma que todas las detecciones de
una misma cuenta queden en la misma partición y lleguen ordenadas al motor de
alertas y a la interfaz.

## Evaluación

Las métricas de todas las reglas se calculan contra
`samples/laundering_cases/labels.csv`, una capa que no entra en el flujo de
procesamiento y se emplea únicamente para medir.

Dado el desbalanceo del conjunto, la exactitud global carece de valor
informativo: un clasificador que no emitiera ninguna alerta acertaría en más del
99,8 % de los casos sin detectar nada. Se emplean por tanto la precisión, que
indica cuántas de las alertas emitidas eran correctas; la exhaustividad, que
indica cuántos de los casos existentes se han encontrado; y su media armónica,
que permite comparar configuraciones.

**Sobre la representatividad.** La muestra `laundering_cases` se construyó
concentrando deliberadamente los casos de blanqueo, por lo que la proporción de
operaciones ilícitas que contiene supera con amplitud la del conjunto completo.
Las métricas obtenidas no son directamente trasladables a un flujo con la tasa
base real, donde la precisión descendería al aumentar la proporción de
operaciones legítimas expuestas a cada regla.

### Medición del rendimiento

El servicio incluye dos procedimientos de medida, que responden a preguntas
distintas y no deben confundirse.

`medir_rendimiento.py`, en la raíz del repositorio, mide el coste de evaluación
de las reglas en aislamiento: reproduce las cuatro muestras sin intervención de
Kafka y cronometra la evaluación. Solo usa la biblioteca estándar.

```
python medir_rendimiento.py
```

`detector/medir_latencia.py` mide el flujo completo en funcionamiento. Se
ejecuta después de una reproducción, con los contenedores levantados, y no
modifica nada: lee los dos topics y cruza las marcas `enriched_at` y
`detected_at` que el enricher y el detector dejan en cada mensaje. Devuelve el
caudal, la distribución de la latencia y el número de detecciones repetidas.

```
docker compose run --rm --entrypoint python detector -m detector.medir_latencia
```

No se emplea la marca de tiempo propia de Kafka porque el inyector la
sobrescribe con el instante simulado de la reproducción.

Conviene recordar que los modos de reproducción `rate` y `accelerated`
sustituyen la marca temporal de cada transacción por el instante en que se
publica. Eso comprime el intervalo que cubre la muestra, con lo que las ventanas
de las reglas con estado dejan de discriminar y el recuento de detecciones de
una reproducción no es comparable con el de los cuadernos de validación. Para
medir el acierto de las reglas sirven los cuadernos; para medir el
comportamiento del sistema, estos dos procedimientos.

## Reglas

### Integration

La integración es la fase final del blanqueo: los fondos, ya desvinculados de su
origen, se reincorporan a la economía legal mediante adquisiciones o inversiones
de apariencia ordinaria.

Esta regla no requiere mantener estado: se resuelve con la transacción en curso.
Es, por tanto, la de menor coste computacional y la primera que se implementó.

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

**Identificación del destino como comercio.** El carácter comercial de la cuenta
de destino procede del enriquecimiento, no del identificador de cuenta. El
enricher adjunta un objeto `merchant`, con identificador, categoría y nivel de
riesgo, cuando el destino figura dado de alta como comercio, y `null` cuando no.
La regla comprueba la presencia de ese objeto.

> **Nota de versión.** La primera implementación (`integration.v1`) deducía el
> carácter comercial del prefijo `M` en el identificador de cuenta, convención
> heredada del dataset original. Tras la europeización, las cuentas se
> representan como IBAN y esa convención desaparece. La comprobación se trasladó
> al enriquecimiento (`integration.v2`), que es la fuente correcta: el
> identificador de una cuenta no debería codificar su naturaleza. Las métricas de
> la regla no varían.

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
obligatoria son, en cambio, cifras establecidas por la normativa. AUSTRAC, el
regulador sobre cuyo marco calibra su generador el conjunto empleado, fija el
suyo en 10 000 AUD, y el Reglamento (UE) 2024/1624 establece el límite europeo al
uso de efectivo en 10 000 €. Anclar el parámetro a esa referencia proporciona un
criterio estable.

| Parámetro | Defecto | Descripción |
|---|---|---|
| `INTEGRATION_ENABLED` | `true` | Activa o desactiva la regla |
| `INTEGRATION_AMOUNT_THRESHOLD` | `10000` | Umbral de importe en euros |

**Limitación conocida.** La regla detecta el momento de la integración, no la
procedencia ilícita de los fondos. Una compra legítima de importe elevado a un
comercio producirá una detección. Esto es esperable en un sistema de vigilancia
transaccional y se mitiga en la fase de correlación de alertas, donde la
detección se cruza con el historial de la cuenta.

#### Validación

**Resultados con el umbral adoptado (10 000 €)**

| Métrica | Valor |
|---|---|
| Precisión | 0,9661 |
| Exhaustividad | 0,9828 |
| F1 | 0,9744 |

Matriz de confusión sobre 47 282 transacciones: 57 verdaderos positivos, 2
falsos positivos y 1 falso negativo. Los dos falsos positivos representan el
0,004 % de las transacciones evaluadas, proporción que la fase posterior de
correlación de alertas absorbe sin impacto apreciable sobre la carga de trabajo
del analista.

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

**Valores de referencia por muestra**

Resultados esperados con el umbral adoptado. Sirven como comprobación de
regresión: cualquier modificación de la regla que altere estas cifras debe
justificarse.

| Muestra | Transacciones | Integraciones reales | Alertas | VP | FP | FN | Precisión | Exhaustividad |
|---|---|---|---|---|---|---|---|---|
| `smoke_day` | 10 222 | 0 | 1 | 0 | 1 | 0 | 0,0000 | n/a |
| `dev_week` | 42 045 | 7 | 7 | 7 | 0 | 0 | 1,0000 | 1,0000 |
| `laundering_cases` | 47 282 | 58 | 59 | 57 | 2 | 1 | 0,9661 | 0,9828 |

La muestra `smoke_day` no contiene ningún caso de integración, por lo que la
exhaustividad no está definida. La única detección que produce corresponde a una
operación legítima de importe elevado dirigida a un comercio: es la
materialización de la limitación descrita más arriba, y supone un falso positivo
sobre 10 222 transacciones (0,01 %).

El procedimiento completo de medición está documentado en
`notebooks/validacion_integration.ipynb`.


### Structuring

El fraccionamiento consiste en dividir una cantidad que habría sido obligada a
declarar, en varias transferencias menores, cada una por debajo del umbral, de
modo que ninguna active la obligación por sí sola. El patrón no reside en la
transacción sino en el conjunto, por lo que esta regla es la primera del sistema
que necesita mantener estado.

**Señales discriminantes observadas en `samples/laundering_cases`:**

| Señal | Fraccionamiento | Operaciones legítimas |
|---|---|---|
| Tipo de operación | 100 % `SEPA_CT` | 25 % |
| Importe máximo entre transferencias SEPA | 23 770 € | 9 295 € |
| Transferencias por cuenta (mediana) | 2 | — |
| Duración del caso (mediana / p75) | 26 h / 53 h | — |

El tipo de operación reduce el universo de búsqueda a menos de una cuarta parte
antes de evaluar nada más. Entre las transferencias SEPA legítimas no se observa
ninguna por encima de 9 295 €, de modo que separar lo sospechoso de lo legítimo
resulta asequible. La dificultad está en otro sitio, como se detalla en la
validación.

**Condición de disparo:**

```
SI la operación es una transferencia SEPA
   Y su importe < UMBRAL_IMPORTE
   Y en la ventana de las últimas VENTANA_HORAS, desde la misma cuenta de origen,
     se han observado MINIMO_TRANSFERENCIAS o más transferencias con esa condición
     cuya suma acumulada >= MINIMO_ACUMULADO
ENTONCES emitir detección(STRUCTURING, severidad=MEDIA) sobre la cuenta de origen
```

Cada condición traduce un elemento de la definición: la primera acota el
instrumento, la segunda recoge el rasgo esencial, que cada pieza quede por debajo
del límite, y la tercera comprueba que la suma sí lo habría superado, es decir,
que existía una obligación de declarar que el fraccionamiento evita.

**Unidad de alerta: la cuenta, no la transacción.** Es la diferencia de fondo
respecto a la regla de integración y conviene explicarla, porque condiciona tanto
las métricas como la experiencia del analista.

La integración evalúa una propiedad *de la transacción*: este pago va a un
comercio y supera el umbral. El fraccionamiento evalúa una propiedad *de la
cuenta durante un periodo*: esta cuenta ha repartido en varias transferencias una
cantidad que habría obligado a declarar. La transacción que cierra el patrón no
es más sospechosa que las anteriores.

La primera implementación emitía una detección por cada transacción que mantenía
la ventana por encima del umbral, lo que producía una mediana de dos alertas por
cuenta y hasta diez en el peor caso. El detector no señalaba un patrón, señalaba
repetidamente cada pieza del patrón. La versión actual emite **una detección por
cuenta**, aplicando un periodo de enfriamiento tras el cual la cuenta vuelve a
ser elegible. El efecto sobre las métricas se recoge en la validación.

**Elección de los parámetros.** El umbral se mantiene en 10 000 €, el mismo que
emplea la regla de integración y con idéntica justificación normativa. El
acumulado exigido se fija también en 10 000 € por coherencia con la definición:
lo que debe superarse es precisamente el importe que habría obligado a declarar.
La ventana de 48 h cubre el percentil 75 de la duración de los casos observados,
y el mínimo de dos transferencias es la mediana. El enfriamiento de 168 h es una
decisión operativa: busca que un mismo caso no se notifique dos veces dentro del
plazo razonable de revisión de un expediente.

| Parámetro | Defecto | Descripción |
|---|---|---|
| `STRUCTURING_ENABLED` | `true` | Activa o desactiva la regla |
| `STRUCTURING_TRANSFER_TYPE` | `SEPA_CT` | Tipo de operación evaluado |
| `STRUCTURING_THRESHOLD` | `10000` | Importe máximo de cada transferencia |
| `STRUCTURING_MIN_TRANSFERS` | `2` | Transferencias mínimas en la ventana |
| `STRUCTURING_MIN_TOTAL` | `10000` | Suma acumulada mínima en la ventana |
| `STRUCTURING_WINDOW_HOURS` | `48` | Amplitud de la ventana deslizante |
| `STRUCTURING_COOLDOWN_HOURS` | `168` | Enfriamiento entre detecciones de una misma cuenta |

**Estado y consumo de memoria.** Cada cuenta de origen mantiene una cola con sus transferencias candidatas recientes; al procesar una operación se descartan las que han quedado fuera de la ventana. Se guarda además el instante de la última detección de cada cuenta, para aplicar el enfriamiento. El estado crece con el número de cuentas activas y no con el volumen de transacciones procesadas.

El servicio ejecuta periódicamente una purga que elimina las cuentas cuya última operación quedó fuera de la ventana, ya que no pueden contribuir a ninguna detección hasta que vuelvan a operar, momento en el que su cola se recrea. Sobre samples/laundering_cases, 47 282 transacciones dejan 434 cuentas en memoria sin purga, 232 purgando cada 1 000 eventos y 157 purgando cada 100. Las detecciones emitidas son idénticas en los tres casos, de modo que la purga reduce el consumo sin alterar el resultado.

Tiempo del evento frente a reloj del servicio: la ventana se calcula sobre la marca temporal que viaja en el evento y no sobre la hora del servidor. La diferencia es relevante porque el inyector admite reproducción acelerada: con el reloj del servicio, una ventana de 48 horas del conjunto de datos transcurriría en segundos reales y no llegaría a cerrarse nunca. Tomando el tiempo del evento, la regla produce el mismo resultado en los tres modos de reproducción. El orden de llegada importa por el mismo motivo: la regla solo es correcta si las operaciones de una misma cuenta llegan ordenadas, lo que el particionado por nameOrig garantiza a lo largo de toda la cadena.

Pérdida de estado ante un reinicio: a diferencia de la regla de integración, que se resuelve con la transacción en curso, esta depende de un estado que reside únicamente en memoria. Si el servicio se reinicia, las ventanas se vacían y durante las 48 horas siguientes la regla detectará de menos, al no recordar las transferencias anteriores a la interrupción. Las detecciones ya emitidas no se ven afectadas, puesto que residen en el topic de salida.

Resolverlo exigiría persistir el estado en un almacén externo o reconstruirlo al arrancar reprocesando la ventana desde el topic de entrada. Ambas opciones son viables, ya que el consumidor podría retroceder su posición de lectura, pero introducen una dependencia adicional o un tiempo de arranque proporcional al volumen de la ventana. Se ha optado por asumir la limitación, dado que en el entorno experimental los reinicios son controlados y la pérdida es temporal y acotada.

#### Validación

El acierto se define sobre la cuenta: una detección es correcta si la cuenta
señalada tiene alguna operación etiquetada como fraccionamiento.

**Efecto de la unidad de alerta**

| Unidad | Alertas | Precisión | Exhaustividad | F1 |
|---|---|---|---|---|
| Transacción | 277 | 0,3574 | 0,2845 | 0,3168 |
| **Cuenta** | **123** | **0,4174** | **0,4211** | **0,4192** |

Las tres métricas mejoran a la vez, lo que es poco habitual: no se trata de un
intercambio entre precisión y exhaustividad sino de una medición más adecuada al
objeto. El volumen de alertas se reduce a la mitad. La condición de disparo es
idéntica en ambas filas; lo único que cambia es qué se cuenta como una alerta.

**Composición de las cuentas señaladas**

De las 115 cuentas señaladas, 48 tienen operaciones de fraccionamiento, 66 están
implicadas en blanqueo de otra tipología y **una sola opera exclusivamente de
forma legítima**.

La regla discrimina por tanto entre operativa lícita e ilícita, pero no atribuye
correctamente la tipología. El motivo es que las distintas tipologías de este
conjunto comparten instrumento (`SEPA_CT`), rango de importes y naturaleza de las
cuentas implicadas; lo único que las separa es la estructura que forman, y esa
estructura no se reconstruye con la información disponible en el flujo.

Conviene no sobreinterpretar el dato de que 114 de 115 cuentas señaladas estén
implicadas en blanqueo. En esta muestra lo están 284 de las 434 cuentas, de modo
que la cifra refleja sobre todo la concentración deliberada de casos. Cuantificar
con rigor la separación entre lícito e ilícito exigiría una muestra con una
proporción realista de cuentas limpias.

**Sensibilidad**

| Ventana | Mín. transf. | Acumulado | Detecciones | Precisión | Exhaustividad | F1 |
|---|---|---|---|---|---|---|
| 24 h | 2 | 10 000 € | 75 | 0,4306 | 0,2719 | 0,3333 |
| 24 h | 3 | 10 000 € | 46 | 0,5435 | 0,2193 | 0,3125 |
| **48 h** | **2** | **10 000 €** | **123** | **0,4174** | **0,4211** | **0,4192** |
| 48 h | 2 | 15 000 € | 45 | 0,5333 | 0,2105 | 0,3019 |
| 48 h | 2 | 20 000 € | 18 | 0,6667 | 0,1053 | 0,1818 |
| 48 h | 3 | 10 000 € | 90 | 0,4186 | 0,3158 | 0,3600 |
| 72 h | 2 | 10 000 € | 151 | 0,4104 | 0,4825 | 0,4435 |
| 72 h | 2 | 20 000 € | 28 | 0,6429 | 0,1579 | 0,2535 |

Endurecer el acumulado mejora la precisión y degrada la exhaustividad con mucha
mayor intensidad: pasar de 10 000 € a 20 000 € sube la precisión del 42 % al 67 %
pero deja sin detectar nueve de cada diez casos.

> **Advertencia sobre la elección de parámetros.** Las muestras semanales
> sugieren una configuración distinta: con un acumulado de 20 000 €, la precisión
> sobre `dev_week` asciende a 0,750. Esa mejora aparente no debe adoptarse. Por
> un lado, `dev_week` contiene únicamente ocho cuentas que fraccionan, y con esa
> cantidad un acierto de más o de menos desplaza la precisión más de diez puntos.
> Por otro, la confirmación sobre `realtime_week` es ilusoria: ambas muestras
> comparten el 95,6 % de sus transacciones y las mismas ocho cuentas, de modo que
> no constituyen validaciones independientes. Se mantiene el valor normativo.

**Valores de referencia por muestra**

| Muestra | Transacciones | Cuentas con fraccionamiento | Detecciones | VP | FP | Precisión | Exhaustividad |
|---|---|---|---|---|---|---|---|
| `smoke_day` | 10 222 | 4 | 2 | 0 | 2 | 0,0000 | 0,0000 |
| `dev_week` | 42 045 | 8 | 14 | 4 | 10 | 0,2857 | 0,5000 |
| `laundering_cases` | 47 282 | 114 | 123 | 48 | 67 | 0,4174 | 0,4211 |

**Limitación de las etiquetas.** El campo `structuring_threshold_proximity` de
`typology_details.csv` correlaciona exactamente −1 con el importe, de donde se
deduce que el generador emplea un umbral de 10 000 €. Sin embargo, 72 de las 348
operaciones etiquetadas como fraccionamiento, el 20,7 %, superan ese umbral, lo
que contradice la definición del patrón: una transferencia de 13 700 € no
fracciona nada. Ninguna regla construida sobre la definición doctrinal puede
recuperar esas operaciones, de modo que el techo de exhaustividad no es un límite
de la regla sino de la correspondencia entre la etiqueta y el fenómeno que
nombra.

Por este motivo la regla se emite con severidad media, frente a la severidad alta
de la integración, y conviene valorar su activación en función del volumen de
alertas que el equipo de cumplimiento pueda absorber.

El procedimiento completo de medición está documentado en
`notebooks/validacion_structuring.ipynb`.

### Layering

La estratificación es la fase intermedia del blanqueo: entre la colocación de los
fondos y su reincorporación a la economía legal se interponen movimientos cuyo
único objeto es romper el rastro que une el dinero con su origen.

**El patrón canónico no está en los datos.** La forma de manual de la
estratificación es la cadena: la cuenta A transfiere a B y B transfiere a C,
de modo que el rastro se alarga en saltos sucesivos. Antes de implementar nada se
comprobó si esa estructura existe en la muestra, y no existe. Las cuentas que
reciben fondos en operaciones etiquetadas como estratificación sí vuelven a
emitir después —244 transferencias en `dev_week`—, pero todas esas emisiones
están etiquetadas como operativa normal: el generador construye el primer salto y
no el segundo. Perseguir la cadena sobre estos datos no habría medido nada,
porque no hay ningún segundo salto que encontrar.

**Reformulación.** La regla se construye por tanto sobre la traza que sí
permanece en el lado del emisor: la dispersión. Una cuenta que en pocos días
reparte varias transferencias materiales entre destinos distintos presenta la
morfología de un reparto deliberado, y esa morfología es observable con una sola
pasada sobre el flujo.

El perfil medido respalda la reformulación, pero solo si se mira por encima del
suelo de materialidad. Contando las transferencias SEPA de 1 000 € o más, las
cuentas implicadas en estratificación median 11 operaciones hacia 8,5 destinos
distintos sobre `laundering_cases`, frente a 5 operaciones hacia 5 destinos en el
resto de cuentas; sobre `dev_week` la separación es de 3 operaciones hacia 3
destinos frente a 1 hacia 1. Sin ese suelo la distinción se borra: medidas sobre
todas las transferencias SEPA, ambos grupos median 12 destinos distintos y la
morfología deja de separar nada. Esto es lo que justifica el parámetro y lo que
anticipa el resultado de la exploración de sensibilidad.

La condición adoptada es la siguiente. Se consideran únicamente transferencias
SEPA de 1 000 € o más. Si una cuenta de origen acumula al menos tres de ellas
dentro de una ventana de 72 horas y esas transferencias se dirigen a tres
destinos distintos o más, se emite una detección sobre la cuenta, que no vuelve a
ser elegible durante las 168 horas siguientes.

**Elección de los parámetros.** La mecánica de estado es la misma que la del
fraccionamiento, y la diferencia está en la condición: donde el fraccionamiento
acumula importe por debajo de un umbral, la estratificación cuenta destinos
distintos por encima de un suelo. El suelo de materialidad de 1 000 € es el
parámetro decisivo y no tiene origen normativo sino empírico: sin él, y dejando
el resto de la configuración intacta, la regla señala 355 cuentas con una
precisión de 0,2986, porque dispersar importes pequeños entre muchos destinos es
también el perfil de una cuenta corriente ordinaria pagando recibos. La ventana de 72 h y el mínimo de tres destinos son los valores
que maximizan F1 en la exploración recogida más abajo. El enfriamiento de 168 h se
mantiene por coherencia con el fraccionamiento.

| Parámetro | Defecto | Descripción |
|---|---|---|
| `LAYERING_ENABLED` | `true` | Activa o desactiva la regla |
| `LAYERING_TRANSFER_TYPE` | `SEPA_CT` | Tipo de operación evaluado |
| `LAYERING_AMOUNT_FLOOR` | `1000` | Importe mínimo para que una transferencia cuente |
| `LAYERING_MIN_TRANSFERS` | `3` | Transferencias mínimas en la ventana |
| `LAYERING_MIN_DESTINATIONS` | `3` | Destinos distintos mínimos en la ventana |
| `LAYERING_WINDOW_HOURS` | `72` | Amplitud de la ventana deslizante |
| `LAYERING_COOLDOWN_HOURS` | `168` | Enfriamiento entre detecciones de una misma cuenta |

**Estado y consumo de memoria.** Cada cuenta de origen mantiene una cola con sus transferencias candidatas recientes, de la que se descartan las que quedan fuera de la ventana; a diferencia del fraccionamiento, cada entrada guarda además la cuenta de destino, necesaria para contar destinos distintos. El estado crece con el número de cuentas activas y no con el volumen de transacciones procesadas. Sobre `samples/laundering_cases`, 47 282 transacciones dejan 429 cuentas en memoria sin purga, 102 como máximo purgando cada 1 000 eventos y 74 purgando cada 100. Las 166 detecciones emitidas son idénticas en los tres casos, de modo que la purga reduce el consumo sin alterar el resultado.

Las consideraciones sobre el tiempo del evento frente al reloj del servicio, el
orden de llegada garantizado por el particionado y la pérdida de estado ante un
reinicio son las mismas que se detallan en la regla de fraccionamiento, con la
ventana de 72 horas en lugar de 48. Ambas reglas comparten de hecho la lectura de
la marca temporal, extraída a `rules/comun.py`.

#### Validación

El acierto se define sobre la cuenta, igual que en el fraccionamiento: una
detección es correcta si la cuenta señalada tiene alguna operación etiquetada
como estratificación.

**Valores de referencia por muestra**

| Muestra | Transacciones | Cuentas con estratificación | Detecciones | VP | FP | Precisión | Exhaustividad |
|---|---|---|---|---|---|---|---|
| `smoke_day` | 10 222 | 13 | 3 | 2 | 1 | 0,6667 | 0,1538 |
| `dev_week` | 42 045 | 13 | 31 | 6 | 25 | 0,1935 | 0,4615 |
| `laundering_cases` | 47 282 | 114 | 131 | 83 | 48 | 0,6336 | 0,7281 |

Sobre `laundering_cases` la regla alcanza un F1 de 0,6776, el mejor de las tres
tipologías después de la integración. Las 131 cuentas señaladas corresponden a
166 eventos de disparo, de modo que el enfriamiento consolida en una sola alerta
los repartos que se prolongan más de una semana.

**La precisión depende de la muestra en que se mide**

La misma regla, con los mismos parámetros, pasa de una precisión de 0,6336 sobre
`laundering_cases` a 0,1935 sobre `dev_week`. La diferencia no está en el
algoritmo sino en la composición de cada muestra: en `laundering_cases` el 65 % de
las cuentas está implicado en blanqueo, mientras que en `dev_week` lo está el
0,3 %. Cuando el fenómeno es raro, cada falso positivo pesa mucho más, y una regla
morfológica como esta señala necesariamente cuentas legítimas con operativa
intensa.

Este efecto no es un defecto de la medición sino el motivo por el que las cifras
obtenidas sobre una muestra concentrada no deben presentarse como rendimiento
esperable en producción. La curva completa se recoge en
`notebooks/sensibilidad_layering.png`.

**Composición de las cuentas señaladas**

De las 131 cuentas señaladas en `laundering_cases`, 83 tienen operaciones de
estratificación, 43 están implicadas en blanqueo de otra tipología y **cinco
operan exclusivamente de forma legítima**. La regla discrimina por tanto entre
operativa lícita e ilícita mejor de lo que atribuye la tipología, igual que
ocurría con el fraccionamiento y por el mismo motivo: las tipologías de este
conjunto comparten instrumento y rango de importes, y lo único que las separa es
la estructura que forman. Vale aquí la misma advertencia: con 284 de 434 cuentas
implicadas en blanqueo, la cifra refleja sobre todo la concentración deliberada
de casos.

**Sensibilidad** (sobre `laundering_cases`)

| Ventana | Destinos | Suelo | Detecciones | Precisión | Exhaustividad | F1 |
|---|---|---|---|---|---|---|
| 48 h | 3 | 0 € | 319 | 0,3103 | 0,8684 | 0,4573 |
| 48 h | 3 | 1 000 € | 105 | 0,6000 | 0,5526 | 0,5753 |
| 48 h | 3 | 5 000 € | 29 | 0,5862 | 0,1491 | 0,2378 |
| 48 h | 4 | 1 000 € | 27 | 0,3704 | 0,0877 | 0,1418 |
| 72 h | 3 | 0 € | 355 | 0,2986 | 0,9298 | 0,4520 |
| **72 h** | **3** | **1 000 €** | **131** | **0,6336** | **0,7281** | **0,6776** |
| 72 h | 3 | 5 000 € | 41 | 0,6585 | 0,2368 | 0,3484 |
| 72 h | 4 | 1 000 € | 54 | 0,5741 | 0,2719 | 0,3690 |
| 72 h | 5 | 1 000 € | 18 | 0,5000 | 0,0789 | 0,1364 |

La configuración adoptada es la que maximiza F1 en toda la rejilla explorada.
Exigir un cuarto destino distinto cuesta más de la mitad de la exhaustividad sin
mejorar la precisión, y subir el suelo a 5 000 € apenas la mejora mientras deja
sin detectar tres de cada cuatro casos. El suelo de 1 000 € es, en cambio, el
parámetro que más aporta: eliminarlo multiplica por 2,7 el volumen de alertas y
reduce la precisión a menos de la mitad.

Por este motivo la regla se emite con severidad media, igual que el
fraccionamiento y frente a la severidad alta de la integración.

El procedimiento completo de medición está documentado en
`notebooks/validacion_layering.ipynb`.
