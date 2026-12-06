"""Mide la latencia y el caudal del flujo completo, leyendo de Kafka.

Se ejecuta DESPUES de una reproduccion, cuando el inyector ya ha terminado. No
modifica nada: solo lee los dos topics desde el principio y cruza las marcas de
tiempo que los propios servicios dejan en cada mensaje.

    enriched_at   la pone el enriquecedor al publicar en transactions.enriched
    detected_at   la pone el detector al publicar en detections.raw

La diferencia entre ambas es la latencia de deteccion: lo que tarda el detector
en consumir un evento, evaluar las tres reglas y publicar el resultado. No se
usa la marca de tiempo de Kafka porque el inyector la sobrescribe con el tiempo
simulado del conjunto de datos, no con el reloj real.

El caudal se obtiene del reparto de las marcas enriched_at a lo largo de la
reproduccion. En modo rate el inyector impone el ritmo, de modo que la cifra
refleja la cadencia configurada; en modo accelerated publica tan rapido como
puede, de modo que la cifra se aproxima a la capacidad del sistema.

Uso, desde la raiz del repositorio y con los contenedores levantados:

    docker compose run --rm --entrypoint python detector -m detector.medir_latencia
"""
import json
import os
import statistics
import sys
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, TopicPartition


SERVIDORES = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC_ENTRADA = os.environ.get("INPUT_TOPIC", "transactions.enriched")
TOPIC_SALIDA = os.environ.get("OUTPUT_TOPIC", "detections.raw")
ESPERA = float(os.environ.get("MEDICION_TIMEOUT", 10))


def _instante(texto):
    """Convierte una marca ISO en segundos, o None si no es interpretable."""
    if not texto:
        return None
    try:
        return datetime.fromisoformat(str(texto).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _consumidor(sufijo):
    return Consumer({
        "bootstrap.servers": SERVIDORES,
        "group.id": f"medicion-{sufijo}-{os.getpid()}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
    })


def leer_topic(topic):
    """Devuelve todos los mensajes del topic y comprueba que no falta ninguno.

    Se parte de la posicion mas antigua que el broker conserva, no de la cero,
    porque la retencion puede haber eliminado los primeros segmentos. Al
    terminar se contrasta lo leido con lo que el broker declara disponible, de
    modo que una lectura incompleta se detecta en lugar de pasar por buena.
    """
    consumidor = _consumidor(topic.replace(".", "-"))
    particiones = sorted(consumidor.list_topics(topic, timeout=ESPERA).topics[topic].partitions)

    asignacion, disponibles = [], 0
    for p in particiones:
        primera, ultima = consumidor.get_watermark_offsets(
            TopicPartition(topic, p), timeout=ESPERA, cached=False)
        disponibles += max(0, ultima - primera)
        if ultima > primera:
            asignacion.append(TopicPartition(topic, p, primera))
    if not asignacion:
        consumidor.close()
        return [], 0, 0

    consumidor.assign(asignacion)
    mensajes, agotadas, vacios = [], set(), 0
    try:
        while len(agotadas) < len(asignacion):
            msg = consumidor.poll(ESPERA)
            if msg is None:
                # Una espera en vacio no significa que no queden mensajes: solo
                # se abandona tras varias seguidas, y entonces el recuento final
                # delatara que la lectura quedo corta.
                vacios += 1
                if vacios >= 3:
                    break
                continue
            vacios = 0
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    agotadas.add(msg.partition())
                    continue
                raise RuntimeError(msg.error())
            try:
                mensajes.append(json.loads(msg.value()))
            except (ValueError, TypeError):
                continue
    finally:
        consumidor.close()
    return mensajes, disponibles, len(particiones)


def percentil(valores, fraccion):
    if not valores:
        return float("nan")
    orden = sorted(valores)
    posicion = min(int(fraccion * len(orden)), len(orden) - 1)
    return orden[posicion]


def main():
    print(f"Servidores : {SERVIDORES}")
    print(f"Topics     : {TOPIC_ENTRADA} -> {TOPIC_SALIDA}\n")

    enriquecidos, hay_enr, part_enr = leer_topic(TOPIC_ENTRADA)
    detecciones, hay_det, part_det = leer_topic(TOPIC_SALIDA)

    print("LECTURA")
    print(f"  {TOPIC_ENTRADA:<24} {len(enriquecidos):>7,} leídos de {hay_enr:>7,} "
          f"disponibles en {part_enr} particiones")
    print(f"  {TOPIC_SALIDA:<24} {len(detecciones):>7,} leídos de {hay_det:>7,} "
          f"disponibles en {part_det} particiones")
    incompleta = len(enriquecidos) < hay_enr or len(detecciones) < hay_det
    if incompleta:
        print("  AVISO: la lectura ha quedado incompleta; las cifras de abajo no son fiables.")
        print("  Vuelve a ejecutar la medición, o sube MEDICION_TIMEOUT si persiste.")
    print()

    if not enriquecidos:
        print("No hay mensajes en el topic de entrada. ¿Se ha ejecutado el inyector?")
        return 1

    # ---------------------------------------------------------------- caudal
    sellos = sorted(t for t in (_instante(e.get("enriched_at")) for e in enriquecidos)
                    if t is not None)
    if len(sellos) < 2:
        print("No hay marcas enriched_at suficientes para medir el caudal.")
        return 1

    duracion = sellos[-1] - sellos[0]
    caudal = len(sellos) / duracion if duracion > 0 else float("inf")

    print("CAUDAL")
    print(f"  Eventos procesados      : {len(enriquecidos):,}")
    print(f"  Duración de la ventana  : {duracion:,.1f} s")
    print(f"  Caudal medio            : {caudal:,.1f} eventos/s")

    # El caudal instantaneo mas alto sostenido durante un segundo completo.
    por_segundo = {}
    for t in sellos:
        por_segundo[int(t)] = por_segundo.get(int(t), 0) + 1
    if len(por_segundo) > 2:
        # se descartan el primer y el ultimo segundo, que suelen estar incompletos
        completos = sorted(por_segundo.items())[1:-1]
        if completos:
            print(f"  Caudal máximo (1 s)     : {max(v for _, v in completos):,} eventos/s")

    # -------------------------------------------------------------- latencia
    # ------------------------------------------------------ reprocesamiento
    # La entrega es "al menos una vez": tras un reequilibrio del grupo o un
    # reinicio, los mensajes del lote aun sin confirmar se vuelven a consumir y
    # sus detecciones se publican otra vez. No es un fallo, es el precio de la
    # garantia. Lo que impide que eso contamine el resultado es que el
    # identificador de deteccion se deriva del identificador de la transaccion
    # y de la regla: una deteccion repetida llega con el mismo identificador y
    # el consumidor posterior puede descartarla.
    identificadores = [d.get("detection_id") for d in detecciones if d.get("detection_id")]
    distintos = set(identificadores)
    repetidas = len(identificadores) - len(distintos)

    print("\nDETECCIONES")
    print(f"  Mensajes publicados     : {len(detecciones):>6,}")
    print(f"  Identificadores únicos  : {len(distintos):>6,}")
    print(f"  Repetidos               : {repetidas:>6,}"
          + ("  (reprocesamiento tras reequilibrio o reinicio)" if repetidas else ""))

    por_regla = {}
    for d in detecciones:
        if d.get("detection_id") in distintos:
            por_regla.setdefault(d.get("typology", "?"), set()).add(d.get("detection_id"))
    if por_regla:
        print("  Únicos por tipología    : "
              + ", ".join(f"{k}={len(v)}" for k, v in sorted(por_regla.items())))

    marca_enriquecido = {}
    for e in enriquecidos:
        tid = e.get("transaction_id")
        t = _instante(e.get("enriched_at"))
        if not tid or t is None:
            continue
        # Si una transaccion apareciera mas de una vez en el topic, la primera
        # publicacion es la que corresponde a la deteccion.
        anterior = marca_enriquecido.get(tid)
        if anterior is None or t < anterior:
            marca_enriquecido[tid] = t

    latencias, por_tipologia, vistos, anomalas = [], {}, set(), []
    for d in detecciones:
        # Una deteccion repetida mide el retraso del reproceso, no el del flujo,
        # de modo que solo se conserva la primera aparicion de cada una.
        ident = d.get("detection_id")
        if ident in vistos:
            continue
        vistos.add(ident)

        tid = (d.get("evidence") or {}).get("transaction_id")
        t_det = _instante(d.get("detected_at"))
        t_enr = marca_enriquecido.get(tid)
        if t_det is None or t_enr is None:
            continue
        ms = (t_det - t_enr) * 1000
        if ms < 0:
            # Una deteccion no puede preceder al enriquecimiento de su propia
            # transaccion. Si ocurre, la medida esta contaminada y se aparta en
            # lugar de promediarla con las demas.
            enriquecido_iso = datetime.fromtimestamp(t_enr, timezone.utc).isoformat()
            anomalas.append((tid, d.get("typology"), enriquecido_iso,
                             d.get("detected_at"), ms))
            continue
        latencias.append((t_enr, ms))
        por_tipologia.setdefault(d.get("typology", "?"), []).append(ms)

    print(f"\nLATENCIA DE DETECCIÓN  (enriched_at -> detected_at)")
    if not latencias:
        print("  No se ha podido cruzar ninguna detección con su transacción.")
        return 0

    if anomalas:
        print(f"  ANOMALAS (latencia < 0)  : {len(anomalas):,}  — apartadas del cálculo")
        for tid, tip, t_enr, t_det, ms in anomalas[:5]:
            print(f"     {tid} {tip}: enriquecido {t_enr} / detectado {t_det} ({ms:.1f} ms)")
        print()

    valores = [ms for _, ms in latencias]
    print(f"  Detecciones cruzadas    : {len(valores):,} de {len(detecciones):,}")
    print(f"  Mediana                 : {statistics.median(valores):8.1f} ms")
    print(f"  Media                   : {statistics.fmean(valores):8.1f} ms")
    print(f"  Percentil 95            : {percentil(valores, 0.95):8.1f} ms")
    print(f"  Percentil 99            : {percentil(valores, 0.99):8.1f} ms")
    print(f"  Máximo                  : {max(valores):8.1f} ms")

    # Si el detector no diese abasto, la latencia creceria a lo largo de la
    # reproduccion porque se acumularia retraso de consumo. Comparar el primer
    # y el ultimo tramo lo pone de manifiesto.
    if len(latencias) >= 8:
        orden = [ms for _, ms in sorted(latencias)]
        corte = max(1, len(orden) // 4)
        print(f"\n  Primer cuarto (mediana) : {statistics.median(orden[:corte]):8.1f} ms")
        print(f"  Último cuarto (mediana) : {statistics.median(orden[-corte:]):8.1f} ms")
        print("  (si el segundo es mucho mayor, el detector acumula retraso)")

    if len(por_tipologia) > 1:
        print("\n  Por tipología:")
        for nombre, ms in sorted(por_tipologia.items()):
            print(f"    {nombre:<14} n={len(ms):>4}  mediana={statistics.median(ms):8.1f} ms")

    return 0


if __name__ == "__main__":
    sys.exit(main())
