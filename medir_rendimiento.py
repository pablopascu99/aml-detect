"""Mide el coste de evaluacion del motor de deteccion, sin Kafka.

Uso: ejecutar desde la raíz con:  python medir_rendimiento.py

Reproduce las cuatro muestras contra las tres reglas del detector y mide
cuanto tarda la evaluacion. No levanta contenedores ni necesita Kafka: aisla
el coste de la logica de deteccion del coste de transporte de los mensajes.

Solo usa la biblioteca estandar de Python, de modo que no requiere instalar
nada.
"""
import csv
import os
import platform
import sys
import time

RAIZ = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(RAIZ, "services", "detector"))

from detector.config import Settings       # noqa: E402
from detector.rules import crear_reglas    # noqa: E402

MUESTRAS = ["smoke_day", "dev_week", "realtime_week", "laundering_cases"]
REPETICIONES = 5


def leer_csv(ruta):
    with open(ruta, newline="", encoding="utf-8") as fichero:
        return list(csv.DictReader(fichero))


def construir_eventos(muestra):
    """Arma los eventos tal como los recibe el detector desde el enricher."""
    carpeta = os.path.join(RAIZ, "samples", muestra)
    transacciones = leer_csv(os.path.join(carpeta, "transactions.csv"))

    enriquecimiento = {}
    for fila in leer_csv(os.path.join(carpeta, "enrichment.csv")):
        enriquecimiento[fila["transaction_id"]] = fila

    eventos = []
    for fila in transacciones:
        extra = enriquecimiento.get(fila["transaction_id"], {})
        comercio = None
        if extra.get("merchant_id"):
            comercio = {"id": extra["merchant_id"],
                        "category": extra.get("merchant_category"),
                        "risk_level": extra.get("merchant_risk_level"),
                        "avg_transaction": extra.get("merchant_avg_transaction")}
        eventos.append({"transaction_id": fila["transaction_id"],
                        "timestamp": fila["timestamp"],
                        "type": fila["type"],
                        "amount": float(fila["amount"]),
                        "nameOrig": fila["nameOrig"],
                        "nameDest": fila["nameDest"],
                        "enrichment": {"merchant": comercio}})

    # El detector recibe los eventos en orden cronologico, igual que los publica
    # el inyector; las reglas con ventana dependen de ese orden.
    eventos.sort(key=lambda e: e["timestamp"])
    return eventos


def main():
    settings = Settings.from_env()
    print(f"Equipo  : {platform.processor() or platform.machine()}")
    print(f"Sistema : {platform.system()} {platform.release()}")
    print(f"Python  : {platform.python_version()}")
    print(f"Reglas  : {len(crear_reglas(settings))}")
    print(f"Medida  : mejor de {REPETICIONES} repeticiones\n")

    print(f"{'Muestra':<18} {'Eventos':>9} {'Tiempo':>10} {'Eventos/s':>12} "
          f"{'us/evento':>11} {'Detecciones':>12}")
    for muestra in MUESTRAS:
        eventos = construir_eventos(muestra)
        tiempos, detecciones = [], 0
        for _ in range(REPETICIONES):
            reglas = crear_reglas(settings)          # estado limpio en cada pasada
            detecciones = 0
            inicio = time.perf_counter()
            for evento in eventos:
                for regla in reglas:
                    if regla.evaluar(evento) is not None:
                        detecciones += 1
            tiempos.append(time.perf_counter() - inicio)
        mejor = min(tiempos)
        print(f"{muestra:<18} {len(eventos):>9,} {mejor:>9.3f}s "
              f"{len(eventos)/mejor:>12,.0f} {mejor/len(eventos)*1e6:>11.2f} "
              f"{detecciones:>12,}")


if __name__ == "__main__":
    main()
