"""Ejercicio 5 (solución): marcador que sobrevive a un reinicio del programa.

Es el ejercicio 3 con StreamingContext.getOrCreate: si se para el programa (Ctrl+C) y se
vuelve a lanzar, el marcador continúa desde el último checkpoint. Al pulsar Ctrl+C, el
programa para de forma ordenada, como en el ejemplo 7.

    python ../socket_server.py --match   # Terminal 1: genera los datos de entrada
    python recoverable_scoreboard.py     # Terminal 2: programa de Spark

Si se cambia el código, hay que borrar la carpeta checkpoint-ejercicio5.
"""

import os
import signal
import sys
import threading

from pyspark import SparkConf, SparkContext
from pyspark.streaming import StreamingContext

# Spark lanza procesos de Python: que usen el mismo intérprete que este programa
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)


def update_sum(new_values, last_sum):
    return sum(new_values) + (last_sum or 0)


def create_context():
    print("No hay checkpoint: empieza el partido")
    # Parada ordenada: como mucho 10 s (por defecto, 10 veces el intervalo de batch)
    conf = SparkConf().set("spark.streaming.gracefulStopTimeout", "10s")
    sc = SparkContext("local[*]", "Ejercicio5MarcadorRecuperable", conf=conf)
    sc.setLogLevel("ERROR")
    ssc = StreamingContext(sc, 5)
    ssc.checkpoint("checkpoint-ejercicio5")

    scoreboard = (ssc.socketTextStream("localhost", 9999)
                  .map(lambda line: line.split(","))
                  .filter(lambda fields: len(fields) == 3 and fields[2] == "gol")
                  .map(lambda e: (e[0], 1))
                  .updateStateByKey(update_sum))
    scoreboard.pprint()
    return ssc


def wait_and_stop_gracefully(ssc):
    """Espera hasta que se pulse Ctrl+C y entonces para de forma ordenada.

    En PySpark, Ctrl+C no para de forma ordenada (ni con spark.streaming.stopGracefullyOnShutdown):
    el manejador de PySpark cancela los trabajos en curso. Por eso Ctrl+C solo marca que hay que
    parar, y después se llama a stop con stopGraceFully=True.
    """
    stop_requested = threading.Event()
    signal.signal(signal.SIGINT, lambda signum, frame: stop_requested.set())
    while not stop_requested.is_set() and not ssc.awaitTerminationOrTimeout(1):
        pass
    print("Parando de forma ordenada: se terminan de procesar los batches pendientes...")
    ssc.stop(stopSparkContext=True, stopGraceFully=True)


if __name__ == "__main__":
    ssc = StreamingContext.getOrCreate("checkpoint-ejercicio5", create_context)
    ssc.sparkContext.setLogLevel("ERROR")
    ssc.start()
    wait_and_stop_gracefully(ssc)
