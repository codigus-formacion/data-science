"""Ejemplo 7 (DStreams): programa que se recupera de un fallo del driver con el checkpoint.

La primera vez, getOrCreate no encuentra checkpoint y llama a create_context().
Si paramos el programa (Ctrl+C) y lo volvemos a lanzar, el StreamingContext se reconstruye
a partir del checkpoint y la cuenta acumulada continúa donde se quedó.

Al pulsar Ctrl+C, el programa para de forma ordenada: antes de terminar procesa los batches
pendientes, para no perder los datos ya recibidos.

Ejecución (con el entorno de Python activado, en dos terminales, desde la carpeta ejemplo7):
    python ../socket_server.py --auto         # Terminal 1: genera los datos de entrada
    python recoverable_network_wordcount.py   # Terminal 2: programa de Spark

Si se cambia el código, hay que borrar la carpeta checkpoint-recoverable.
"""

import os
import signal
import sys
import threading

from pyspark import SparkConf, SparkContext
from pyspark.streaming import StreamingContext

# Spark lanza procesos de Python: que usen el mismo intérprete que este programa
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)


def update_func(new_values, last_sum):
    return sum(new_values) + (last_sum or 0)


def create_context():
    # Este mensaje solo aparece cuando NO se recupera del checkpoint
    print("No hay checkpoint: creando un StreamingContext nuevo")
    # Parada ordenada: como mucho 10 s (por defecto, 10 veces el intervalo de batch)
    conf = SparkConf().set("spark.streaming.gracefulStopTimeout", "10s")
    sc = SparkContext("local[*]", "RecoverableNetworkWordCount", conf=conf)
    sc.setLogLevel("ERROR")
    ssc = StreamingContext(sc, 5)
    ssc.checkpoint("checkpoint-recoverable")

    # Todo el grafo de DStreams debe definirse dentro de esta función
    counts = (ssc.socketTextStream("localhost", 9999)
                 .flatMap(lambda line: line.split(" "))
                 .map(lambda word: (word, 1))
                 .updateStateByKey(update_func))
    counts.pprint()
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
    ssc = StreamingContext.getOrCreate("checkpoint-recoverable", create_context)
    ssc.sparkContext.setLogLevel("ERROR")
    ssc.start()
    wait_and_stop_gracefully(ssc)
