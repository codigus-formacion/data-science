"""Ejemplo 2 (DStreams): cuenta acumulada de palabras con updateStateByKey.

A diferencia del ejemplo 1, el conteo no se reinicia en cada batch: se mantiene
un estado por clave (palabra) que se actualiza con los nuevos valores.

Ejecución (con el entorno de Python activado, en dos terminales, desde la carpeta ejemplo2):
    python ../socket_server.py             # Terminal 1: genera los datos de entrada
    python stateful_network_wordcount.py   # Terminal 2: programa de Spark
"""

import os
import sys
from collections.abc import Iterable

from pyspark import SparkContext
from pyspark.streaming import StreamingContext

# Spark lanza procesos de Python: que usen el mismo intérprete que este programa
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

if __name__ == "__main__":
    sc = SparkContext("local[*]", "StatefulNetworkWordCount")
    sc.setLogLevel("ERROR")
    ssc = StreamingContext(sc, 5)
    # Las operaciones con estado necesitan un directorio de checkpoint
    ssc.checkpoint("checkpoint-stateful")

    # RDD con el estado inicial: pares (clave, valor)
    initial_state = sc.parallelize([("hola", 1), ("mundo", 1)])

    def update_func(new_values: Iterable[int], last_sum: int | None) -> int:
        # new_values: valores de la clave en el batch actual
        # last_sum: estado anterior de la clave (None si es la primera vez)
        return sum(new_values) + (last_sum or 0)

    running_counts = (ssc.socketTextStream("localhost", 9999)
                         .flatMap(lambda line: line.split(" "))
                         .map(lambda word: (word, 1))
                         .updateStateByKey(update_func, initialRDD=initial_state))

    running_counts.pprint()

    ssc.start()
    ssc.awaitTermination()
