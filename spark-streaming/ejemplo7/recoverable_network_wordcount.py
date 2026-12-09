"""Ejemplo 7 (DStreams): programa que se recupera de un fallo del driver con el checkpoint.

La primera vez, getOrCreate no encuentra checkpoint y llama a create_context().
Si paramos el programa (Ctrl+C) y lo volvemos a lanzar, el StreamingContext se reconstruye
a partir del checkpoint y la cuenta acumulada continúa donde se quedó.

Ejecución (con el entorno de Python activado, en dos terminales, desde la carpeta spark-streaming):
    python socket_server.py --auto
    python ejemplo7/recoverable_network_wordcount.py

Si se cambia el código, hay que borrar la carpeta checkpoint-recoverable.
"""

import os
import sys

from pyspark import SparkContext
from pyspark.streaming import StreamingContext

# Spark lanza procesos de Python: que usen el mismo intérprete que este programa
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

CHECKPOINT = "checkpoint-recoverable"


def update_func(new_values, last_sum):
    return sum(new_values) + (last_sum or 0)


def create_context():
    # Este mensaje solo aparece cuando NO se recupera del checkpoint
    print("No hay checkpoint: creando un StreamingContext nuevo")
    sc = SparkContext("local[*]", "RecoverableNetworkWordCount")
    sc.setLogLevel("ERROR")
    ssc = StreamingContext(sc, 5)
    ssc.checkpoint(CHECKPOINT)

    # Todo el grafo de DStreams debe definirse dentro de esta función
    counts = (ssc.socketTextStream("localhost", 9999)
                 .flatMap(lambda line: line.split(" "))
                 .map(lambda word: (word, 1))
                 .updateStateByKey(update_func))
    counts.pprint()
    return ssc


if __name__ == "__main__":
    ssc = StreamingContext.getOrCreate(CHECKPOINT, create_context)
    ssc.sparkContext.setLogLevel("ERROR")
    ssc.start()
    ssc.awaitTermination()
