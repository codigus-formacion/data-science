"""Ejercicio 2 (solución): palabras de más de 5 letras en los últimos 20 segundos.

Cada 10 segundos se muestran, ordenadas de mayor a menor frecuencia, las palabras de más
de 5 letras recibidas en los últimos 20 segundos.

    python ../socket_server.py --auto   # Terminal 1: genera los datos de entrada
    python long_words.py                # Terminal 2: programa de Spark
"""

import os
import sys

from pyspark import SparkContext
from pyspark.streaming import StreamingContext

# Spark lanza procesos de Python: que usen el mismo intérprete que este programa
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

if __name__ == "__main__":
    sc = SparkContext("local[*]", "Ejercicio2PalabrasLargas")
    sc.setLogLevel("ERROR")
    ssc = StreamingContext(sc, 5)
    # countByValueAndWindow se calcula de forma incremental: necesita checkpoint
    ssc.checkpoint("checkpoint-ejercicio2")

    long_words = (ssc.socketTextStream("localhost", 9999)
                  .flatMap(lambda line: line.split(" "))
                  .filter(lambda word: len(word) > 5))

    counts = long_words.countByValueAndWindow(20, 10)

    (counts.filter(lambda kv: kv[1] > 0)           # Quitamos las que han salido de la ventana
           .transform(lambda rdd: rdd.sortBy(lambda kv: kv[1], ascending=False))
           .pprint())

    ssc.start()
    ssc.awaitTermination()
