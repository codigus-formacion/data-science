"""Ejercicio 1 (solución): las 3 palabras más frecuentes de cada batch.

    python ../socket_server.py --auto   # Terminal 1: genera los datos de entrada
    python top_words.py                 # Terminal 2: programa de Spark
"""

import os
import sys

from pyspark import SparkContext
from pyspark.streaming import StreamingContext

# Spark lanza procesos de Python: que usen el mismo intérprete que este programa
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

if __name__ == "__main__":
    sc = SparkContext("local[*]", "Ejercicio1TopPalabras")
    sc.setLogLevel("ERROR")
    ssc = StreamingContext(sc, 5)

    counts = (ssc.socketTextStream("localhost", 9999)
                 .flatMap(lambda line: line.split(" "))
                 .map(lambda word: word.lower())            # Sin distinguir mayúsculas
                 .filter(lambda word: word != "")
                 .map(lambda word: (word, 1))
                 .reduceByKey(lambda x, y: x + y))

    # Ordenamos cada RDD con transform y mostramos solo los 3 primeros elementos
    top = counts.transform(lambda rdd: rdd.sortBy(lambda kv: kv[1], ascending=False))
    top.pprint(3)

    ssc.start()
    ssc.awaitTermination()
