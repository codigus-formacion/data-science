"""Ejemplo 3 (DStreams): transformaciones libres sobre cada RDD con transform.

Con transform podemos aplicar a cada batch cualquier operación de RDDs, aunque no exista
como operación de DStreams. Aquí la usamos para:
  1. Cruzar el flujo con un RDD estático (una "lista negra" de palabras que descartamos)
  2. Ordenar las palabras de cada batch de mayor a menor frecuencia

Ejecución (con el entorno de Python activado, en dos terminales, desde la carpeta ejemplo3):
    python ../socket_server.py --auto       # Terminal 1: genera los datos de entrada
    python transform_network_wordcount.py   # Terminal 2: programa de Spark
"""

import os
import sys

from pyspark import SparkContext
from pyspark.streaming import StreamingContext

# Spark lanza procesos de Python: que usen el mismo intérprete que este programa
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

if __name__ == "__main__":
    sc = SparkContext("local[*]", "TransformNetworkWordCount")
    sc.setLogLevel("ERROR")
    ssc = StreamingContext(sc, 5)

    # RDD estático (no cambia entre batches) con las palabras que no queremos contar
    blacklist = sc.parallelize([("spark", True), ("kafka", True), ("rdd", True)])

    sorted_counts = (ssc.socketTextStream("localhost", 9999)
                        .flatMap(lambda line: line.split(" "))
                        .map(lambda word: (word, 1))
                        # subtractByKey es una operación de RDDs: elimina las claves que están en blacklist
                        .transform(lambda rdd: rdd.subtractByKey(blacklist))
                        .reduceByKey(lambda x, y: x + y)
                        # sortBy tampoco existe en DStreams: lo aplicamos a cada RDD con transform
                        .transform(lambda rdd: rdd.sortBy(lambda kv: kv[1], ascending=False)))

    sorted_counts.pprint()

    ssc.start()
    ssc.awaitTermination()
