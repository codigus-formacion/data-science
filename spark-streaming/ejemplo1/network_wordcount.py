"""Ejemplo 1 (DStreams): cuenta las palabras recibidas por un socket en cada batch.

Ejecución (con el entorno de Python activado, en dos terminales, desde la carpeta ejemplo1):
    python ../socket_server.py    # Terminal 1: genera los datos de entrada
    python network_wordcount.py   # Terminal 2: programa de Spark
"""

import os
import sys

from pyspark import SparkContext
from pyspark.streaming import StreamingContext

# Spark lanza procesos de Python: que usen el mismo intérprete que este programa
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

if __name__ == "__main__":
    # Contexto local con todos los cores disponibles (el receptor ocupa uno en exclusiva,
    # así que necesitamos al menos 2) y batches de 5 segundos
    sc = SparkContext("local[*]", "NetworkWordCount")
    sc.setLogLevel("ERROR")
    ssc = StreamingContext(sc, 5)

    # DStream conectado a localhost:9999
    lines = ssc.socketTextStream("localhost", 9999)
    # Dividimos cada línea en palabras
    words = lines.flatMap(lambda line: line.split(" "))
    # Contamos cada palabra dentro de cada batch
    pairs = words.map(lambda word: (word, 1))
    word_counts = pairs.reduceByKey(lambda x, y: x + y)
    # Mostramos los 10 primeros elementos de cada RDD generado en el DStream
    word_counts.pprint()

    ssc.start()             # Arranca el procesamiento
    ssc.awaitTermination()  # Espera a que termine (Ctrl+C para parar)
