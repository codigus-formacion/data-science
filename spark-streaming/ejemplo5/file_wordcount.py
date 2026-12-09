"""Ejemplo 5 (DStreams): cuenta de palabras de los ficheros que llegan a un directorio.

textFileStream vigila un directorio y, en cada batch, lee los ficheros de texto nuevos.
No usa receptor, así que no necesita un core reservado.

Ejecución (con el entorno de Python activado, en dos terminales, desde la carpeta spark-streaming):
    python ejemplo5/file_wordcount.py
    python file_generator.py
"""

import os
import sys

from pyspark import SparkContext
from pyspark.streaming import StreamingContext

# Spark lanza procesos de Python: que usen el mismo intérprete que este programa
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

INPUT_DIR = "entrada"

if __name__ == "__main__":
    os.makedirs(INPUT_DIR, exist_ok=True)

    sc = SparkContext("local[*]", "FileWordCount")
    sc.setLogLevel("ERROR")
    ssc = StreamingContext(sc, 5)

    # Solo se procesan los ficheros que aparecen en el directorio DESPUÉS de arrancar
    lines = ssc.textFileStream(os.path.abspath(INPUT_DIR))

    counts = (lines.flatMap(lambda line: line.split(" "))
                   .map(lambda word: (word, 1))
                   .reduceByKey(lambda x, y: x + y))
    counts.pprint()

    ssc.start()
    ssc.awaitTermination()
