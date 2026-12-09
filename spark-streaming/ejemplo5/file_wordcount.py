"""Ejemplo 5 (DStreams): cuenta de palabras de los ficheros que llegan a un directorio.

textFileStream vigila un directorio y, en cada batch, lee los ficheros de texto nuevos.
No usa receptor, así que no necesita un core reservado.

Ejecución (con el entorno de Python activado, en dos terminales, desde la carpeta ejemplo5):
    python file_wordcount.py                    # Terminal 1 (primero): programa de Spark
    python ../file_generator.py --dir entrada   # Terminal 2 (después): genera los ficheros de entrada
"""

import os
import sys

from pyspark import SparkContext
from pyspark.streaming import StreamingContext

# Spark lanza procesos de Python: que usen el mismo intérprete que este programa
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

if __name__ == "__main__":
    # Directorio vigilado (el mismo que se pasa a file_generator.py con --dir)
    os.makedirs("entrada", exist_ok=True)

    sc = SparkContext("local[*]", "FileWordCount")
    sc.setLogLevel("ERROR")
    ssc = StreamingContext(sc, 5)

    # Solo se procesan los ficheros que aparecen en el directorio DESPUÉS de arrancar
    lines = ssc.textFileStream(os.path.abspath("entrada"))

    counts = (lines.flatMap(lambda line: line.split(" "))
                   .map(lambda word: (word, 1))
                   .reduceByKey(lambda x, y: x + y))
    counts.pprint()

    ssc.start()
    ssc.awaitTermination()
