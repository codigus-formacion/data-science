"""Ejemplo 6 (DStreams): cuenta de palabras en una ventana deslizante.

Cada 10 segundos se muestran las palabras recibidas en los últimos 30 segundos.

Ejecución (con el entorno de Python activado, en dos terminales, desde la carpeta ejemplo6):
    python ../socket_server.py        # Terminal 1: genera los datos de entrada
    python network_wordcount_win.py   # Terminal 2: programa de Spark
"""

import os
import sys

from pyspark import SparkContext
from pyspark.streaming import StreamingContext

# Spark lanza procesos de Python: que usen el mismo intérprete que este programa
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

if __name__ == "__main__":
    sc = SparkContext("local[*]", "WindowedNetworkWordCount")
    sc.setLogLevel("ERROR")
    ssc = StreamingContext(sc, 5)
    # La versión incremental de reduceByKeyAndWindow (con función inversa) necesita checkpoint
    ssc.checkpoint("checkpoint-window")

    lines = ssc.socketTextStream("localhost", 9999)
    words = lines.flatMap(lambda line: line.split(" "))
    pairs = words.map(lambda word: (word, 1))
    # Ventana de 30 segundos que se desliza cada 10 segundos (ambos múltiplos del batch de 5 s).
    # La segunda función "resta" los batches que salen de la ventana (cálculo incremental)
    windowed_counts = pairs.reduceByKeyAndWindow(lambda x, y: x + y, lambda x, y: x - y, 30, 10)
    # Eliminamos las palabras cuyo conteo ha llegado a 0 al salir de la ventana
    windowed_counts.filter(lambda kv: kv[1] > 0).pprint()

    ssc.start()
    ssc.awaitTermination()
