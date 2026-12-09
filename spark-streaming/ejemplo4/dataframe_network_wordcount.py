"""Ejemplo 4 (DStreams): DataFrames sobre los batches de un DStream.

Con foreachRDD convertimos cada RDD del flujo en un DataFrame y lo procesamos con la
API de DataFrames, igual que en el tema de datos estructurados.

Ejecución (con el entorno de Python activado, en dos terminales, desde la carpeta ejemplo4):
    python ../socket_server.py --auto       # Terminal 1: genera los datos de entrada
    python dataframe_network_wordcount.py   # Terminal 2: programa de Spark
"""

import os
import sys

from pyspark import SparkContext
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F
from pyspark.streaming import StreamingContext

# Spark lanza procesos de Python: que usen el mismo intérprete que este programa
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)


def process(time, rdd):
    """Se ejecuta en el driver una vez por batch. 'time' es el instante del batch."""
    print(f"========= {time} =========")
    if rdd.isEmpty():
        return

    # SparkSession sobre el SparkContext que ya está en marcha (se reutiliza en cada batch)
    spark = SparkSession.builder.getOrCreate()

    # RDD de palabras -> DataFrame con una columna 'word'
    words_df = spark.createDataFrame(rdd.map(lambda w: Row(word=w)))

    # Las 5 palabras más frecuentes del batch
    (words_df.groupBy("word")
             .count()
             .orderBy(F.desc("count"))
             .limit(5)
             .show())


if __name__ == "__main__":
    sc = SparkContext("local[*]", "DataFrameNetworkWordCount")
    sc.setLogLevel("ERROR")
    ssc = StreamingContext(sc, 5)

    words = (ssc.socketTextStream("localhost", 9999)
                .flatMap(lambda line: line.split(" "))
                .filter(lambda word: word != ""))

    words.foreachRDD(process)

    ssc.start()
    ssc.awaitTermination()
