"""Ejercicio 4 (solución): estadísticas de cada batch con DataFrames y guardado en CSV.

Cada batch de eventos ("equipo,jugador,evento") se convierte en un DataFrame y se
muestra cuántos eventos de cada tipo ha tenido cada equipo en el batch, y los eventos se
añaden a una carpeta en formato CSV junto con el instante del batch. Después,
final_scoreboard.py lee esa carpeta con DataFrames y calcula el marcador final.

    python ../socket_server.py --match   # Terminal 1: genera los datos de entrada
    python batch_stats.py                # Terminal 2: programa de Spark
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
    if rdd.isEmpty():
        return
    spark = SparkSession.builder.getOrCreate()

    events = spark.createDataFrame(rdd.map(lambda e: Row(team=e[0], player=e[1], event=e[2])))

    # Goles, tarjetas y eventos de cada equipo en este batch
    print(f"========= {time} =========")
    (events.groupBy("team")
           .agg(F.sum(F.when(F.col("event") == "gol", 1).otherwise(0)).alias("goals"),
                F.sum(F.when(F.col("event") == "tarjeta", 1).otherwise(0)).alias("cards"),
                F.count("*").alias("events"))
           .orderBy("team")
           .show())

    # Guardamos los eventos del batch en CSV, con cabecera (se añaden a los de los batches anteriores).
    # coalesce(1) junta las particiones para escribir un único fichero por batch
    (events.withColumn("batch_time", F.lit(time))
            .coalesce(1)
            .write.mode("append")
            .option("header", True)
            .csv("salida-ejercicio4"))


if __name__ == "__main__":
    sc = SparkContext("local[*]", "Ejercicio4BatchStats")
    sc.setLogLevel("ERROR")
    ssc = StreamingContext(sc, 5)

    events = (ssc.socketTextStream("localhost", 9999)
              .map(lambda line: line.split(","))
              .filter(lambda fields: len(fields) == 3))
    events.foreachRDD(process)

    ssc.start()
    ssc.awaitTermination()
