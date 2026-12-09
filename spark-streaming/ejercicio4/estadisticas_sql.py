"""Ejercicio 4 (solución): estadísticas de cada batch con SQL y guardado en CSV.

Cada batch de eventos ("equipo,jugador,evento") se convierte en un DataFrame. Con SQL se
muestra cuántos eventos de cada tipo ha tenido cada equipo en el batch, y los eventos se
añaden a una carpeta en formato CSV junto con el instante del batch. Después,
marcador_final.py lee esa carpeta con DataFrames y calcula el marcador final.

    python socket_server.py --match
    python ejercicio4/estadisticas_sql.py
"""

import os
import sys

from pyspark import SparkContext
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F
from pyspark.streaming import StreamingContext

# Spark lanza procesos de Python: que usen el mismo intérprete que este programa
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

OUTPUT_DIR = "salida-ejercicio4"


def process(time, rdd):
    if rdd.isEmpty():
        return
    spark = SparkSession.builder.getOrCreate()

    events = spark.createDataFrame(rdd.map(lambda e: Row(team=e[0], player=e[1], event=e[2])))
    events.createOrReplaceTempView("events")

    print(f"========= {time} =========")
    spark.sql("""
        SELECT team,
               SUM(CASE WHEN event = 'gol' THEN 1 ELSE 0 END)     AS goals,
               SUM(CASE WHEN event = 'tarjeta' THEN 1 ELSE 0 END) AS cards,
               COUNT(*)                                             AS events
        FROM events
        GROUP BY team
        ORDER BY team
    """).show()

    # Guardamos los eventos del batch en CSV, con cabecera (se añaden a los de los batches anteriores).
    # coalesce(1) junta las particiones para escribir un único fichero por batch
    (events.withColumn("batch_time", F.lit(time))
            .coalesce(1)
            .write.mode("append")
            .option("header", True)
            .csv(OUTPUT_DIR))


if __name__ == "__main__":
    sc = SparkContext("local[*]", "Ejercicio4EstadisticasSQL")
    sc.setLogLevel("ERROR")
    ssc = StreamingContext(sc, 5)

    events = (ssc.socketTextStream("localhost", 9999)
              .map(lambda line: line.split(","))
              .filter(lambda fields: len(fields) == 3))
    events.foreachRDD(process)

    ssc.start()
    ssc.awaitTermination()
