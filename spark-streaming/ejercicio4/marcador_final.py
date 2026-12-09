"""Ejercicio 4 (solución): marcador final a partir de los eventos guardados en CSV.

Lee con DataFrames la carpeta que genera estadisticas_sql.py (un fichero CSV por batch)
y calcula el marcador final del partido y los máximos goleadores.

Ejecución (con el entorno de Python activado, desde la carpeta spark-streaming, después
de haber ejecutado estadisticas_sql.py):
    python ejercicio4/marcador_final.py
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Spark lanza procesos de Python: que usen el mismo intérprete que este programa
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

INPUT_DIR = "salida-ejercicio4"

if __name__ == "__main__":
    spark = (SparkSession.builder.master("local[*]").appName("Ejercicio4MarcadorFinal")
             .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    # Spark lee todos los ficheros CSV de la carpeta como un único DataFrame
    events = spark.read.csv(INPUT_DIR, header=True, inferSchema=True)
    events.printSchema()
    print("Batches guardados:", events.select("batch_time").distinct().count())

    goals = events.filter(F.col("event") == "gol")

    # Marcador final: goles de cada equipo
    goals.groupBy("team").count().withColumnRenamed("count", "goals").orderBy(F.desc("goals")).show()

    # Máximos goleadores
    (goals.groupBy("player", "team").count().withColumnRenamed("count", "goals")
          .orderBy(F.desc("goals"), "player")
          .show(3))

    spark.stop()
