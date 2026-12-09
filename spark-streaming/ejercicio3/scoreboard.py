"""Ejercicio 3 (solución): marcador y máximos goleadores de un partido en directo.

Cada línea recibida tiene el formato "equipo,jugador,evento". Se muestra en cada batch el
marcador acumulado (goles por equipo) y los goles acumulados de cada jugador.

    python ../socket_server.py --match   # Terminal 1: genera los datos de entrada
    python scoreboard.py                 # Terminal 2: programa de Spark
"""

import os
import sys

from pyspark import SparkContext
from pyspark.streaming import StreamingContext

# Spark lanza procesos de Python: que usen el mismo intérprete que este programa
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)


def update_sum(new_values, last_sum):
    return sum(new_values) + (last_sum or 0)


if __name__ == "__main__":
    sc = SparkContext("local[*]", "Ejercicio3Marcador")
    sc.setLogLevel("ERROR")
    ssc = StreamingContext(sc, 5)
    ssc.checkpoint("checkpoint-ejercicio3")

    # Goles como (equipo, jugador, evento). Se guarda en una variable porque se usa dos veces
    goals = (ssc.socketTextStream("localhost", 9999)
                .map(lambda line: line.split(","))
                .filter(lambda fields: len(fields) == 3)   # Descartamos líneas mal formadas
                .filter(lambda e: e[2] == "gol"))

    scoreboard = goals.map(lambda e: (e[0], 1)).updateStateByKey(update_sum)
    top_scorers = (goals.map(lambda e: (e[1], 1))
                        .updateStateByKey(update_sum)
                        .transform(lambda rdd: rdd.sortBy(lambda kv: kv[1], ascending=False)))

    scoreboard.pprint()
    top_scorers.pprint(3)

    ssc.start()
    ssc.awaitTermination()
