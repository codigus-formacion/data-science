"""Ejercicio 5 (solución): marcador que sobrevive a un reinicio del programa.

Es el ejercicio 3 con StreamingContext.getOrCreate: si se para el programa (Ctrl+C) y se
vuelve a lanzar, el marcador continúa desde el último checkpoint.

    python socket_server.py --match
    python ejercicio5/marcador_recuperable.py

Si se cambia el código, hay que borrar la carpeta checkpoint-ejercicio5.
"""

import os
import sys

from pyspark import SparkContext
from pyspark.streaming import StreamingContext

# Spark lanza procesos de Python: que usen el mismo intérprete que este programa
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

CHECKPOINT = "checkpoint-ejercicio5"


def update_sum(new_values, last_sum):
    return sum(new_values) + (last_sum or 0)


def create_context():
    print("No hay checkpoint: empieza el partido")
    sc = SparkContext("local[*]", "Ejercicio5MarcadorRecuperable")
    sc.setLogLevel("ERROR")
    ssc = StreamingContext(sc, 5)
    ssc.checkpoint(CHECKPOINT)

    scoreboard = (ssc.socketTextStream("localhost", 9999)
                  .map(lambda line: line.split(","))
                  .filter(lambda fields: len(fields) == 3 and fields[2] == "gol")
                  .map(lambda e: (e[0], 1))
                  .updateStateByKey(update_sum))
    scoreboard.pprint()
    return ssc


if __name__ == "__main__":
    ssc = StreamingContext.getOrCreate(CHECKPOINT, create_context)
    ssc.sparkContext.setLogLevel("ERROR")
    ssc.start()
    ssc.awaitTermination()
