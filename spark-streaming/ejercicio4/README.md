# Ejercicio 4: estadísticas con DataFrames y CSV

Con los mismos eventos del ejercicio 3, convierte cada batch en un DataFrame con las columnas `team` (equipo), `player` (jugador) y `event` (evento) y:

1. Muestra con la API de **DataFrames** los goles, tarjetas y eventos totales de cada equipo **en ese batch**
2. **Añade** los eventos del batch a una carpeta en formato **CSV** (con cabecera), con una columna `batch_time` con el instante del batch

Cuando termines, en un programa aparte (`final_scoreboard.py`), lee la carpeta con `spark.read.csv` y calcula con DataFrames el **marcador final** del partido y los **3 máximos goleadores**.

- Pista: `foreachRDD`, `groupBy` y `agg` (con `F.when` se cuentan solo los goles o las tarjetas) y `write.mode("append")`. Spark escribe un fichero por partición: con `coalesce(1)` se escribe un único fichero CSV por batch. Al leer la carpeta, Spark junta todos los ficheros en un único DataFrame.

## Ejecución

Con el entorno de Python activado (ver el [README de spark-streaming](../README.md)), desde la carpeta `ejercicio4` y en dos terminales:

```bash
$ python ../socket_server.py --match   # Terminal 1: genera los datos de entrada
$ python batch_stats.py                # Terminal 2: programa de Spark
```

Cuando haya varios batches guardados (no hace falta parar el programa):

```bash
$ python final_scoreboard.py
```

La solución está en `batch_stats.py` y `final_scoreboard.py`.
