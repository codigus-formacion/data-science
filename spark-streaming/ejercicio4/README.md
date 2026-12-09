# Ejercicio 4: estadísticas con SQL

Con los mismos eventos del ejercicio 3, convierte cada batch en un DataFrame con las columnas `team` (equipo), `player` (jugador) y `event` (evento) y:

1. Muestra con una consulta **SQL** los goles, tarjetas y eventos totales de cada equipo **en ese batch**
2. **Añade** los eventos del batch a una carpeta en formato **CSV** (con cabecera), con una columna `batch_time` con el instante del batch

Cuando termines, en un programa aparte (`marcador_final.py`), lee la carpeta con `spark.read.csv` y calcula con DataFrames el **marcador final** del partido y los **3 máximos goleadores**.

- Pista: `foreachRDD` y `write.mode("append")`. Spark escribe un fichero por partición: con `coalesce(1)` se escribe un único fichero CSV por batch. Al leer la carpeta, Spark junta todos los ficheros en un único DataFrame.

## Ejecución

Con el entorno de Python activado (ver el [README de spark-streaming](../README.md)), desde la carpeta `spark-streaming` y en dos terminales:

```bash
$ python socket_server.py --match
$ python ejercicio4/estadisticas_sql.py
```

Cuando haya varios batches guardados (no hace falta parar el programa):

```bash
$ python ejercicio4/marcador_final.py
```

La solución está en `estadisticas_sql.py` y `marcador_final.py`.
