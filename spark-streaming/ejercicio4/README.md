# Ejercicio 4: estadísticas con SQL

Con los mismos eventos del ejercicio 3, convierte cada lote en un DataFrame con las columnas `team` (equipo), `player` (jugador) y `event` (evento) y:

1. Muestra con una consulta **SQL** los goles, tarjetas y eventos totales de cada equipo **en ese lote**
2. **Añade** los eventos del lote a una carpeta en formato **Parquet**, con una columna `batch_time` con el instante del lote

Cuando termines, lee la carpeta Parquet con `spark.read.parquet` desde un notebook y calcula el marcador final del partido.

- Pista: `foreachRDD` y `write.mode("append")`.

## Ejecución

Con el entorno de Python activado (ver el [README de spark-streaming](../README.md)), desde la carpeta `spark-streaming` y en dos terminales:

```bash
$ python socket_server.py --match
$ python ejercicio4/estadisticas_sql.py
```

La solución está en `estadisticas_sql.py`.
