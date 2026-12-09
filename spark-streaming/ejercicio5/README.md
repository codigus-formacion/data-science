# Ejercicio 5: marcador tolerante a fallos

Modifica el ejercicio 3 para que, si el programa se detiene (`Ctrl+C`) y se vuelve a lanzar, el marcador **continúe donde se quedó** en lugar de empezar de cero. Al pulsar `Ctrl+C`, el programa debe **parar de forma ordenada**, procesando antes los batches pendientes.

- Pista: `StreamingContext.getOrCreate`. ¿Qué ocurre si cambias el código y vuelves a lanzarlo sin borrar el checkpoint?
- Pista: en PySpark, `Ctrl+C` no para de forma ordenada por sí solo. Hay que capturarlo y llamar a `ssc.stop(stopSparkContext=True, stopGraceFully=True)`, como en el ejemplo 7.

## Ejecución

Con el entorno de Python activado (ver el [README de spark-streaming](../README.md)), desde la carpeta `ejercicio5` y en dos terminales:

```bash
$ python ../socket_server.py --match   # Terminal 1: genera los datos de entrada
$ python recoverable_scoreboard.py     # Terminal 2: programa de Spark
```

La solución está en `recoverable_scoreboard.py`.
