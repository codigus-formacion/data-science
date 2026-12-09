# Ejercicio 5: marcador tolerante a fallos

Modifica el ejercicio 3 para que, si el programa se detiene (`Ctrl+C`) y se vuelve a lanzar, el marcador **continúe donde se quedó** en lugar de empezar de cero.

- Pista: `StreamingContext.getOrCreate`. ¿Qué ocurre si cambias el código y vuelves a lanzarlo sin borrar el checkpoint?

## Ejecución

Con el entorno de Python activado (ver el [README de spark-streaming](../README.md)), desde la carpeta `spark-streaming` y en dos terminales:

```bash
$ python socket_server.py --match
$ python ejercicio5/marcador_recuperable.py
```

La solución está en `marcador_recuperable.py`.
