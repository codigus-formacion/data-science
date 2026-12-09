# Ejercicio 1: las palabras más frecuentes

Muestra en cada batch de 5 segundos las **3 palabras más frecuentes**, sin distinguir mayúsculas de minúsculas.

- Pista: `transform` permite ordenar cada RDD con `sortBy`, y `pprint` admite el número de elementos que se muestran.

## Ejecución

Con el entorno de Python activado (ver el [README de spark-streaming](../README.md)), desde la carpeta `ejercicio1` y en dos terminales:

```bash
$ python ../socket_server.py --auto   # Terminal 1: genera los datos de entrada
$ python top_words.py                 # Terminal 2: programa de Spark
```

La solución está en `top_words.py`.
