# Ejercicio 2: palabras largas en una ventana

Cada 10 segundos, muestra las palabras de **más de 5 letras** recibidas en los **últimos 20 segundos**, ordenadas de mayor a menor frecuencia.

- Pista: `countByValueAndWindow`. ¿Necesitas checkpoint? ¿Por qué aparecen palabras con frecuencia 0?

## Ejecución

Con el entorno de Python activado (ver el [README de spark-streaming](../README.md)), desde la carpeta `ejercicio2` y en dos terminales:

```bash
$ python ../socket_server.py --auto   # Terminal 1: genera los datos de entrada
$ python long_words.py                # Terminal 2: programa de Spark
```

La solución está en `long_words.py`.
