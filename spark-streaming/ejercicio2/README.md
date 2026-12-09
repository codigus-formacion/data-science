# Ejercicio 2: palabras largas en una ventana

Cada 10 segundos, muestra las palabras de **más de 5 letras** recibidas en los **últimos 20 segundos**, ordenadas de mayor a menor frecuencia.

- Pista: `countByValueAndWindow`. ¿Necesitas checkpoint? ¿Por qué aparecen palabras con frecuencia 0?

## Ejecución

Con el entorno de Python activado (ver el [README de spark-streaming](../README.md)), desde la carpeta `spark-streaming` y en dos terminales:

```bash
$ python socket_server.py --auto
$ python ejercicio2/palabras_largas.py
```

La solución está en `palabras_largas.py`.
