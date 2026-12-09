# Ejercicio 3: marcador en directo

El servidor envía los eventos de un partido con el formato `equipo,jugador,evento` (por ejemplo, `Barcelona,Raphinha,gol`). Muestra en cada batch:

1. El **marcador** acumulado: goles de cada equipo desde el inicio del partido
2. Los **3 máximos goleadores** acumulados

- Pista: `updateStateByKey`. Descarta las líneas que no tengan exactamente 3 campos.

## Ejecución

Con el entorno de Python activado (ver el [README de spark-streaming](../README.md)), desde la carpeta `spark-streaming` y en dos terminales:

```bash
$ python socket_server.py --match
$ python ejercicio3/marcador.py
```

La solución está en `marcador.py`.
