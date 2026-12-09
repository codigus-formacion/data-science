# Spark Streaming

Ejemplos del tema de **Spark Streaming** con la API de **DStreams** (basada en RDDs).

> La API de DStreams está obsoleta desde Spark 3.4 y no funciona en Databricks Free Edition (no permite usar RDDs), así que estos ejemplos se ejecutan en local.

Cada ejemplo y cada ejercicio está en su propia carpeta. Cada uno se ejecuta **desde su carpeta** (por ejemplo, `cd ejemplo1`). Los generadores de datos están en esta carpeta (`spark-streaming`), así que se lanzan con `python ../socket_server.py` o `python ../file_generator.py`.

### Ejemplos

| Carpeta | Fichero | Contenido | Datos de entrada |
|---|---|---|---|
| `ejemplo1/` | `network_wordcount.py` | Cuenta de palabras en cada batch | `socket_server.py` |
| `ejemplo2/` | `stateful_network_wordcount.py` | Cuenta acumulada con `updateStateByKey` | `socket_server.py` |
| `ejemplo3/` | `transform_network_wordcount.py` | `transform` para cruzar con un RDD estático y ordenar | `socket_server.py --auto` |
| `ejemplo4/` | `dataframe_network_wordcount.py` | DataFrames sobre cada batch con `foreachRDD` | `socket_server.py --auto` |
| `ejemplo5/` | `file_wordcount.py` | Ficheros que llegan a un directorio con `textFileStream` | `file_generator.py` |
| `ejemplo6/` | `network_wordcount_win.py` | Ventana deslizante con `reduceByKeyAndWindow` | `socket_server.py --auto` |
| `ejemplo7/` | `recoverable_network_wordcount.py` | Recuperación de fallos con checkpoint y `getOrCreate` | `socket_server.py --auto` |

### Ejercicios

Cada carpeta tiene el enunciado (`README.md`) y la solución.

| Carpeta | Fichero | Enunciado | Datos de entrada |
|---|---|---|---|
| `ejercicio1/` | `top_words.py` | Las 3 palabras más frecuentes de cada batch | `socket_server.py --auto` |
| `ejercicio2/` | `long_words.py` | Palabras de más de 5 letras en una ventana | `socket_server.py --auto` |
| `ejercicio3/` | `scoreboard.py` | Marcador en directo de un partido | `socket_server.py --match` |
| `ejercicio4/` | `batch_stats.py`, `final_scoreboard.py` | Estadísticas de cada batch con DataFrames, guardado en CSV y marcador final con DataFrames | `socket_server.py --match` |
| `ejercicio5/` | `recoverable_scoreboard.py` | Marcador tolerante a fallos | `socket_server.py --match` |

### Utilidades

- `socket_server.py`: servidor de texto por socket en `localhost:9999` (sustituye a `nc`)
- `file_generator.py`: generador de ficheros de texto para el ejemplo 5 (con `--dir` se indica el directorio donde se crean)

## Requisito previo: Java

Spark se ejecuta sobre la JVM, por lo que necesitamos Java 17 o superior (recomendamos la última LTS, Java 25). Consulta el [README de la carpeta spark](../spark/README.md) para instalarlo y configurar `JAVA_HOME`.

## Preparar el entorno de Python

Necesitamos un entorno virtual de Python con PySpark. Se puede crear con **uv** o con **venv** (las dos opciones crean la carpeta `.venv` en esta carpeta). Solo hay que hacerlo una vez.

### Opción 1: uv

[uv](https://docs.astral.sh/uv/) descarga la versión de Python adecuada, crea el entorno virtual e instala las dependencias. Lo instalamos (solo la primera vez):

```bash
$ curl -LsSf https://astral.sh/uv/install.sh | sh                                   # Linux/macOS
$ powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"  # Windows
```

Desde esta carpeta, creamos el entorno e instalamos las dependencias:

```bash
$ uv sync
```

### Opción 2: venv + pip

Necesitamos Python 3.10 o superior. Desde esta carpeta:

```bash
$ python -m venv .venv
$ source .venv/bin/activate      # Linux/macOS
$ .venv\Scripts\activate         # Windows
$ pip install -r requirements.txt
```

### Activar el entorno

En cada terminal que abramos para ejecutar los ejemplos, activamos el entorno (con cualquiera de las dos opciones):

```bash
$ source .venv/bin/activate      # Linux/macOS
$ .venv\Scripts\activate         # Windows
```

> Con uv también se puede ejecutar sin activar el entorno, anteponiendo `uv run` a cada comando (por ejemplo, `uv run python network_wordcount.py`).

## Ejecutar los ejemplos

Con el entorno activado, cada ejemplo y cada ejercicio se ejecuta con `python` desde su carpeta. Necesitamos **dos terminales**, las dos en la carpeta del ejemplo: una para generar los datos y otra para el programa de Spark. Así, las carpetas que crea cada programa (checkpoints, ficheros de entrada y de salida) quedan dentro de la carpeta del ejemplo.

**Terminal 1**: arrancamos el servidor de texto en `localhost:9999`. Hay tres modos:

```bash
$ cd ejemplo1
$ python ../socket_server.py           # Cada línea que escribamos se envía a Spark
$ python ../socket_server.py --auto    # Genera frases aleatorias cada segundo
$ python ../socket_server.py --match   # Genera eventos de un partido: equipo,jugador,evento
```

**Terminal 2**: lanzamos el ejemplo:

```bash
$ cd ejemplo1
$ python network_wordcount.py
```

El ejemplo 5 no usa el socket: desde la carpeta `ejemplo5`, primero se lanza `python file_wordcount.py` y después, en la otra terminal, `python ../file_generator.py --dir entrada`, que crea un fichero nuevo en `ejemplo5/entrada/` cada 3 segundos.

Mientras un ejemplo está en marcha, la interfaz web de Spark está en <http://localhost:4040>. La pestaña **Streaming** muestra la tasa de entrada, el retraso y el tiempo de procesamiento de cada batch.

Para detener un ejemplo, pulsamos `Ctrl+C`. Los ejemplos con estado crean en su carpeta carpetas `checkpoint-*` que se pueden borrar.
