"""Genera ficheros de texto en un directorio para el ejemplo 5 (file_wordcount.py).

Cada fichero se escribe primero con un nombre oculto (empieza por '.') y después se renombra:
así Spark nunca lee un fichero a medio escribir (el renombrado es atómico).

Por defecto escribe en la carpeta 'entrada' del directorio desde el que se ejecuta.
Con --dir se indica otro directorio:

    cd ejemplo5
    python ../file_generator.py
    python ../file_generator.py --dir entrada --interval 2 --lines 5

Se para con Ctrl+C (siempre después de terminar el fichero que esté escribiendo).
"""

import argparse
import os
import random
import signal
import threading

DEFAULT_DIR = "entrada"

# Palabras con las que se forman las frases de los ficheros
WORDS = [
    "spark", "streaming", "datos", "tiempo", "real", "ventana", "batch",
    "evento", "kafka", "rdd", "gol", "partido", "equipo", "jugador",
]


def main():
    parser = argparse.ArgumentParser(description="Generador de ficheros para textFileStream")
    parser.add_argument("--dir", default=DEFAULT_DIR,
                        help=f"directorio donde se crean los ficheros (por defecto, {DEFAULT_DIR})")
    parser.add_argument("--interval", type=float, default=3.0, help="segundos entre ficheros")
    parser.add_argument("--lines", type=int, default=3, help="líneas por fichero")
    args = parser.parse_args()

    # Ctrl+C (SIGINT) o SIGTERM solo activan el evento: el bucle termina el fichero actual y sale
    stop_requested = threading.Event()
    signal.signal(signal.SIGINT, lambda signum, frame: stop_requested.set())
    signal.signal(signal.SIGTERM, lambda signum, frame: stop_requested.set())

    os.makedirs(args.dir, exist_ok=True)
    n = 0
    while not stop_requested.is_set():
        n += 1
        tmp_path = os.path.join(args.dir, f".fichero-{n:04d}.tmp")
        final_path = os.path.join(args.dir, f"fichero-{n:04d}.txt")
        with open(tmp_path, "w") as f:
            for _ in range(args.lines):
                f.write(" ".join(random.choices(WORDS, k=random.randint(3, 8))) + "\n")
        os.replace(tmp_path, final_path)
        print("Nuevo fichero:", final_path)
        # Espera el intervalo, pero se despierta en cuanto se pide parar
        stop_requested.wait(args.interval)

    print("\nGenerador detenido")


if __name__ == "__main__":
    main()
