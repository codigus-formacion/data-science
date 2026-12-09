"""Genera ficheros de texto en el directorio 'entrada' para el ejemplo 5 (file_wordcount.py).

Cada fichero se escribe primero con un nombre oculto (empieza por '.') y después se renombra:
así Spark nunca lee un fichero a medio escribir (el renombrado es atómico).

    python file_generator.py
    python file_generator.py --interval 2 --lines 5
"""

import argparse
import os
import random
import time

INPUT_DIR = "entrada"

# Palabras con las que se forman las frases de los ficheros
WORDS = [
    "spark", "streaming", "datos", "tiempo", "real", "ventana", "batch",
    "evento", "kafka", "rdd", "gol", "partido", "equipo", "jugador",
]


def main():
    parser = argparse.ArgumentParser(description="Generador de ficheros para textFileStream")
    parser.add_argument("--interval", type=float, default=3.0, help="segundos entre ficheros")
    parser.add_argument("--lines", type=int, default=3, help="líneas por fichero")
    args = parser.parse_args()

    os.makedirs(INPUT_DIR, exist_ok=True)
    n = 0
    while True:
        n += 1
        tmp_path = os.path.join(INPUT_DIR, f".fichero-{n:04d}.tmp")
        final_path = os.path.join(INPUT_DIR, f"fichero-{n:04d}.txt")
        with open(tmp_path, "w") as f:
            for _ in range(args.lines):
                f.write(" ".join(random.choices(WORDS, k=random.randint(3, 8))) + "\n")
        os.replace(tmp_path, final_path)
        print("Nuevo fichero:", final_path)
        time.sleep(args.interval)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nGenerador detenido")
