"""Servidor de texto por socket para alimentar los ejemplos de streaming.

Funciona igual en Linux, macOS y Windows, y solo necesita Python.
Spark se conecta a este servidor como cliente y recibe cada línea enviada.

Modo interactivo (por defecto): cada línea que escribimos se envía a Spark.
    python socket_server.py

Modo automático: genera frases aleatorias cada cierto tiempo.
    python socket_server.py --auto
    python socket_server.py --auto --interval 0.5

Modo partido: genera eventos de un partido de fútbol con el formato "equipo,jugador,evento".
    python socket_server.py --match
"""

import argparse
import random
import socket
import sys
import time

WORDS = [
    "spark", "streaming", "datos", "tiempo", "real", "ventana", "batch",
    "evento", "kafka", "rdd", "gol", "partido", "equipo", "jugador",
]

TEAMS = {
    "Real Madrid": ["Mbappé", "Vinícius", "Bellingham"],
    "Barcelona": ["Lewandowski", "Lamine Yamal", "Raphinha"],
}
EVENTS = ["gol", "tarjeta", "córner", "falta"]


def interactive_lines():
    """Devuelve las líneas que el usuario escribe por teclado."""
    print("Escribe líneas de texto y pulsa Enter para enviarlas (Ctrl+D / Ctrl+Z para salir)")
    for line in sys.stdin:
        yield line.rstrip("\n")


def random_lines(interval):
    """Genera frases aleatorias de forma indefinida."""
    while True:
        sentence = " ".join(random.choices(WORDS, k=random.randint(3, 8)))
        print(">", sentence)
        yield sentence
        time.sleep(interval)


def match_lines(interval):
    """Genera eventos de un partido: equipo,jugador,evento."""
    while True:
        team = random.choice(list(TEAMS))
        event = random.choices(EVENTS, weights=[1, 2, 3, 4])[0]
        line = f"{team},{random.choice(TEAMS[team])},{event}"
        print(">", line)
        yield line
        time.sleep(interval)


def main():
    parser = argparse.ArgumentParser(description="Servidor de texto por socket para Spark Streaming")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=9999)
    parser.add_argument("--auto", action="store_true", help="genera frases aleatorias automáticamente")
    parser.add_argument("--match", action="store_true", help="genera eventos de un partido (equipo,jugador,evento)")
    parser.add_argument("--interval", type=float, default=1.0, help="segundos entre líneas en modo --auto o --match")
    args = parser.parse_args()

    with socket.create_server((args.host, args.port)) as server:
        # Si Spark se desconecta, esperamos a que vuelva a conectarse
        while True:
            print(f"Esperando a que Spark se conecte a {args.host}:{args.port}...")
            connection, address = server.accept()
            print(f"Spark conectado desde {address[0]}:{address[1]}")
            if args.match:
                lines = match_lines(args.interval)
            elif args.auto:
                lines = random_lines(args.interval)
            else:
                lines = interactive_lines()
            try:
                with connection:
                    for line in lines:
                        connection.sendall((line + "\n").encode("utf-8"))
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                print("Spark se ha desconectado")
                continue
            # En modo interactivo, fin de la entrada estándar: terminamos
            break


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nServidor detenido")
