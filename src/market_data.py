#!/usr/bin/env python3
# Market-data client. Optional instruments on the CLI become SUBSCRIBE lines.
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))  # find protocol.py next to us

from client_io import connect, run_session
from protocol import INSTRUMENTS, ProtocolError, parse_instrument


def usage() -> None:
    print(
        f"Usage: {sys.argv[0]} <host> <port> [instrument ...]",
        file=sys.stderr,
    )
    print(
        f"Instruments: {' '.join(sorted(INSTRUMENTS))}",
        file=sys.stderr,
    )
    sys.exit(2)


def main() -> None:
    if len(sys.argv) < 3:
        usage()

    host = sys.argv[1]
    try:
        port = int(sys.argv[2])
    except ValueError:
        usage()

    instruments: list[str] = []
    for token in sys.argv[3:]:
        try:
            instruments.append(parse_instrument(token))
        except ProtocolError as exc:
            print(f"Invalid instrument {token!r}: {exc.reason}", file=sys.stderr)
            sys.exit(2)

    sock = connect(host, port)
    print(f"Connected to {host}:{port} as market-data client.", flush=True)
    if instruments:
        print(
            "Subscribing to: " + ", ".join(instruments),
            flush=True,
        )
    print("Type SUBSCRIBE / UNSUBSCRIBE / QUIT. Incoming TRADEs print here.", flush=True)

    # if they passed JNST IMCT on the command line, subscribe up front
    initial = [f"SUBSCRIBE {inst}" for inst in instruments]
    run_session(sock, initial_commands=initial)
    try:
        sock.close()
    except OSError:
        pass


if __name__ == "__main__":
    main()
