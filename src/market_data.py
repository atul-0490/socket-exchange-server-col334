from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from client_io import chat_loop, connect
from protocol import TICKERS, ProtocolError, parse_instrument


def usage() -> None:
    print(
        f"Usage: {sys.argv[0]} <host> <port> [instrument ...]",
        file=sys.stderr,
    )
    print(
        f"Instruments: {' '.join(sorted(TICKERS))}",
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
    want: list[str] = []
    for tok in sys.argv[3:]:
        try:
            want.append(parse_instrument(tok))
        except ProtocolError as exc:
            print(f"Invalid instrument {tok!r}: {exc.reason}", file=sys.stderr)
            sys.exit(2)
    s = connect(host, port)
    print(f"Connected to {host}:{port} as market-data client.", flush=True)
    if want:
        print(
            "Subscribing to: " + ", ".join(want),
            flush=True,
        )
    print("Type SUBSCRIBE / UNSUBSCRIBE / QUIT. Incoming TRADEs print here.", flush=True)
    start = [f"SUBSCRIBE {t}" for t in want]
    chat_loop(s, warmup=start)
    try:
        s.close()
    except OSError:
        pass


if __name__ == "__main__":
    main()
