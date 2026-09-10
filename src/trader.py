from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from client_io import chat_loop, connect
from protocol import ProtocolError, parse_username


def usage() -> None:
    print(
        f"Usage: {sys.argv[0]} <host> <port> <username>",
        file=sys.stderr,
    )
    sys.exit(2)


def main() -> None:
    if len(sys.argv) != 4:
        usage()
    host = sys.argv[1]
    try:
        port = int(sys.argv[2])
    except ValueError:
        usage()
    try:
        who = parse_username(sys.argv[3])
    except ProtocolError as exc:
        print(f"Invalid username: {exc.reason}", file=sys.stderr)
        sys.exit(2)
    s = connect(host, port)
    print(f"Connected to {host}:{port} as trader {who}.", flush=True)
    print("Type protocol messages (BUY, SELL, CANCEL, QUIT).", flush=True)
    chat_loop(s, warmup=[f"LOGIN {who}"])
    try:
        s.close()
    except OSError:
        pass


if __name__ == "__main__":
    main()
