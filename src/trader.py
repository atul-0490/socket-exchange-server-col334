#!/usr/bin/env python3
# Trader client. LOGIN is sent for you; after that you type BUY/SELL/CANCEL.
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))  # find protocol.py next to us

from client_io import connect, run_session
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
        username = parse_username(sys.argv[3])
    except ProtocolError as exc:
        print(f"Invalid username: {exc.reason}", file=sys.stderr)
        sys.exit(2)

    sock = connect(host, port)
    print(f"Connected to {host}:{port} as trader {username}.", flush=True)
    print("Type protocol messages (BUY, SELL, CANCEL, QUIT).", flush=True)
    run_session(sock, initial_commands=[f"LOGIN {username}"])  # send LOGIN for them
    try:
        sock.close()
    except OSError:
        pass


if __name__ == "__main__":
    main()
