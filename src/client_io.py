from __future__ import annotations

import select
import socket
import sys


def connect(host: str, port: int) -> socket.socket:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.connect((host, port))
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return s


def put_msg(s: socket.socket, text: str) -> None:
    payload = text if text.endswith("\n") else text + "\n"
    s.sendall(payload.encode("utf-8"))


def _pop_lines(buf: bytearray) -> list[str]:
    out = []
    while True:
        n = buf.find(b"\n")
        if n < 0:
            return out
        out.append(bytes(buf[:n]).decode("utf-8", errors="replace").rstrip("\r"))
        del buf[: n + 1]


def chat_loop(
    s: socket.socket,
    warmup: list[str] | None = None,
) -> None:
    kbd = sys.stdin.fileno()
    net = s.fileno()
    buf = bytearray()
    for text in warmup or []:
        put_msg(s, text)
    try:
        while True:
            # wait for typing or a server line
            ready, _, _ = select.select([kbd, net], [], [])
            if net in ready:
                try:
                    chunk = s.recv(4096)
                except OSError as exc:
                    print(f"Connection error: {exc}", file=sys.stderr)
                    return
                if not chunk:
                    print("Server closed the connection.")
                    return
                buf.extend(chunk)
                for row in _pop_lines(buf):
                    print(row, flush=True)
            if kbd in ready:
                typed = sys.stdin.readline()
                if typed == "":
                    put_msg(s, "QUIT")
                    return
                typed = typed.rstrip("\r\n")
                if not typed:
                    continue
                put_msg(s, typed)
                if typed.split()[:1] == ["QUIT"]:
                    s.settimeout(1.0)
                    try:
                        buf.extend(s.recv(4096))
                    except OSError:
                        pass
                    for row in _pop_lines(buf):
                        print(row, flush=True)
                    return
    except KeyboardInterrupt:
        try:
            put_msg(s, "QUIT")
        except OSError:
            pass
        print()
