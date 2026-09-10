# Shared client loop: watch stdin and the socket together so TRADE/OK
# can print while we're still typing the next command.
from __future__ import annotations

import select
import socket
import sys


def connect(host: str, port: int) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.connect((host, port))
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)  # don't wait to batch tiny lines
    return sock


def send_line(sock: socket.socket, line: str) -> None:
    if not line.endswith("\n"):
        line += "\n"
    sock.sendall(line.encode("utf-8"))


def run_session(
    sock: socket.socket,
    initial_commands: list[str] | None = None,
) -> None:
    stdin_fd = sys.stdin.fileno()
    sock_fd = sock.fileno()
    recv_buf = bytearray()  # leftover bytes until we see \n

    for command in initial_commands or []:
        send_line(sock, command)

    try:
        while True:
            # wait on keyboard OR server, whichever comes first
            readable, _, _ = select.select([stdin_fd, sock_fd], [], [])

            if sock_fd in readable:
                try:
                    data = sock.recv(4096)
                except OSError as exc:
                    print(f"Connection error: {exc}", file=sys.stderr)
                    return
                if not data:
                    print("Server closed the connection.")
                    return
                recv_buf.extend(data)
                while True:
                    # same newline framing as the server; a TRADE can land mid-type
                    idx = recv_buf.find(b"\n")
                    if idx < 0:
                        break
                    line = bytes(recv_buf[:idx]).decode("utf-8", errors="replace").rstrip("\r")
                    del recv_buf[: idx + 1]
                    print(line, flush=True)

            if stdin_fd in readable:
                line = sys.stdin.readline()
                if line == "":
                    # Ctrl-D / piped stdin ended — hang up cleanly
                    send_line(sock, "QUIT")
                    return
                line = line.rstrip("\r\n")
                if not line:
                    continue
                send_line(sock, line)
                if line.split()[:1] == ["QUIT"]:
                    # try to print the OK before we exit
                    sock.settimeout(1.0)
                    try:
                        extra = sock.recv(4096)
                        recv_buf.extend(extra)
                    except OSError:
                        pass
                    while True:
                        idx = recv_buf.find(b"\n")
                        if idx < 0:
                            break
                        out = bytes(recv_buf[:idx]).decode("utf-8", errors="replace").rstrip("\r")
                        del recv_buf[: idx + 1]
                        print(out, flush=True)
                    return
    except KeyboardInterrupt:
        try:
            send_line(sock, "QUIT")  # Ctrl-C should still say goodbye
        except OSError:
            pass
        print()
