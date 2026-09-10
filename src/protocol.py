from __future__ import annotations

import re

MAX_LINE = 4096
TICKERS = frozenset({"JNST", "IMCT"})
MIN_QP = 1
MAX_N = 2_147_483_647
NAME_OK = re.compile(r"^[A-Za-z0-9_.-]+$")


class ProtocolError(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def error_line(reason: str) -> str:
    return f"ERROR {reason}\n"


def ok_line() -> str:
    return "OK\n"


def encode_line(message: str) -> bytes:
    if not message.endswith("\n"):
        message += "\n"
    return message.encode("utf-8")


class Scratch:
    # leftover bytes until a \n shows up
    def __init__(self) -> None:
        self.hold = b""

    def push(self, chunk: bytes) -> list[str]:
        if chunk == b"":
            return []
        blob = self.hold + chunk
        pieces = blob.split(b"\n")
        self.hold = pieces.pop()
        if len(self.hold) > MAX_LINE:
            self.hold = b""
            raise ProtocolError("line_too_long")
        out = []
        for piece in pieces:
            if len(piece) > MAX_LINE:
                raise ProtocolError("line_too_long")
            out.append(piece.decode("utf-8", errors="replace").rstrip("\r"))
        return out


def parse_positive_int(token: str, name: str) -> int:
    if not token or token[0] == "-":
        raise ProtocolError(f"invalid_{name}")
    if not token.isdigit():
        raise ProtocolError(f"invalid_{name}")
    n = int(token)
    if n < MIN_QP or n > MAX_N:
        raise ProtocolError(f"invalid_{name}")
    return n


def parse_order_id(token: str) -> int:
    if not token or token[0] == "-":
        raise ProtocolError("invalid_order_id")
    if not token.isdigit():
        raise ProtocolError("invalid_order_id")
    n = int(token)
    if n < 0 or n > MAX_N:
        raise ProtocolError("invalid_order_id")
    return n


def parse_instrument(token: str) -> str:
    if token not in TICKERS:
        raise ProtocolError("invalid_instrument")
    return token


def parse_username(token: str) -> str:
    if not token or not NAME_OK.fullmatch(token):
        raise ProtocolError("invalid_username")
    return token


def require_argc(parts: list[str], expected: int, command: str) -> None:
    if len(parts) != expected:
        raise ProtocolError(f"invalid_{command.lower()}_args")


def parse_command(line: str) -> tuple[str, list[str]]:
    bits = line.split()
    if not bits:
        raise ProtocolError("empty_message")
    return bits[0].upper(), bits
