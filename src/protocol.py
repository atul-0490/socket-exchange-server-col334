# Shared protocol bits. TCP doesn't keep message boundaries, so we split on \n.
from __future__ import annotations

import re
from typing import Optional

NEWLINE = b"\n"
MAX_LINE_BYTES = 4096

INSTRUMENTS = frozenset({"JNST", "IMCT"})  # only these two exist

MIN_QTY_PRICE = 1
MAX_INT = 2_147_483_647  # spec: 1 .. 2^31-1

USERNAME_RE = re.compile(r"^[A-Za-z0-9_.-]+$")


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


class LineBuffer:
    """Stick recv() chunks together until we see a full line."""

    def __init__(self) -> None:
        self._buf = bytearray()

    def feed(self, data: bytes) -> list[str]:
        if not data:
            return []

        self._buf.extend(data)
        messages: list[str] = []

        while True:
            idx = self._buf.find(NEWLINE)
            if idx < 0:
                # incomplete line; wait for the next recv
                if len(self._buf) > MAX_LINE_BYTES:
                    self._buf.clear()
                    raise ProtocolError("line_too_long")
                break

            raw = bytes(self._buf[:idx])
            del self._buf[: idx + 1]

            if len(raw) > MAX_LINE_BYTES:
                raise ProtocolError("line_too_long")

            # Windows clients might send \r\n; the protocol only cares about \n
            text = raw.decode("utf-8", errors="replace").rstrip("\r")
            messages.append(text)

        return messages


def parse_positive_int(token: str, name: str) -> int:
    # reject "-1" / "01abc" the cheap way; spec wants a plain decimal
    if not token or token[0] == "-":
        raise ProtocolError(f"invalid_{name}")
    if not token.isdigit():
        raise ProtocolError(f"invalid_{name}")
    value = int(token)
    if value < MIN_QTY_PRICE or value > MAX_INT:
        raise ProtocolError(f"invalid_{name}")
    return value


def parse_order_id(token: str) -> int:
    # order ids start at 0, unlike qty/price which must be >= 1
    if not token or token[0] == "-":
        raise ProtocolError("invalid_order_id")
    if not token.isdigit():
        raise ProtocolError("invalid_order_id")
    value = int(token)
    if value < 0 or value > MAX_INT:
        raise ProtocolError("invalid_order_id")
    return value


def parse_instrument(token: str) -> str:
    if token not in INSTRUMENTS:
        raise ProtocolError("invalid_instrument")
    return token


def parse_username(token: str) -> str:
    if not token or not USERNAME_RE.fullmatch(token):
        raise ProtocolError("invalid_username")
    return token


def require_argc(parts: list[str], expected: int, command: str) -> None:
    if len(parts) != expected:
        raise ProtocolError(f"invalid_{command.lower()}_args")


def parse_command(line: str) -> tuple[str, list[str]]:
    parts = line.split()
    if not parts:
        raise ProtocolError("empty_message")
    command = parts[0].upper()  # LOGIN / login / Login are the same
    return command, parts
