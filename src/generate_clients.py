#!/usr/bin/env python3
# Bonus: open a pile of idle TCP connections and don't send LOGIN/BUY/etc.
from __future__ import annotations

import argparse
import os
import resource
import signal
import socket
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

SOURCE_PORT_MIN = 1024
SOURCE_PORT_MAX = 65535  # skip well-known ports


def discover_source_ips() -> list[str]:
    # 127.0.0.1 plus whatever ifconfig shows (need extra IPs past ~64k ports)
    ips: list[str] = []
    try:
        out = subprocess.check_output(["ifconfig", "-a"], text=True)
    except (OSError, subprocess.CalledProcessError):
        out = ""

    for line in out.splitlines():
        line = line.strip()
        if not line.startswith("inet "):
            continue
        parts = line.split()
        if len(parts) >= 2 and parts[1] != "0.0.0.0":
            ip = parts[1]
            if ip not in ips:
                ips.append(ip)

    if "127.0.0.1" in ips:
        ips.remove("127.0.0.1")
        ips.insert(0, "127.0.0.1")  # loopback first; extra aliases come after
    elif "127.0.0.1" not in ips:
        ips.insert(0, "127.0.0.1")
    return ips


def iter_source_endpoints(dest_host: str, dest_port: int, source_ips: list[str]):
    # one (ip, port) per 4-tuple; skip binding the same port we're connecting to
    for ip in source_ips:
        for port in range(SOURCE_PORT_MIN, SOURCE_PORT_MAX + 1):
            if ip == dest_host and port == dest_port:
                continue
            yield ip, port


class IdleClientPool:
    def __init__(self, host: str, port: int) -> None:
        self.host = host
        self.port = port
        self.sockets: list[socket.socket] = []
        self.source_ips = discover_source_ips()
        self._endpoints = iter_source_endpoints(host, port, self.source_ips)
        self.last_error = ""
        self._overflow_streak = 0

    @property
    def count(self) -> int:
        return len(self.sockets)

    def connect_one(self) -> bool:
        while True:
            try:
                src_ip, src_port = next(self._endpoints)
            except StopIteration:
                self.last_error = (
                    "no remaining local (ip, port) pairs "
                    f"(source IPs: {', '.join(self.source_ips)})"
                )
                return False

            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            except OSError as exc:
                self.last_error = (
                    f"{exc} (system file/socket table exhausted at "
                    f"{self.count} connections)"
                )
                return False
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                sock.bind((src_ip, src_port))  # pick the local 4-tuple ourselves
                sock.settimeout(3.0)
                sock.connect((self.host, self.port))
                sock.settimeout(None)  # hold forever after it connects
            except OSError as exc:
                sock.close()
                err = getattr(exc, "errno", None)
                if err in (
                    getattr(socket, "EADDRINUSE", 48),
                    getattr(socket, "EADDRNOTAVAIL", 49),
                ):
                    continue  # that local port is taken, try the next one
                if err in (
                    getattr(socket, "ECONNRESET", 54),
                    getattr(socket, "ECONNREFUSED", 61),
                    getattr(socket, "ETIMEDOUT", 60),
                ):
                    self._overflow_streak += 1
                    if self._overflow_streak >= 40:
                        self.last_error = (
                            f"{exc} (while connecting from {src_ip}:{src_port}); "
                            "listen queue overflowed repeatedly. Raise "
                            "kern.ipc.somaxconn or use a slower connect rate."
                        )
                        return False
                    time.sleep(0.05 * min(self._overflow_streak, 10))
                    continue  # listen queue full; retry after a short pause
                self.last_error = f"{exc} (while connecting from {src_ip}:{src_port})"
                return False

            self.sockets.append(sock)
            self._overflow_streak = 0
            return True  # keep the fd open; that's the whole point

    def connect_many(self, target: int, progress_every: int = 1000) -> int:
        start = time.monotonic()
        while self.count < target:
            if not self.connect_one():
                break

            # slow down a bit so somaxconn doesn't drop SYNs
            if self.count >= 20000 and self.count % 50 == 0:
                time.sleep(0.01)
            if progress_every and self.count % progress_every == 0:
                elapsed = time.monotonic() - start
                print(
                    f"  connected {self.count}/{target} "
                    f"({elapsed:.1f}s)",
                    flush=True,
                )
        return self.count

    def close(self) -> None:
        for sock in self.sockets:
            try:
                sock.close()
            except OSError:
                pass
        self.sockets.clear()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Open and hold idle TCP connections to the Exchange Server."
        )
    )
    parser.add_argument("host")
    parser.add_argument("port", type=int)
    parser.add_argument("count", type=int)
    parser.add_argument(
        "--hold-seconds",
        type=float,
        default=0.0,
        help="Hold connections this many seconds then exit (0 = until Ctrl-C)",
    )
    return parser.parse_args()


def _raise_nofile(wanted: int = 200000) -> int:
    # soft ulimit is 1024 on the VM; raise it to the hard cap if we can
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if os.geteuid() == 0:
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (wanted, wanted))
            return resource.getrlimit(resource.RLIMIT_NOFILE)[0]
        except (ValueError, OSError):
            pass
    if hard == resource.RLIM_INFINITY:
        target, new_hard = max(wanted, soft), hard
    else:
        target, new_hard = min(max(wanted, soft), hard), hard
    if target > soft:
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (target, new_hard))
        except (ValueError, OSError):
            return soft
    return resource.getrlimit(resource.RLIMIT_NOFILE)[0]


def main() -> None:
    args = parse_args()
    if args.count < 1:
        print("count must be positive", file=sys.stderr)
        sys.exit(2)

    nfiles = _raise_nofile()
    pool = IdleClientPool(args.host, args.port)

    print(f"RLIMIT_NOFILE={nfiles}")
    print(f"Source IPs: {', '.join(pool.source_ips)}")
    print(f"Connecting {args.count} idle TCP clients to {args.host}:{args.port}")
    print("No application-level data will be sent.")  # idle TCP only, no LOGIN
    print()

    try:
        opened = pool.connect_many(args.count)
    except KeyboardInterrupt:
        opened = pool.count
        print("\nInterrupted.")

    print()
    print(f"Established {opened} idle connections.")
    if opened < args.count:
        print(f"Stopped early: {pool.last_error}")
        print("The sockets that did connect are still being held.")

    def _stop(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, _stop)

    try:
        if args.hold_seconds > 0:
            print(f"Holding for {args.hold_seconds:.0f} seconds...")
            time.sleep(args.hold_seconds)
        else:
            print("Holding connections. Press Ctrl-C to close them.")
            while True:
                time.sleep(60)  # just keep the process (and the sockets) alive
    except KeyboardInterrupt:
        print("\nClosing connections...")
    finally:
        pool.close()
        print("Done.")

    sys.exit(0 if opened >= args.count else 1)


if __name__ == "__main__":
    main()
