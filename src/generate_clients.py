from __future__ import annotations

import os
import resource
import signal
import socket
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

SOURCE_PORT_MIN = 1024
SOURCE_PORT_MAX = 65535


def discover_source_ips() -> list[str]:
    found: list[str] = []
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
            if ip not in found:
                found.append(ip)
    if "127.0.0.1" in found:
        found.remove("127.0.0.1")
        found.insert(0, "127.0.0.1")
    elif "127.0.0.1" not in found:
        found.insert(0, "127.0.0.1")
    return found


def iter_source_endpoints(dest_host: str, dest_port: int, source_ips: list[str]):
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
                sock.bind((src_ip, src_port))
                sock.settimeout(3.0)
                sock.connect((self.host, self.port))
                sock.settimeout(None)
            except OSError as exc:
                sock.close()
                err = getattr(exc, "errno", None)
                if err in (
                    getattr(socket, "EADDRINUSE", 48),
                    getattr(socket, "EADDRNOTAVAIL", 49),
                ):
                    continue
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
                    continue
                self.last_error = f"{exc} (while connecting from {src_ip}:{src_port})"
                return False

            self.sockets.append(sock)
            self._overflow_streak = 0
            return True

    def connect_many(self, target: int, progress_every: int = 1000) -> int:
        start = time.monotonic()
        while self.count < target:
            if not self.connect_one():
                break
            # after ~20k, pause a bit so the listen queue doesn't drop SYNs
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


def parse_args() -> tuple[str, int, int, float]:
    argv = sys.argv[1:]
    hold = 0.0
    if "--hold-seconds" in argv:
        i = argv.index("--hold-seconds")
        try:
            hold = float(argv[i + 1])
        except (IndexError, ValueError):
            print("need a number after --hold-seconds", file=sys.stderr)
            sys.exit(2)
        del argv[i:i + 2]
    if len(argv) != 3:
        print(
            f"Usage: {sys.argv[0]} <host> <port> <count> [--hold-seconds N]",
            file=sys.stderr,
        )
        sys.exit(2)
    host = argv[0]
    try:
        port = int(argv[1])
        n = int(argv[2])
    except ValueError:
        print("port and count must be integers", file=sys.stderr)
        sys.exit(2)
    return host, port, n, hold


def _raise_nofile(wanted: int = 200000) -> int:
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
    host, port, n, hold = parse_args()
    if n < 1:
        print("count must be positive", file=sys.stderr)
        sys.exit(2)

    nfiles = _raise_nofile()
    pool = IdleClientPool(host, port)

    print(f"RLIMIT_NOFILE={nfiles}")
    print(f"Source IPs: {', '.join(pool.source_ips)}")
    print(f"Connecting {n} idle TCP clients to {host}:{port}")
    print("No application-level data will be sent.")
    print()

    try:
        opened = pool.connect_many(n)
    except KeyboardInterrupt:
        opened = pool.count
        print("\nInterrupted.")

    print()
    print(f"Established {opened} idle connections.")
    if opened < n:
        print(f"Stopped early: {pool.last_error}")
        print("The sockets that did connect are still being held.")

    def _stop(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, _stop)

    try:
        if hold > 0:
            print(f"Holding for {hold:.0f} seconds...")
            time.sleep(hold)
        else:
            print("Holding connections. Press Ctrl-C to close them.")
            while True:
                time.sleep(60)
    except KeyboardInterrupt:
        print("\nClosing connections...")
    finally:
        pool.close()
        print("Done.")

    sys.exit(0 if opened >= n else 1)


if __name__ == "__main__":
    main()
