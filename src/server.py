from __future__ import annotations

import os
import resource
import select
import socket
import sys
from collections import deque
from dataclasses import dataclass, field
from typing import Optional

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from protocol import (
    TICKERS,
    Scratch,
    ProtocolError,
    encode_line,
    error_line,
    ok_line,
    parse_command,
    parse_instrument,
    parse_order_id,
    parse_positive_int,
    parse_username,
    require_argc,
)

BACKLOG = 8192
CHUNK = 4096
OUT_CAP = 8 * 1024 * 1024
KQ_BATCH = 64
AS_TRADER = "trader"
AS_MD = "market"

if not hasattr(select, "kqueue"):
    sys.stderr.write("This server requires kqueue() (FreeBSD/macOS).\n")
    sys.exit(1)


@dataclass(slots=True)
class Resting:
    oid: int
    owner: int
    side: str
    ticker: str
    px: int
    left: int


@dataclass(slots=True)
class Peer:
    cid: int
    sock: socket.socket
    addr: tuple
    inbuf: Scratch = field(default_factory=Scratch)
    outbuf: bytearray = field(default_factory=bytearray)
    role: Optional[str] = None
    username: Optional[str] = None
    subs: set[str] = field(default_factory=set)
    dead: bool = False
    waiting: bool = False


class ExchangeServer:
    def __init__(
        self,
        host: str,
        port: int,
        debug: bool = False,
        quiet: bool = False,
    ) -> None:
        self.debug = debug
        self.quiet = quiet
        self.bind_host = host
        self.bind_port = port
        ls = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        ls.setblocking(False)
        ls.bind((host, port))
        ls.listen(BACKLOG)
        self.ls = ls
        self.kq = select.kqueue()
        self._kq_mod(ls.fileno(), select.KQ_FILTER_READ, select.KQ_EV_ADD)
        self.by_fd: dict[int, Peer] = {}
        self.by_id: dict[int, Peer] = {}
        self.taken: dict[str, int] = {}
        self.next_cid = 1
        self.next_oid = 0
        self.bids: dict[str, dict[int, deque[Resting]]] = {t: {} for t in TICKERS}
        self.asks: dict[str, dict[int, deque[Resting]]] = {t: {} for t in TICKERS}
        self.live: dict[int, Resting] = {}
        self._log(
            f"Exchange Server listening on {host}:{port} "
            f"(fd {self.ls.fileno()}, kqueue)",
            always=True,
        )

    def _log(self, message: str, *, always: bool = False) -> None:
        if always or not self.quiet:
            print(message, flush=True)

    def _debug(self, message: str) -> None:
        if self.debug:
            print(f"[debug] {message}", file=sys.stderr, flush=True)

    def _kq_mod(self, fd: int, filt: int, flags: int) -> None:
        try:
            self.kq.control([select.kevent(fd, filt, flags)], 0)
        except OSError:
            pass

    def run(self) -> None:
        try:
            while True:
                evs = self.kq.control(None, KQ_BATCH)
                for ev in evs:
                    fd = ev.ident
                    if ev.flags & select.KQ_EV_ERROR:
                        if fd == self.ls.fileno():
                            self._log(f"kqueue error on listen fd: {ev.data}")
                            continue
                        who = self.by_fd.get(fd)
                        if who is not None:
                            self._drop(who, "kqueue_error")
                        continue
                    if fd == self.ls.fileno():
                        self._take_conns()
                        continue
                    who = self.by_fd.get(fd)
                    if who is None or who.dead:
                        continue
                    if ev.filter == select.KQ_FILTER_READ:
                        self._read_peer(who)
                    elif ev.filter == select.KQ_FILTER_WRITE:
                        self._drain(who)
        except KeyboardInterrupt:
            self._log("Exchange Server shutting down.", always=True)
        finally:
            self._stop()

    def _take_conns(self) -> None:
        while True:
            try:
                conn, addr = self.ls.accept()
            except BlockingIOError:
                return
            except OSError as exc:
                self._log(f"accept() failed: {exc}")
                return
            conn.setblocking(False)
            try:
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
            cid = self.next_cid
            self.next_cid += 1
            who = Peer(cid=cid, sock=conn, addr=addr)
            fd = conn.fileno()
            self.by_fd[fd] = who
            self.by_id[cid] = who
            self._kq_mod(fd, select.KQ_FILTER_READ, select.KQ_EV_ADD)
            if self.quiet:
                if cid % 10000 == 0:
                    self._log(
                        f"Accepted {cid} connections "
                        f"({len(self.by_fd)} currently open)",
                        always=True,
                    )
            else:
                self._log(
                    f"Accepted client {cid} from {addr[0]}:{addr[1]} fd={fd}"
                )

    def _read_peer(self, who: Peer) -> None:
        try:
            chunk = who.sock.recv(CHUNK)
        except BlockingIOError:
            return
        except OSError as exc:
            self._debug(f"client {who.cid} recv error: {exc}")
            self._drop(who, "recv_error")
            return
        if not chunk:
            # empty read = they sent FIN
            self._drop(who, "peer_closed")
            return
        self._debug(
            f"client {who.cid} recv {len(chunk)} bytes: {chunk!r}"
        )
        try:
            lines = who.inbuf.push(chunk)
        except ProtocolError as exc:
            self._put(who, error_line(exc.reason))
            self._drop(who, exc.reason)
            return
        for line in lines:
            self._debug(f"client {who.cid} message: {line!r}")
            self._do_cmd(who, line)
            if who.dead:
                return

    def _do_cmd(self, who: Peer, line: str) -> None:
        try:
            cmd, bits = parse_command(line)
        except ProtocolError as exc:
            self._put(who, error_line(exc.reason))
            return
        try:
            if cmd == "LOGIN":
                self._login(who, bits)
            elif cmd == "BUY":
                self._place(who, bits, "BUY")
            elif cmd == "SELL":
                self._place(who, bits, "SELL")
            elif cmd == "CANCEL":
                self._cancel(who, bits)
            elif cmd == "SUBSCRIBE":
                self._sub(who, bits)
            elif cmd == "UNSUBSCRIBE":
                self._unsub(who, bits)
            elif cmd == "QUIT":
                self._put(who, ok_line())
                self._drop(who, "quit")
            else:
                self._put(who, error_line("unknown_command"))
        except ProtocolError as exc:
            self._put(who, error_line(exc.reason))

    def _need_role(self, who: Peer, role: str) -> None:
        if who.role is None:
            raise ProtocolError("not_logged_in")
        if who.role != role:
            raise ProtocolError("command_not_allowed")

    def _login(self, who: Peer, bits: list[str]) -> None:
        require_argc(bits, 2, "LOGIN")
        if who.role is not None:
            raise ProtocolError("already_identified")
        name = parse_username(bits[1])
        if name in self.taken:
            raise ProtocolError("username_taken")
        who.role = AS_TRADER
        who.username = name
        self.taken[name] = who.cid
        self._put(who, ok_line())
        self._log(f"Trader {who.cid} logged in as {name}")

    def _sub(self, who: Peer, bits: list[str]) -> None:
        require_argc(bits, 2, "SUBSCRIBE")
        ticker = parse_instrument(bits[1])
        if who.role is None:
            # first SUBSCRIBE makes this a market data client
            who.role = AS_MD
        self._need_role(who, AS_MD)
        who.subs.add(ticker)
        self._put(who, ok_line())

    def _unsub(self, who: Peer, bits: list[str]) -> None:
        require_argc(bits, 2, "UNSUBSCRIBE")
        ticker = parse_instrument(bits[1])
        self._need_role(who, AS_MD)
        who.subs.discard(ticker)
        self._put(who, ok_line())

    def _place(self, who: Peer, bits: list[str], side: str) -> None:
        require_argc(bits, 4, side)
        self._need_role(who, AS_TRADER)
        ticker = parse_instrument(bits[1])
        qty = parse_positive_int(bits[2], "quantity")
        px = parse_positive_int(bits[3], "price")
        oid = self.next_oid
        self.next_oid += 1
        ord_ = Resting(
            oid=oid,
            owner=who.cid,
            side=side,
            ticker=ticker,
            px=px,
            left=qty,
        )
        self.live[oid] = ord_
        self._put(who, f"ORDER_ACCEPTED {oid}\n")
        self._fill(ord_)
        if ord_.left > 0:
            book = self.bids if side == "BUY" else self.asks
            book[ticker].setdefault(px, deque()).append(ord_)
        else:
            self.live.pop(oid, None)

    def _cancel(self, who: Peer, bits: list[str]) -> None:
        require_argc(bits, 2, "CANCEL")
        self._need_role(who, AS_TRADER)
        oid = parse_order_id(bits[1])
        ord_ = self.live.get(oid)
        if ord_ is None or ord_.owner != who.cid or ord_.left <= 0:
            raise ProtocolError("order_not_found")
        self._yank(ord_)
        ord_.left = 0
        self.live.pop(oid, None)
        self._put(who, f"ORDER_CANCELLED {oid}\n")

    def _yank(self, ord_: Resting) -> None:
        book = self.bids if ord_.side == "BUY" else self.asks
        q = book[ord_.ticker].get(ord_.px)
        if not q:
            return
        try:
            q.remove(ord_)
        except ValueError:
            return
        if not q:
            del book[ord_.ticker][ord_.px]

    def _fill(self, fresh: Resting) -> None:
        # only match same ticker at the exact same price
        other = self.asks if fresh.side == "BUY" else self.bids
        q = other[fresh.ticker].get(fresh.px)
        if not q:
            return
        while fresh.left > 0 and q:
            old = q[0]
            n = min(fresh.left, old.left)
            fresh.left -= n
            old.left -= n
            buy_id = fresh.owner if fresh.side == "BUY" else old.owner
            sell_id = fresh.owner if fresh.side == "SELL" else old.owner
            self._shout(buy_id, sell_id, fresh.ticker, n, fresh.px)
            if old.left == 0:
                q.popleft()
                self.live.pop(old.oid, None)
        if not q:
            other[fresh.ticker].pop(fresh.px, None)

    def _shout(
        self,
        buy_id: int,
        sell_id: int,
        ticker: str,
        qty: int,
        px: int,
    ) -> None:
        buyer = self.by_id.get(buy_id)
        seller = self.by_id.get(sell_id)
        if buyer is not None and not buyer.dead:
            self._put(buyer, f"BOUGHT {ticker} {qty} {px}\n")
        if seller is not None and not seller.dead:
            self._put(seller, f"SOLD {ticker} {qty} {px}\n")
        note = f"TRADE {ticker} {qty} {px}\n"
        for p in list(self.by_fd.values()):
            if p.dead or p.role != AS_MD:
                continue
            if ticker in p.subs:
                self._put(p, note)

    def _put(self, who: Peer, message: str) -> None:
        if who.dead:
            return
        data = encode_line(message) if not message.endswith("\n") else message.encode("utf-8")
        if len(who.outbuf) + len(data) > OUT_CAP:
            self._drop(who, "send_buffer_full")
            return
        who.outbuf.extend(data)
        self._drain(who)

    def _drain(self, who: Peer) -> None:
        if who.dead:
            return
        while who.outbuf:
            try:
                n = who.sock.send(who.outbuf)
            except BlockingIOError:
                self._watch_write(who, True)
                return
            except OSError as exc:
                self._debug(f"client {who.cid} send error: {exc}")
                self._drop(who, "send_error")
                return
            if n <= 0:
                self._drop(who, "send_zero")
                return
            del who.outbuf[:n]
        self._watch_write(who, False)

    def _watch_write(self, who: Peer, wanted: bool) -> None:
        if who.dead or who.waiting == wanted:
            return
        try:
            fd = who.sock.fileno()
        except OSError:
            return
        flags = select.KQ_EV_ADD if wanted else select.KQ_EV_DELETE
        self._kq_mod(fd, select.KQ_FILTER_WRITE, flags)
        who.waiting = wanted

    def _drop(self, who: Peer, reason: str) -> None:
        if who.dead:
            return
        who.dead = True
        if not self.quiet:
            self._log(
                f"Disconnect client {who.cid} "
                f"({who.username or who.role or 'unidentified'}): {reason}"
            )
        try:
            fd = who.sock.fileno()
        except OSError:
            fd = -1
        if fd >= 0:
            self._kq_mod(fd, select.KQ_FILTER_READ, select.KQ_EV_DELETE)
            if who.waiting:
                self._kq_mod(fd, select.KQ_FILTER_WRITE, select.KQ_EV_DELETE)
            who.waiting = False
        if who.username is not None:
            cur = self.taken.get(who.username)
            if cur == who.cid:
                del self.taken[who.username]
        self.by_fd.pop(fd, None)
        self.by_id.pop(who.cid, None)
        try:
            who.sock.close()
        except OSError:
            pass
        # resting orders stay on the book after they disconnect

    def _stop(self) -> None:
        for who in list(self.by_fd.values()):
            self._drop(who, "server_shutdown")
        try:
            self._kq_mod(
                self.ls.fileno(),
                select.KQ_FILTER_READ,
                select.KQ_EV_DELETE,
            )
        except OSError:
            pass
        try:
            self.ls.close()
        except OSError:
            pass
        try:
            self.kq.close()
        except OSError:
            pass


def parse_args(argv: list[str]) -> tuple[str, int, bool, bool]:
    args = list(argv)
    debug = False
    quiet = False
    if "--debug" in args:
        debug = True
        args.remove("--debug")
    if "--quiet" in args:
        quiet = True
        args.remove("--quiet")
    if os.environ.get("EXCHANGE_DEBUG"):
        debug = True
    if os.environ.get("EXCHANGE_QUIET"):
        quiet = True
    if len(args) != 2:
        print(
            f"Usage: {sys.argv[0]} [--debug] [--quiet] <host> <port>",
            file=sys.stderr,
        )
        sys.exit(2)
    host = args[0]
    try:
        port = int(args[1])
    except ValueError:
        print("Port must be an integer.", file=sys.stderr)
        sys.exit(2)
    if port < 1 or port > 65535:
        print("Port must be in range 1-65535.", file=sys.stderr)
        sys.exit(2)
    return host, port, debug, quiet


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
    nfiles = _raise_nofile()
    host, port, debug, quiet = parse_args(sys.argv[1:])
    if quiet:
        print(f"RLIMIT_NOFILE={nfiles}", flush=True)
    ExchangeServer(host, port, debug=debug, quiet=quiet).run()


if __name__ == "__main__":
    main()
