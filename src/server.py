#!/usr/bin/env python3
# Exchange server: one thread, non-blocking sockets, kqueue.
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
    INSTRUMENTS,
    LineBuffer,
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


# FreeBSD still caps listen() at kern.ipc.somaxconn anyway.
LISTEN_BACKLOG = 8192
RECV_SIZE = 4096
MAX_SEND_BUF = 8 * 1024 * 1024  # drop a slow client before we eat all RAM
MAX_KEVENTS = 64

ROLE_TRADER = "trader"
ROLE_MARKET = "market"

if not hasattr(select, "kqueue"):
    sys.stderr.write("This server requires kqueue() (FreeBSD/macOS).\n")
    sys.exit(1)


@dataclass(slots=True)
class Order:
    order_id: int
    client_id: int
    side: str
    instrument: str
    price: int
    remaining: int


@dataclass(slots=True)
class Client:
    client_id: int
    sock: socket.socket
    addr: tuple
    recv_buf: LineBuffer = field(default_factory=LineBuffer)  # leftover bytes until \n
    send_buf: bytearray = field(default_factory=bytearray)  # unsent replies
    role: Optional[str] = None
    username: Optional[str] = None
    subscriptions: set[str] = field(default_factory=set)
    closed: bool = False
    want_write: bool = False


class ExchangeServer:
    def __init__(
        self,
        host: str,
        port: int,
        debug: bool = False,
        quiet: bool = False,
    ) -> None:
        self.host = host
        self.port = port
        self.debug = debug
        self.quiet = quiet

        self.listen_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listen_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)  # restart without TIME_WAIT pain
        self.listen_sock.setblocking(False)
        self.listen_sock.bind((host, port))
        self.listen_sock.listen(LISTEN_BACKLOG)

        # kqueue only wakes us for fds that actually have work
        self.kq = select.kqueue()
        self._kevent_change(
            self.listen_sock.fileno(),
            select.KQ_FILTER_READ,
            select.KQ_EV_ADD,
        )

        self.clients: dict[int, Client] = {}  # fd -> client
        self.clients_by_id: dict[int, Client] = {}  # client_id -> client (for BOUGHT/SOLD)
        self.trader_names: dict[str, int] = {}  # unique LOGIN names

        self.next_client_id = 1
        self.next_order_id = 0
        self.buys: dict[str, dict[int, deque[Order]]] = {
            inst: {} for inst in INSTRUMENTS
        }  # instrument -> price -> FIFO queue
        self.sells: dict[str, dict[int, deque[Order]]] = {
            inst: {} for inst in INSTRUMENTS
        }
        self.orders: dict[int, Order] = {}

        self._log(
            f"Exchange Server listening on {host}:{port} "
            f"(fd {self.listen_sock.fileno()}, kqueue)",
            always=True,
        )

    def _log(self, message: str, *, always: bool = False) -> None:
        if always or not self.quiet:
            print(message, flush=True)

    def _debug(self, message: str) -> None:
        if self.debug:
            print(f"[debug] {message}", file=sys.stderr, flush=True)

    def _kevent_change(self, fd: int, filt: int, flags: int) -> None:
        try:
            self.kq.control([select.kevent(fd, filt, flags)], 0)
        except OSError:
            pass

    def run(self) -> None:
        try:
            while True:
                events = self.kq.control(None, MAX_KEVENTS)  # blocks until something is ready
                for ev in events:
                    fd = ev.ident
                    if ev.flags & select.KQ_EV_ERROR:
                        # fd went bad (RST, etc.); don't leave it in the maps
                        if fd == self.listen_sock.fileno():
                            self._log(f"kqueue error on listen fd: {ev.data}")
                            continue
                        client = self.clients.get(fd)
                        if client is not None:
                            self._disconnect(client, "kqueue_error")
                        continue

                    if fd == self.listen_sock.fileno():
                        self._accept_loop()
                        continue

                    client = self.clients.get(fd)
                    if client is None or client.closed:
                        continue

                    if ev.filter == select.KQ_FILTER_READ:
                        self._handle_readable(client)
                    elif ev.filter == select.KQ_FILTER_WRITE:
                        self._flush_send(client)
        except KeyboardInterrupt:
            self._log("Exchange Server shutting down.", always=True)
        finally:
            self._shutdown()

    def _accept_loop(self) -> None:
        while True:
            try:
                conn, addr = self.listen_sock.accept()
            except BlockingIOError:
                return
            except OSError as exc:
                self._log(f"accept() failed: {exc}")
                return

            conn.setblocking(False)  # never sit in recv() on one client
            try:
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)  # tiny OK/TRADE lines
            except OSError:
                pass

            client_id = self.next_client_id
            self.next_client_id += 1
            client = Client(client_id=client_id, sock=conn, addr=addr)
            fd = conn.fileno()
            self.clients[fd] = client
            self.clients_by_id[client_id] = client
            self._kevent_change(fd, select.KQ_FILTER_READ, select.KQ_EV_ADD)
            if self.quiet:
                if client_id % 10000 == 0:
                    self._log(
                        f"Accepted {client_id} connections "
                        f"({len(self.clients)} currently open)",
                        always=True,
                    )
            else:
                self._log(
                    f"Accepted client {client_id} from {addr[0]}:{addr[1]} fd={fd}"
                )

    def _handle_readable(self, client: Client) -> None:
        try:
            data = client.sock.recv(RECV_SIZE)
        except BlockingIOError:
            return
        except OSError as exc:
            self._debug(f"client {client.client_id} recv error: {exc}")
            self._disconnect(client, "recv_error")
            return

        if not data:
            # FIN / orderly close -> recv returns b""
            self._disconnect(client, "peer_closed")
            return

        self._debug(
            f"client {client.client_id} recv {len(data)} bytes: {data!r}"
        )

        try:
            messages = client.recv_buf.feed(data)
        except ProtocolError as exc:
            self._queue_send(client, error_line(exc.reason))
            self._disconnect(client, exc.reason)
            return

        for message in messages:
            self._debug(f"client {client.client_id} message: {message!r}")
            self._handle_message(client, message)
            if client.closed:
                return

    def _handle_message(self, client: Client, line: str) -> None:
        try:
            command, parts = parse_command(line)
        except ProtocolError as exc:
            self._queue_send(client, error_line(exc.reason))
            return

        try:
            if command == "LOGIN":
                self._cmd_login(client, parts)
            elif command == "BUY":
                self._cmd_order(client, parts, "BUY")
            elif command == "SELL":
                self._cmd_order(client, parts, "SELL")
            elif command == "CANCEL":
                self._cmd_cancel(client, parts)
            elif command == "SUBSCRIBE":
                self._cmd_subscribe(client, parts)
            elif command == "UNSUBSCRIBE":
                self._cmd_unsubscribe(client, parts)
            elif command == "QUIT":
                self._queue_send(client, ok_line())  # send OK before we drop them
                self._disconnect(client, "quit")
            else:
                self._queue_send(client, error_line("unknown_command"))
        except ProtocolError as exc:
            self._queue_send(client, error_line(exc.reason))

    def _require_role(self, client: Client, role: str) -> None:
        if client.role is None:
            raise ProtocolError("not_logged_in")
        if client.role != role:
            raise ProtocolError("command_not_allowed")  # traders can't SUBSCRIBE, MD can't BUY

    def _cmd_login(self, client: Client, parts: list[str]) -> None:
        require_argc(parts, 2, "LOGIN")
        if client.role is not None:
            raise ProtocolError("already_identified")
        username = parse_username(parts[1])
        if username in self.trader_names:
            raise ProtocolError("username_taken")
        client.role = ROLE_TRADER
        client.username = username
        self.trader_names[username] = client.client_id
        self._queue_send(client, ok_line())
        self._log(f"Trader {client.client_id} logged in as {username}")

    def _cmd_subscribe(self, client: Client, parts: list[str]) -> None:
        require_argc(parts, 2, "SUBSCRIBE")
        instrument = parse_instrument(parts[1])
        if client.role is None:
            # first SUBSCRIBE also identifies this socket as market-data
            client.role = ROLE_MARKET
        self._require_role(client, ROLE_MARKET)
        client.subscriptions.add(instrument)
        self._queue_send(client, ok_line())

    def _cmd_unsubscribe(self, client: Client, parts: list[str]) -> None:
        require_argc(parts, 2, "UNSUBSCRIBE")
        instrument = parse_instrument(parts[1])
        self._require_role(client, ROLE_MARKET)
        client.subscriptions.discard(instrument)
        self._queue_send(client, ok_line())

    def _cmd_order(self, client: Client, parts: list[str], side: str) -> None:
        require_argc(parts, 4, side)
        self._require_role(client, ROLE_TRADER)
        instrument = parse_instrument(parts[1])
        quantity = parse_positive_int(parts[2], "quantity")
        price = parse_positive_int(parts[3], "price")

        order_id = self.next_order_id
        self.next_order_id += 1
        order = Order(
            order_id=order_id,
            client_id=client.client_id,
            side=side,
            instrument=instrument,
            price=price,
            remaining=quantity,
        )
        self.orders[order_id] = order
        self._queue_send(client, f"ORDER_ACCEPTED {order_id}\n")
        self._match(order)  # exact price only, same instrument
        if order.remaining > 0:
            book = self.buys if side == "BUY" else self.sells
            book[instrument].setdefault(price, deque()).append(order)
        else:
            self.orders.pop(order_id, None)  # fully filled on arrival, nothing to rest

    def _cmd_cancel(self, client: Client, parts: list[str]) -> None:
        require_argc(parts, 2, "CANCEL")
        self._require_role(client, ROLE_TRADER)
        order_id = parse_order_id(parts[1])
        order = self.orders.get(order_id)
        if order is None or order.client_id != client.client_id or order.remaining <= 0:
            raise ProtocolError("order_not_found")  # don't cancel someone else's order

        self._remove_from_book(order)
        order.remaining = 0
        self.orders.pop(order_id, None)
        self._queue_send(client, f"ORDER_CANCELLED {order_id}\n")

    def _remove_from_book(self, order: Order) -> None:
        book = self.buys if order.side == "BUY" else self.sells
        queue = book[order.instrument].get(order.price)
        if not queue:
            return
        try:
            queue.remove(order)
        except ValueError:
            return
        if not queue:
            del book[order.instrument][order.price]

    def _match(self, incoming: Order) -> None:
        opposite = self.sells if incoming.side == "BUY" else self.buys
        queue = opposite[incoming.instrument].get(incoming.price)
        if not queue:
            return

        while incoming.remaining > 0 and queue:
            resting = queue[0]  # FIFO at this exact price
            traded = min(incoming.remaining, resting.remaining)
            incoming.remaining -= traded
            resting.remaining -= traded

            buyer_id = incoming.client_id if incoming.side == "BUY" else resting.client_id
            seller_id = incoming.client_id if incoming.side == "SELL" else resting.client_id

            self._notify_execution(
                buyer_id,
                seller_id,
                incoming.instrument,
                traded,
                incoming.price,
            )

            if resting.remaining == 0:
                queue.popleft()
                self.orders.pop(resting.order_id, None)

        if not queue:
            opposite[incoming.instrument].pop(incoming.price, None)

    def _notify_execution(
        self,
        buyer_id: int,
        seller_id: int,
        instrument: str,
        quantity: int,
        price: int,
    ) -> None:
        buyer = self.clients_by_id.get(buyer_id)
        seller = self.clients_by_id.get(seller_id)
        if buyer is not None and not buyer.closed:
            self._queue_send(buyer, f"BOUGHT {instrument} {quantity} {price}\n")
        if seller is not None and not seller.closed:
            self._queue_send(seller, f"SOLD {instrument} {quantity} {price}\n")
        # trader can already be gone; the fill still happened, we just skip the notify

        trade = f"TRADE {instrument} {quantity} {price}\n"
        for other in list(self.clients.values()):
            if other.closed or other.role != ROLE_MARKET:
                continue
            if instrument in other.subscriptions:
                self._queue_send(other, trade)  # only people who SUBSCRIBE'd this inst

    def _queue_send(self, client: Client, message: str) -> None:
        if client.closed:
            return
        data = encode_line(message) if not message.endswith("\n") else message.encode("utf-8")
        if len(client.send_buf) + len(data) > MAX_SEND_BUF:
            # slow MD that never reads — drop them instead of eating RAM
            self._disconnect(client, "send_buffer_full")
            return
        client.send_buf.extend(data)
        self._flush_send(client)

    def _flush_send(self, client: Client) -> None:
        if client.closed:
            return
        while client.send_buf:
            try:
                sent = client.sock.send(client.send_buf)
            except BlockingIOError:
                # kernel send buffer full; wait for kqueue WRITE
                self._set_write_interest(client, True)
                return
            except OSError as exc:
                self._debug(f"client {client.client_id} send error: {exc}")
                self._disconnect(client, "send_error")
                return
            if sent <= 0:
                self._disconnect(client, "send_zero")
                return
            del client.send_buf[:sent]

        self._set_write_interest(client, False)

    def _set_write_interest(self, client: Client, wanted: bool) -> None:
        if client.closed or client.want_write == wanted:
            return
        try:
            fd = client.sock.fileno()
        except OSError:
            return
        flags = select.KQ_EV_ADD if wanted else select.KQ_EV_DELETE
        self._kevent_change(fd, select.KQ_FILTER_WRITE, flags)
        client.want_write = wanted

    def _disconnect(self, client: Client, reason: str) -> None:
        if client.closed:
            return
        client.closed = True
        if not self.quiet:
            self._log(
                f"Disconnect client {client.client_id} "
                f"({client.username or client.role or 'unidentified'}): {reason}"
            )

        try:
            fd = client.sock.fileno()
        except OSError:
            fd = -1
        if fd >= 0:
            self._kevent_change(fd, select.KQ_FILTER_READ, select.KQ_EV_DELETE)
            if client.want_write:
                self._kevent_change(fd, select.KQ_FILTER_WRITE, select.KQ_EV_DELETE)
            client.want_write = False

        if client.username is not None:
            current = self.trader_names.get(client.username)
            if current == client.client_id:
                del self.trader_names[client.username]

        self.clients.pop(fd, None)
        self.clients_by_id.pop(client.client_id, None)

        try:
            client.sock.close()
        except OSError:
            pass
        # leave resting orders in the book (handout says they survive disconnect)


    def _shutdown(self) -> None:
        for client in list(self.clients.values()):
            self._disconnect(client, "server_shutdown")
        try:
            self._kevent_change(
                self.listen_sock.fileno(),
                select.KQ_FILTER_READ,
                select.KQ_EV_DELETE,
            )
        except OSError:
            pass
        try:
            self.listen_sock.close()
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
        debug = True  # experiment 3 needed this without changing the harness argv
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
    # bump ulimit to the hard cap so the bonus generator can actually open fds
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
    server = ExchangeServer(host, port, debug=debug, quiet=quiet)
    server.run()


if __name__ == "__main__":
    main()
