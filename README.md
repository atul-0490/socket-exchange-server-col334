# The Socket Exchange: an Event-Driven Order-Matching Server over TCP

A single-threaded stock-exchange server in Python 3, built on non-blocking TCP sockets and FreeBSD `kqueue()`. It has trader and market-data clients, a line-framed text protocol, and price-level FIFO order matching. It was stress-tested to **70,000 concurrent idle connections**.

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB) ![FreeBSD](https://img.shields.io/badge/FreeBSD-kqueue-AB2B28) ![Course](https://img.shields.io/badge/IIT%20Delhi-COL334-8A2BE2)

## Overview

Traders connect over TCP, log in and send `BUY`, `SELL` and `CANCEL` orders for two instruments (`JNST`, `IMCT`). Market-data clients subscribe to instruments and receive a `TRADE` line for every fill. All of this is served by one process with one thread. Every socket is non-blocking and multiplexed through `kqueue`, so a silent, slow or crashed client cannot stall anyone else.

The project also served as a TCP lab. It shows the following with `sockstat`, `netstat`, `procstat` and `tcpdump` captures:

- a listening socket is distinct from accepted sockets
- TCP does not preserve message boundaries
- FIN and RST teardowns are visible and different
- a receiver that stops reading creates backpressure

It then pushes the server to the kernel's file-descriptor limits.

## Highlights

- **Single-threaded `kqueue` event loop** ([`src/server.py`](src/server.py)). The listen socket and every client fd are registered for `EVFILT_READ`. `EVFILT_WRITE` is enabled only while a client has unsent bytes and removed once its buffer drains, so idle connections cost no wakeups.
- **Message framing over a byte stream.** Each connection has a line buffer ([`src/protocol.py`](src/protocol.py)) that reassembles `recv()` chunks into newline-terminated messages and enforces a 4 KiB maximum line length. In testing, one `LOGIN` sent as four separate TCP writes was reassembled correctly.
- **Backpressure without blocking.** When `send()` hits `EAGAIN`, the leftover bytes go into a per-client output buffer, capped at 8 MiB. A client that exceeds the cap is disconnected rather than allowed to grow memory without limit.
- **Order matching engine.** Bid and ask books are kept per instrument, keyed by price, with a FIFO queue at each price level. An incoming order matches resting opposite-side orders at the same price, with partial fills (traded quantity = min of the two). `BOUGHT` and `SOLD` go to the two counterparties and `TRADE` goes to subscribers. Order IDs are global. `CANCEL` is allowed only for the order's owner, and resting orders stay on the book after their trader disconnects.
- **Protocol validation.** Clients have roles (the first `LOGIN` makes a trader, the first `SUBSCRIBE` makes a market-data client), usernames must be unique, and arguments are checked strictly. Each error gets a specific code (`ERROR not_logged_in`, `invalid_price`, `order_not_found`, `line_too_long` and others).
- **Scaling to 70k connections.** [`src/generate_clients.py`](src/generate_clients.py) opens idle TCP connections. It binds explicit source `(ip, port)` pairs across every local address to get past the limit of about 64k ephemeral ports. It backs off when the listen queue overflows and raises `RLIMIT_NOFILE` itself.
- **Interactive clients.** The trader and market-data clients ([`src/client_io.py`](src/client_io.py)) `select()` on both stdin and the socket, so asynchronous fills and trades print immediately while you are typing.

## How it works

```
 trader ─┐                         ┌──────────── ExchangeServer (1 thread) ────────────┐
 trader ─┼── TCP ──► listen fd ──► │ kqueue: READ on all fds, WRITE only if outbuf ≠ ∅  │
 md     ─┘                         │   recv → LineBuffer → parse → dispatch             │
                                   │   LOGIN/BUY/SELL/CANCEL ──► order books            │
                                   │   fills ──► BOUGHT/SOLD to traders, TRADE to subs  │
                                   │   send → per-client outbuf (≤ 8 MiB) on EAGAIN     │
                                   └────────────────────────────────────────────────────┘
```

**Protocol** (one command per `\n`-terminated line; replies are `OK`, `ERROR <reason>` or an event):

| Client | Commands | Server events |
|---|---|---|
| Trader | `LOGIN <user>`, `BUY <inst> <qty> <px>`, `SELL ...`, `CANCEL <id>`, `QUIT` | `ORDER_ACCEPTED <id>`, `ORDER_CANCELLED <id>`, `BOUGHT/SOLD <inst> <qty> <px>` |
| Market data | `SUBSCRIBE <inst>`, `UNSUBSCRIBE <inst>`, `QUIT` | `TRADE <inst> <qty> <px>` |

## Results

All measurements were taken on a FreeBSD 15.1 VM with Python 3.12, from [`report.pdf`](report.pdf).

**Isolation and backpressure.**

- A client stopped partway through a `LOGIN` line and then sent nothing. Another client still got `OK` in **0.002 s**, and `procstat -kk` showed the server waiting in `kevent`, not blocked in `recv`.
- In another test, a market-data client stopped reading while **5,000 trades** were generated. Its socket's Recv-Q grew to **85,000 bytes**. All 5,000 trades still completed, and every other connection's queues stayed at 0.

![Slow receiver: Recv-Q 85000 on one socket, 0 elsewhere](report/figures/exp7_1.png)

**Connection scalability** (idle connections; server RSS from `ps`, system-wide open files from `kern.openfiles`):

| Idle connections | Server RSS (KB) | System open files | Established |
|---:|---:|---:|---:|
| 10,000 | 26,172 | 20,313 | 10,000 |
| 40,000 | 55,460 | 80,306 | 40,000 |
| 70,000 | 84,416 | 140,313 | 70,000 |

- Every requested connection count from 10k to 70k was held, and server CPU stayed at or below 8.3%.
- The bottleneck was the kernel, not the server. With the default `kern.maxfiles` (129,841), the generator failed with `ENFILE` at about **61.5k** connections, because the client and server together need roughly 140k fds.
- The table needed these limits raised (old → new):
  - `kern.maxfiles` 129,841 → 300,000
  - `kern.maxfilesperproc` 116,856 → 250,000
  - `kern.ipc.maxsockets` 129,841 → 300,000
  - `kern.ipc.somaxconn` 128 → 4,096

![70,000 idle connections held](report/figures/exp9_70k.png)

## Getting started

**Requirements:** Python 3.10+ and an OS with `kqueue()` (FreeBSD or macOS; tested on FreeBSD 15.1 with Python 3.12). There are no third-party packages. Run all commands from the repo root.

```sh
make prepare                                   # chmod +x the launchers
./server/run-server 127.0.0.1 5000             # or: make server
./client/run-trader 127.0.0.1 5000 alice       # or: make trader TRADER=alice
./client/run-market-data 127.0.0.1 5000 JNST   # or: make market INST=JNST
```

In the trader client, type commands such as:

```
BUY JNST 100 238
SELL IMCT 25 517
CANCEL 0
QUIT
```

Server flags: `--debug` (or `EXCHANGE_DEBUG=1`) logs every raw `recv()` chunk, and `--quiet` (or `EXCHANGE_QUIET=1`) turns off per-connection logs.

**Connection stress test (bonus):**

```sh
# as root, raise kernel limits first (see Results)
sudo sysctl kern.maxfiles=300000
sudo sysctl kern.maxfilesperproc=250000
sudo sysctl kern.ipc.maxsockets=300000
sudo sysctl kern.ipc.somaxconn=4096
ulimit -n 200000
./server/run-server --quiet 127.0.0.1 5000
python3 src/generate_clients.py 127.0.0.1 5000 70000 [--hold-seconds N]   # or: make bonus COUNT=70000
```

## Project structure

```
src/
├── server.py            kqueue event loop, order books, matching, subscriptions
├── protocol.py          line framing, validation, error codes
├── client_io.py         shared select()-based interactive client loop
├── trader.py            trader client
├── market_data.py       market-data client
└── generate_clients.py  idle-connection generator for the scalability test
server/run-server        launcher (exec python3 src/server.py)
client/run-trader        launcher
client/run-market-data   launcher
report.pdf               design notes and all experiment results
report/figures/          experiment screenshots
Makefile
```

## Team & acknowledgements

Built by Atul Kumar with Aarohi Yadav.

Course project for COL334: Computer Networks, IIT Delhi (2026). The protocol and experiment list come from the course assignment. The experiments were run with a course-provided `experiment.py` harness, which is not included in this repository.
