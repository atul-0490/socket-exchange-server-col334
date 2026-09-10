# COL334 Assignment 2: The Socket Exchange

Python 3.10+ (tested on FreeBSD 15.1 / Python 3.12). No third-party packages.
Uses TCP sockets and `kqueue()`.

## Build / prepare

```sh
chmod +x server/run-server client/run-trader client/run-market-data
```

Run all commands from this directory.

## Exchange Server

```sh
./server/run-server 127.0.0.1 5000
```

Experiment 3 framing debug:

```sh
EXCHANGE_DEBUG=1 ./server/run-server 127.0.0.1 5000
```

or `./server/run-server --debug 127.0.0.1 5000`.

## Trader Client

```sh
./client/run-trader 127.0.0.1 5000 alice
```

Then type `BUY` / `SELL` / `CANCEL` / `QUIT` lines, for example:

```
BUY JNST 100 238
SELL IMCT 25 517
CANCEL 0
QUIT
```

## Market-Data Client

```sh
./client/run-market-data 127.0.0.1 5000 JNST
```

Optional extra instruments, or type `SUBSCRIBE` / `UNSUBSCRIBE` / `QUIT`.

## Experiments

The course harness starts the server as:

```sh
./server/run-server 127.0.0.1 5000
```

## Bonus (optional)

Idle-connection generator (no protocol messages):

```sh
./server/run-server --quiet 127.0.0.1 5000
python3 src/generate_clients.py 127.0.0.1 5000 70000
```

70k connections need ~140k file descriptors. As root (document old/new values in the report):

```sh
sudo sysctl kern.maxfiles=300000
sudo sysctl kern.maxfilesperproc=250000
sudo sysctl kern.ipc.maxsockets=300000
sudo sysctl kern.ipc.somaxconn=4096
ulimit -n 200000
```

Measure while connections are held:

```sh
ps -o pid,rss,vsz,pcpu -p <server-pid>
procstat -f <server-pid> | wc -l
sysctl kern.openfiles kern.maxfiles
netstat -m
```

## Configuration

- Address: `127.0.0.1:5000`
- Instruments: `JNST`, `IMCT`
- `EXCHANGE_DEBUG=1` or `--debug`: print each `recv()` chunk
- `EXCHANGE_QUIET=1` or `--quiet`: no per-client accept logs
