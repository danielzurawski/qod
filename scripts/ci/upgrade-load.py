"""The client of scripts/ci/upgrade-checks.sh: reads over Flight SQL until SIGTERM.

Usage: upgrade-load.py HOST:PORT. Four threads open a connection per read and two keep theirs. Every
read is checked. Prints `READFAIL` per failed read, `SIGNIN <thread>` when a kept connection signs in
again, every second `COUNT` with the good reads of each thread, and at the end the totals and the
slowest good read. Exits 1 on a failed read, on a thread with too few good reads or one that hangs.
"""

import collections
import signal
import sys
import threading
import time

from adbc_driver_flightsql import ConnectionOptions, DatabaseOptions, dbapi

NEW, HELD = "new", "held"
MIN_READS = 10
ROWS = 200_000
PAUSE_SEC = 0.25
RPC_TIMEOUT_SEC = "60"

stop = threading.Event()
counts: collections.Counter = collections.Counter()
slowest = [0.0, ""]
lock = threading.Lock()


def connect(address):
    header = DatabaseOptions.RPC_CALL_HEADER_PREFIX.value
    return dbapi.connect(
        f"grpc+tcp://{address}",
        db_kwargs={"username": "reader", "password": "upgrade-check-reader",
                   header + "tenant": "acme", header + "pool": "sales"},
        conn_kwargs={ConnectionOptions.TIMEOUT_QUERY.value: RPC_TIMEOUT_SEC,
                     ConnectionOptions.TIMEOUT_FETCH.value: RPC_TIMEOUT_SEC},
        autocommit=True,
    )


def read(connection, n):
    with connection.cursor() as cursor:
        cursor.execute(f"SELECT sum(i) + {n} FROM range({ROWS}) t(i)")
        answer = cursor.fetchone()[0]
    expected = ROWS * (ROWS - 1) // 2 + n
    if answer != expected:
        raise AssertionError(f"wrong answer {answer}, expected {expected}")


def say(line):
    with lock:
        print(line.replace("\n", " ")[:300], flush=True)


def good(name, started):
    seconds = time.monotonic() - started
    with lock:
        counts[name] += 1
        if seconds > slowest[0]:
            slowest[:] = seconds, name


def failed(name, error):
    with lock:
        counts["failed"] += 1
    say(f"READFAIL {name} {error}")


def new_connections(address, name):
    n = 0
    while not stop.is_set():
        n += 1
        started = time.monotonic()
        try:
            with connect(address) as connection:
                read(connection, n)
            good(name, started)
        except Exception as error:
            failed(name, error)
        stop.wait(PAUSE_SEC)


def held_connection(address, name):
    connection, n = None, 0
    while not stop.is_set():
        n += 1
        started = time.monotonic()
        try:
            if connection is None:
                connection = connect(address)
            try:
                read(connection, n)
            except Exception as error:
                # A session lives in the manager that opened it: when that one retires, a client
                # signs in again. That is not a failed read; a failure of the second try is.
                if "UNAUTHENTICATED" not in str(error):
                    raise
                say(f"SIGNIN {name}")
                connection.close()
                connection = connect(address)
                read(connection, n)
            good(name, started)
        except Exception as error:
            failed(name, error)
            connection = None
        stop.wait(PAUSE_SEC)


def main():
    address = sys.argv[1]
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    workers = [(f"{NEW}-{i}", new_connections) for i in range(4)]
    workers += [(f"{HELD}-{i}", held_connection) for i in range(2)]
    threads = [threading.Thread(target=run, args=(address, name), daemon=True) for name, run in workers]
    for thread in threads:
        thread.start()
    while not stop.wait(1):
        say("COUNT " + " ".join(str(counts[name]) for name, _ in workers))
    for thread in threads:
        thread.join(2 * int(RPC_TIMEOUT_SEC))
    hung = sum(thread.is_alive() for thread in threads)
    reads = {kind: sum(counts[name] for name, _ in workers if name.startswith(kind)) for kind in (NEW, HELD)}
    say(f"TOTAL good reads: {reads[NEW]} on new connections, {reads[HELD]} on kept ones; "
        f"failed: {counts['failed']}; hung threads: {hung}; slowest: {slowest[0]:.1f}s ({slowest[1]})")
    too_few = any(counts[name] < MIN_READS for name, _ in workers)
    sys.exit(1 if counts["failed"] or hung or too_few else 0)


if __name__ == "__main__":
    main()
