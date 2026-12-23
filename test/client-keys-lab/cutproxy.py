"""TCP proxy to the object store that loses answers and cuts connections.

Every LOSE-th upload reaches the store, but its answer does not reach the
client. Every CUT_EVERY seconds all connections break and none is accepted for
CUT_FOR seconds. Prints the number of lost answers and cuts at each cut.
"""
import os
import socket
import threading
import time

LOSE, CUT_EVERY, CUT_FOR = int(os.environ["LOSE"]), float(os.environ["CUT_EVERY"]), float(os.environ["CUT_FOR"])
lock = threading.Lock()
state = {"puts": 0, "lost": 0, "cuts": 0, "down": False}
live = set()


def close(*socks):
    for s in socks:
        with lock:
            live.discard(s)
        try:
            s.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        s.close()


def serve(client):
    try:
        store = socket.create_connection(("minio", 9000), timeout=10)
    except OSError:
        close(client)
        return
    store.settimeout(None)
    with lock:
        live.update((client, store))
    lose = threading.Event()

    def up():
        try:
            while data := client.recv(65536):
                if data.startswith(b"PUT "):
                    with lock:
                        state["puts"] += 1
                        if state["puts"] % LOSE == 0:
                            lose.set()
                store.sendall(data)
        except OSError:
            pass
        close(client, store)

    threading.Thread(target=up, daemon=True).start()
    try:
        while data := store.recv(65536):
            if lose.is_set() and not data.startswith(b"HTTP/1.1 100"):
                with lock:
                    state["lost"] += 1
                break
            client.sendall(data)
    except OSError:
        pass
    close(client, store)


def cuts():
    while True:
        time.sleep(CUT_EVERY)
        with lock:
            state["down"], socks = True, list(live)
            state["cuts"] += 1
            print("%(lost)d answers lost, %(cuts)d cuts" % state, flush=True)
        close(*socks)
        time.sleep(CUT_FOR)
        state["down"] = False


threading.Thread(target=cuts, daemon=True).start()
srv = socket.create_server(("", 9000), backlog=256)
while True:
    c, _ = srv.accept()
    if state["down"]:
        c.close()
    else:
        threading.Thread(target=serve, args=(c,), daemon=True).start()
