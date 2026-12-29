"""One node of the chat, the store and the bank. Three copies run as node-a, node-b and node-c.

Nodes talk to each other with POST /internal over HTTP. Every peer has its own queue and its own
sender thread, so a peer that cannot be reached never blocks a client or the other peer.
"""
import http.client
import json
import os
import queue
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                                 # e.g. "node-a"
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}    # {"node-b": "node-b:8000", ...}

RUN_ID = uuid.uuid4().hex                       # new after every restart, because the numbering starts again
TIMEOUT = 1.0           # a cut network does not refuse connections, it hangs
RETRY_DELAY = 0.2

lock = threading.Lock()                         # protects all state below
outbox = {p: queue.Queue() for p in PEERS}      # messages that wait for delivery, in sending order
sent = {p: 0 for p in PEERS}                    # number of the last message queued for each peer
received = {}                                   # run id of a peer -> number of the last message accepted from it

log = []                                        # chat messages in the order this node showed them
shown = {n: 0 for n in [NODE_ID, *PEERS]}       # how many messages from each node are in the log
waiting = []                                    # messages that arrived before something they depend on

store = {}                                      # key -> versions [{"value": ..., "vc": {...}}]
writes = {}                                     # key -> highest counter this node has used for the key

balance = 1000
snapshots = {}                                  # id -> {"balance", "in_flight", "open": channels still recorded}
lamport = 0
vector = {n: 0 for n in [NODE_ID, *PEERS]}      # vector clock: events this node knows about, per node


# --- network between the nodes: every channel is reliable, in order and without duplicates ---

def send(peer, kind, data):
    """Queue a message for one peer. Call with the lock held, so the queue has the order of the events."""
    sent[peer] += 1
    outbox[peer].put(json.dumps({"from": NODE_ID, "run": RUN_ID, "seq": sent[peer], "kind": kind, "data": data}))


def broadcast(kind, data):
    for peer in PEERS:
        send(peer, kind, data)


def sender(peer):
    """Deliver the queue of one peer. The next message goes out only after the peer confirmed this one."""
    while True:
        message = outbox[peer].get()
        while not post(PEERS[peer], message):
            time.sleep(RETRY_DELAY)


def post(address, message):
    connection = http.client.HTTPConnection(address, timeout=TIMEOUT)
    try:
        connection.request("POST", "/internal", message, {"Content-Type": "application/json"})
        return connection.getresponse().status == 200
    except (OSError, http.client.HTTPException):
        return False
    finally:
        connection.close()


def receive(message):
    """Handle a message from a peer. If our confirmation got lost, the peer sends it again: ignore it."""
    with lock:
        if message["seq"] <= received.get(message["run"], 0):
            return
        received[message["run"]] = message["seq"]
        HANDLERS[message["kind"]](message["from"], message["data"])


# --- chat ---

def say(text):
    global lamport
    with lock:
        lamport += 1
        vector[NODE_ID] += 1
        message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vector)}
        broadcast("chat", {"message": message, "seen": dict(shown)})
        show(message)
        return message


def show(message):
    log.append(message)
    shown[message["from"]] += 1


def on_chat(peer, data):
    """Show every waiting message whose causes are in the log. Each one may unblock others: start again."""
    waiting.append(data)
    while ready := next((w for w in waiting if is_ready(w["seen"])), None):
        waiting.remove(ready)
        tick(ready["message"])
        show(ready["message"])


def is_ready(seen):
    return all(shown[node] >= count for node, count in seen.items())


def tick(message):
    """Both clocks count a message when it is shown, not while it waits."""
    global lamport
    lamport = max(lamport, message["lamport"]) + 1
    for node, count in message["vc"].items():
        vector[node] = max(vector[node], count)
    vector[NODE_ID] += 1


# --- replicated store ---

def put(key, value, context):
    with lock:
        # Never reuse a counter, even if the context is old or empty: two versions would get the same clock.
        writes[key] = max(writes.get(key, 0), context.get(NODE_ID, 0)) + 1
        version = {"value": value, "vc": {**context, NODE_ID: writes[key]}}
        add_version(key, version)
        broadcast("version", {"key": key, "version": version})
        return version


def on_version(peer, data):
    add_version(data["key"], data["version"])


def add_version(key, new):
    """Keep only versions that no other version replaces. The arrival order does not change the result."""
    versions = store.get(key, [])
    if any(covers(old["vc"], new["vc"]) for old in versions):
        return                                  # we already have this version or a newer one
    store[key] = [old for old in versions if not covers(new["vc"], old["vc"])] + [new]


def covers(x, y):
    """True if clock x is equal to y or after it."""
    return all(x.get(node, 0) >= count for node, count in y.items())


# --- bank account and Chandy-Lamport snapshot ---

def transfer(peer, amount):
    global balance
    with lock:
        if amount > balance:
            return False
        balance -= amount
        send(peer, "money", amount)
        return True


def on_money(peer, amount):
    global balance
    balance += amount
    for snapshot in snapshots.values():
        if peer in snapshot["open"]:            # sent before the peer's snapshot, arrived after ours
            snapshot["in_flight"][peer].append(amount)


def start_snapshot():
    with lock:
        snapshot_id = uuid.uuid4().hex
        record(snapshot_id)
        return snapshot_id


def record(snapshot_id):
    """Save the balance and send markers in one step: no transfer can get between them in the queue."""
    snapshots[snapshot_id] = {"balance": balance, "in_flight": {p: [] for p in PEERS}, "open": set(PEERS)}
    broadcast("marker", snapshot_id)


def on_marker(peer, snapshot_id):
    """Everything the peer sent before its snapshot is here now, because channels keep the order."""
    if snapshot_id not in snapshots:
        record(snapshot_id)
    snapshots[snapshot_id]["open"].discard(peer)


def read_snapshot(snapshot_id):
    with lock:
        s = snapshots.get(snapshot_id)
        return s and {"done": not s["open"], "balance": s["balance"],
                      "in_flight": {p: list(amounts) for p, amounts in s["in_flight"].items()}}


HANDLERS = {"chat": on_chat, "version": on_version, "money": on_money, "marker": on_marker}


# --- HTTP API ---

class Handler(BaseHTTPRequestHandler):
    timeout = 10                                # drop connections that hang after a network cut

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                messages = list(log)
            return self.reply(200, {"messages": messages})
        if self.path.startswith("/kv/"):
            with lock:
                versions = list(store.get(unquote(self.path[4:]), []))
            return self.reply(200, {"versions": versions})
        if self.path == "/balance":
            return self.reply(200, {"balance": balance})
        if self.path.startswith("/snapshot/"):
            snapshot = read_snapshot(self.path[len("/snapshot/"):])
            return self.reply(200, snapshot) if snapshot else self.reply(404, {"error": "unknown snapshot"})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/internal":
            receive(self.body())
            return self.reply(200, {})
        if self.path == "/say":
            return self.reply(200, say(self.body()["text"]))
        if self.path == "/transfer":
            body = self.body()
            peer, amount = body.get("to"), body.get("amount")
            if peer not in PEERS or type(amount) is not int or amount <= 0:
                return self.reply(400, {"error": "to must be another node, amount a positive integer"})
            if not transfer(peer, amount):
                return self.reply(409, {"error": "not enough money"})
            return self.reply(200, {"ok": True})
        if self.path == "/snapshot":
            return self.reply(200, {"id": start_snapshot()})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            body = self.body()
            return self.reply(200, put(unquote(self.path[4:]), body["value"], body.get("context") or {}))
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128


if __name__ == "__main__":
    for name in PEERS:
        threading.Thread(target=sender, args=(name,), daemon=True).start()
    Server(("0.0.0.0", 8000), Handler).serve_forever()
