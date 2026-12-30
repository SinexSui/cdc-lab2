"""One node: chat (Lamport and vector clocks, causal order), key-value store, snapshot."""
import json
import os
import queue
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]
PEER_IDS = [p.split(":")[0] for p in PEERS]     # e.g. ["node-b", "node-c"]
ALL = [NODE_ID] + PEER_IDS

lock = threading.RLock()                        # only one thread at a time touches the data below


# ---------- Sending to the other nodes ----------
# Every peer has its own queue and its own background thread. The thread repeats the
# first message until the peer confirms it, and only then takes the next one.
# So messages from one node always arrive in the order they were sent.

outbox = {peer: queue.Queue() for peer in PEERS}
sent_number = {peer: 0 for peer in PEERS}       # number of the last message put in each queue
got_number = {node: 0 for node in PEER_IDS}     # number of the last message accepted from each node


def send(peer, message):
    sent_number[peer] += 1
    outbox[peer].put({**message, "sender": NODE_ID, "number": sent_number[peer]})


def send_all(message):
    for peer in PEERS:
        send(peer, message)


def sender_loop(peer):
    while True:
        data = json.dumps(outbox[peer].get()).encode()
        while True:
            try:
                request = urllib.request.Request(f"http://{peer}/internal", data, method="POST")
                with urllib.request.urlopen(request, timeout=1):
                    break                       # the peer has it
            except OSError:
                time.sleep(0.2)                 # the peer cannot be reached: try again


def receive(message):
    """A message from another node arrived."""
    with lock:
        sender = message["sender"]
        if message["number"] <= got_number[sender]:
            return                              # a duplicate: we already have it
        got_number[sender] = message["number"]
        if message["kind"] == "chat":
            waiting.append(message)
            show_waiting()
        elif message["kind"] == "kv":
            add_version(message["key"], message["version"])
        elif message["kind"] == "money":
            receive_money(sender, message["amount"])
        elif message["kind"] == "marker":
            receive_marker(sender, message["id"])


# ---------- Parts 1, 2, 3: chat ----------

log = []                                        # messages this node shows
waiting = []                                    # messages that arrived too early (Part 3)
lamport = 0                                     # Part 1: one number
vector = {node: 0 for node in ALL}              # Part 2: one counter per node
shown = {node: 0 for node in ALL}               # Part 3: how many messages of each node are in the log


def add_to_log(message):
    log.append({field: message[field] for field in ("text", "from", "lamport", "vc")})
    shown[message["from"]] += 1


def say(text):
    global lamport
    with lock:
        lamport += 1                            # sending is an event
        vector[NODE_ID] += 1
        message = {"kind": "chat", "text": text, "from": NODE_ID, "lamport": lamport,
                   "vc": dict(vector), "seen": dict(shown)}
        add_to_log(message)
        send_all(message)


def can_show(message):
    """True if we have every message that the sender had when it wrote this one."""
    return all(shown[node] >= count for node, count in message["seen"].items())


def show_waiting():
    """Show every waiting message that is ready. One shown message can unlock another one."""
    global lamport
    progress = True
    while progress:
        progress = False
        for message in list(waiting):
            if can_show(message):
                waiting.remove(message)
                lamport = max(lamport, message["lamport"]) + 1      # receiving is an event
                for node in ALL:
                    vector[node] = max(vector[node], message["vc"][node])
                vector[NODE_ID] += 1
                add_to_log(message)
                progress = True


# ---------- Part 4: replicated store ----------

store = {}                                      # key -> list of versions {"value": ..., "vc": ...}
last_counter = {}                               # key -> last counter this node used for the key


def covers(x, y):
    """True if clock x is equal to clock y or after it."""
    return all(x.get(node, 0) >= count for node, count in y.items())


def add_version(key, new):
    versions = store.get(key, [])
    if any(covers(old["vc"], new["vc"]) for old in versions):
        return                                  # we already have this version or a later one
    store[key] = [old for old in versions if not covers(new["vc"], old["vc"])] + [new]


def put(key, value, context):
    with lock:
        counter = max(last_counter.get(key, 0), context.get(NODE_ID, 0)) + 1
        last_counter[key] = counter
        version = {"value": value, "vc": {**context, NODE_ID: counter}}
        add_version(key, version)
        send_all({"kind": "kv", "key": key, "version": version})


# ---------- Part 6: bank account and Chandy-Lamport snapshot ----------

balance = 1000
snapshots = {}                                  # id -> {"balance", "in_flight", "open"}


def transfer(to, amount):
    global balance
    with lock:
        if to not in PEER_IDS:
            return                              # to ourselves: nothing changes
        balance -= amount                       # the money leaves at once
        send(PEERS[PEER_IDS.index(to)], {"kind": "money", "amount": amount})


def receive_money(sender, amount):
    global balance
    balance += amount
    for snapshot in snapshots.values():
        if sender in snapshot["open"]:          # no marker from this node yet: the money was in flight
            snapshot["in_flight"][sender].append(amount)


def record(snapshot_id):
    """Write down our own balance and send a marker to everybody."""
    snapshots[snapshot_id] = {"balance": balance, "in_flight": {node: [] for node in PEER_IDS},
                              "open": set(PEER_IDS)}
    send_all({"kind": "marker", "id": snapshot_id})


def start_snapshot():
    with lock:
        snapshot_id = uuid.uuid4().hex
        record(snapshot_id)
        return snapshot_id


def receive_marker(sender, snapshot_id):
    if snapshot_id not in snapshots:            # the first marker: record now
        record(snapshot_id)
    snapshots[snapshot_id]["open"].discard(sender)      # nothing more is in flight from this node


# ---------- HTTP server ----------

def answer_get(path):
    """Answer for a GET request, or None if there is nothing."""
    with lock:
        if path == "/health":
            return {"node": NODE_ID}
        if path == "/log":
            return {"messages": list(log)}
        if path.startswith("/kv/"):
            return {"versions": store.get(unquote(path[len("/kv/"):]), [])}
        if path == "/balance":
            return {"balance": balance}
        snapshot = snapshots.get(path.removeprefix("/snapshot/"))
        if snapshot:
            return {"done": not snapshot["open"], "balance": snapshot["balance"],
                    "in_flight": {node: list(money) for node, money in snapshot["in_flight"].items()}}


class Handler(BaseHTTPRequestHandler):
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
        answer = answer_get(self.path)
        if answer is None:
            return self.reply(404, {"error": "not found"})
        self.reply(200, answer)

    def do_POST(self):
        body = self.body()
        answer = {"ok": True}
        if self.path == "/internal":            # from another node
            receive(body)
        elif self.path == "/say":
            say(body["text"])
        elif self.path == "/transfer":
            if body["amount"] <= 0:             # a negative amount would take the other node's money
                return self.reply(400, {"error": "amount must be positive"})
            transfer(body["to"], body["amount"])
        elif self.path == "/snapshot":
            answer = {"id": start_snapshot()}
        else:
            return self.reply(404, {"error": "not found"})
        self.reply(200, answer)

    def do_PUT(self):
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})
        body = self.body()
        put(unquote(self.path[len("/kv/"):]), body["value"], body.get("context") or {})
        self.reply(200, {"ok": True})

    def log_message(self, *args):
        pass


for address in PEERS:
    threading.Thread(target=sender_loop, args=(address,), daemon=True).start()

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
