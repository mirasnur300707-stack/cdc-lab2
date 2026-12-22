"""Lab 2: causal chat, versioned store and distributed snapshots."""
import json
import os
import queue
import threading
import time
import urllib.error
import urllib.request
import urllib.parse
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = [peer.strip() for peer in os.environ.get("PEERS", "").split(",") if peer.strip()]

lock = threading.Lock()
clock = 0
vector = {NODE_ID: 0}
messages = []
seen_ids = set()
shown_counts = {}
waiting = {}
store = {}
write_counters = {}
balance = 1000
snapshots = {}
bank_received = set()
peer_names = {peer.split(":")[0]: peer for peer in PEERS}
outgoing = {peer: queue.Queue() for peer in PEERS}


def deliver_to_peer(peer, pending):
    """Send in order to one peer, retrying until it acknowledges the message."""
    while True:
        message = pending.get()
        data = json.dumps(message).encode("utf-8")
        kind = message.get("kind")
        path = "/replicate" if kind == "write" else "/bank" if kind in ("transfer", "marker") else "/deliver"
        request = urllib.request.Request(
            f"http://{peer}{path}", data=data,
            headers={"Content-Type": "application/json"}, method="POST"
        )
        while True:
            try:
                with urllib.request.urlopen(request, timeout=1) as response:
                    if response.status == 200:
                        break
            except (OSError, urllib.error.URLError):
                pass
            time.sleep(0.25)
        pending.task_done()


def say(text):
    global clock
    with lock:
        clock += 1
        vector[NODE_ID] += 1
        message = {"id": str(uuid.uuid4()), "text": text,
                   "from": NODE_ID, "lamport": clock, "vc": dict(vector),
                   "seen": dict(shown_counts)}
        seen_ids.add(message["id"])
        messages.append({k: message[k] for k in ("text", "from", "lamport", "vc")})
        shown_counts[NODE_ID] = shown_counts.get(NODE_ID, 0) + 1
        drain_waiting()
        for pending in outgoing.values():
            pending.put(message)


def drain_waiting():
    """Called with lock held. Only show messages whose dependencies are visible."""
    global clock
    while True:
        ready = next((m for m in waiting.values()
                      if all(shown_counts.get(n, 0) >= count
                             for n, count in m["seen"].items())), None)
        if ready is None:
            return
        del waiting[ready["id"]]
        clock = max(clock, ready["lamport"]) + 1
        for node, count in ready["vc"].items():
            vector[node] = max(vector.get(node, 0), count)
        vector[NODE_ID] += 1
        messages.append({k: ready[k] for k in ("text", "from", "lamport", "vc")})
        sender = ready["from"]
        shown_counts[sender] = shown_counts.get(sender, 0) + 1


def receive(message):
    with lock:
        if message["id"] in seen_ids:
            return
        seen_ids.add(message["id"])
        waiting[message["id"]] = message
        drain_waiting()


def before(left, right):
    """True when left is strictly dominated by right."""
    nodes = left.keys() | right.keys()
    return (all(left.get(n, 0) <= right.get(n, 0) for n in nodes)
            and any(left.get(n, 0) < right.get(n, 0) for n in nodes))


def merge_version(key, version):
    """Called with lock held. Keep only versions not superseded by another."""
    versions = store.setdefault(key, [])
    vc = version["vc"]
    if any(v["vc"] == vc or before(vc, v["vc"]) for v in versions):
        return
    store[key] = [v for v in versions if not before(v["vc"], vc)] + [version]


def put_value(key, value, context):
    with lock:
        vc = dict(context)
        counter = max(write_counters.get(key, 0), vc.get(NODE_ID, 0)) + 1
        write_counters[key] = counter
        vc[NODE_ID] = counter
        version = {"value": value, "vc": vc}
        merge_version(key, version)
        for pending in outgoing.values():
            pending.put({"kind": "write", "key": key, "version": version})


def receive_write(message):
    with lock:
        merge_version(message["key"], message["version"])


def start_snapshot(sid, first_channel=None):
    """Called with lock held. Record local state and send markers in channel order."""
    if sid in snapshots:
        if first_channel is not None:
            snapshots[sid]["closed"].add(first_channel)
        return
    snapshots[sid] = {
        "balance": balance,
        "in_flight": {name: [] for name in peer_names},
        "closed": {first_channel} if first_channel is not None else set(),
    }
    for pending in outgoing.values():
        pending.put({"kind": "marker", "sid": sid, "from": NODE_ID})


def transfer(to, amount):
    global balance
    with lock:
        pending = outgoing[peer_names[to]]
        balance -= amount
        pending.put({"kind": "transfer", "id": str(uuid.uuid4()),
                     "from": NODE_ID, "amount": amount})


def receive_bank(message):
    global balance
    with lock:
        sender = message["from"]
        if message["kind"] == "marker":
            start_snapshot(message["sid"], sender)
            return
        if message["id"] in bank_received:
            return
        bank_received.add(message["id"])
        for snap in snapshots.values():
            if sender not in snap["closed"]:
                snap["in_flight"][sender].append(message["amount"])
        balance += message["amount"]


def snapshot_result(sid):
    with lock:
        if sid not in snapshots:
            return None
        snap = snapshots[sid]
        return {"done": len(snap["closed"]) == len(peer_names),
                "balance": snap["balance"],
                "in_flight": {n: list(values) for n, values in snap["in_flight"].items()}}


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/balance":
            with lock:
                current = balance
            return self.reply(200, {"balance": current})
        if self.path.startswith("/snapshot/"):
            result = snapshot_result(self.path.split("/", 2)[2])
            if result is None:
                return self.reply(404, {"error": "unknown snapshot"})
            return self.reply(200, result)
        if self.path == "/log":
            with lock:
                snapshot = list(messages)
            return self.reply(200, {"messages": snapshot})
        if self.path.startswith("/kv/"):
            key = urllib.parse.unquote(self.path[4:])
            with lock:
                versions = list(store.get(key, []))
            return self.reply(200, {"versions": versions})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/snapshot":
            sid = str(uuid.uuid4())
            with lock:
                start_snapshot(sid)
            return self.reply(200, {"id": sid})
        if self.path == "/transfer":
            body = self.body()
            transfer(body["to"], body["amount"])
            return self.reply(200, {"ok": True})
        if self.path == "/bank":
            receive_bank(self.body())
            return self.reply(200, {"ok": True})
        if self.path == "/say":
            say(self.body()["text"])
            return self.reply(200, {"ok": True})
        if self.path == "/replicate":
            receive_write(self.body())
            return self.reply(200, {"ok": True})
        if self.path == "/deliver":
            receive(self.body())
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            key = urllib.parse.unquote(self.path[4:])
            body = self.body()
            put_value(key, body["value"], body.get("context", {}))
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    for peer, pending in outgoing.items():
        threading.Thread(target=deliver_to_peer, args=(peer, pending), daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("PORT", "8000"))), Handler).serve_forever()
