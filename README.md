# Lab 2 Report: Logical Clocks and Distributed State

**Course:** Concurrent and Distributed Computing  
**Assignment:** Lab 2 — Logical Clocks  
**Student:** Miras Nurgazy, IT-2402  
**Work mode:** Individual. Part 6 was completed as the solo bonus.

## Abstract

This report describes an in-memory distributed application made of three instances of one Python HTTP server. The nodes exchange chat messages, maintain logical clocks, preserve causal display order, replicate key-value data, and record a Chandy-Lamport snapshot. The implementation uses JSON over HTTP, per-peer outgoing queues, retries, and message IDs for duplicate suppression. The supplied test suite passed locally with 14 tests. GitHub Actions completed both the test and image publication jobs, and the published `cdc-lab2` container package is public.

## 1. Objective

The objective of the lab was to study event ordering and state coordination in a distributed system where machine clocks cannot be assumed to agree and network links can fail. The system must continue accepting local operations during a partition, retry communication after a failure, and preserve the meaning of messages and writes when they eventually arrive.

<sub>In `node.py`, each process reads `NODE_ID` and `PEERS` from environment variables, keeps state in memory (`clock`, `vector`, `messages`, `store`, `balance`, `snapshots`), and starts one background `deliver_to_peer` thread per peer queue.</sub>

```python
NODE_ID = os.environ["NODE_ID"]
PEERS = [peer.strip() for peer in os.environ.get("PEERS", "").split(",") if peer.strip()]
peer_names = {peer.split(":")[0]: peer for peer in PEERS}
outgoing = {peer: queue.Queue() for peer in PEERS}
```

## 2. System design

The server uses Python's `ThreadingHTTPServer`. The `Handler` class maps HTTP paths and methods to the application logic. Shared state includes the clocks, chat log, pending messages, replicated store, balances, and snapshots. A lock protects these structures because requests can be handled by multiple threads at the same time.

<sub>All peer queues share one `deliver_to_peer` worker function, which routes messages by `kind` to `/replicate`, `/bank`, or `/deliver`, retries with a 1-second timeout and 0.25-second sleep, and preserves FIFO order per queue.</sub>

```python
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
```

## 3. Part 1 — Chat and Lamport clocks

The API provides `GET /health`, `POST /say`, and `GET /log`. A node records a locally sent message and then distributes it to its peers. The log contains the text, sender, Lamport timestamp, and vector clock.

<sub>`say` increments both `clock` and `vector[NODE_ID]` under `lock`, records `seen_ids`, appends the local log entry, increments `shown_counts[NODE_ID]`, calls `drain_waiting()`, and enqueues the message for every peer. `receive` deduplicates incoming messages by `id` before putting them into `waiting`.</sub>

```python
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
```

## 4. Part 2 — Vector clocks

Each chat message also carries a vector clock. A vector contains one counter per node and records the event history known to the sender.

<sub>`before` checks strict domination across the union of keys. In `drain_waiting`, displaying a ready message updates `clock = max(clock, ready["lamport"]) + 1`, merges every component of `ready["vc"]` with `max`, and increments `vector[NODE_ID]`.</sub>

```python
def before(left, right):
    """True when left is strictly dominated by right."""
    nodes = left.keys() | right.keys()
    return (all(left.get(n, 0) <= right.get(n, 0) for n in nodes)
            and any(left.get(n, 0) < right.get(n, 0) for n in nodes))
```

## 5. Part 3 — Causal message ordering

A reply should not be displayed before the message that caused it. Network delays can cause a later message to arrive before an earlier dependency, so the receiver needs to delay display until the required messages are present.

<sub>`drain_waiting` loops while there is a message in `waiting` whose `seen` requirements are all satisfied by `shown_counts`, then appends it to `messages` and increments `shown_counts[sender]`.</sub>

```python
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
```

## 6. Part 4 — Replicated key-value store

Every node stores versions of each key. A version contains a value and a vector clock describing the write history for that key. The client supplies a context from a previous read when it writes.

<sub>`put_value` advances `write_counters[key]` above both the previous counter and `context.get(NODE_ID, 0)`, merges locally, and queues a `kind: "write"` message. `merge_version` drops dominated/equal versions and removes versions strictly before the incoming one.</sub>

```python
def merge_version(key, version):
    """Called with lock held. Keep only versions not superseded by another."""
    versions = store.setdefault(key, [])
    vc = version["vc"]
    if any(v["vc"] == vc or before(vc, v["vc"]) for v in versions):
        return
    store[key] = [v for v in versions if not before(v["vc"], vc)] + [version]
```

## 7. Part 5 — Chaos testing

Part 5 combines the earlier mechanisms while the test randomly cuts and restores network links. It checks that messages and writes are delivered, duplicates are suppressed, causal message order is preserved, and replicated versions converge after recovery.

<sub>During partitions, `deliver_to_peer` keeps retrying the current queue item until `200`, while `seen_ids` (chat) and `bank_received` (transfers) prevent duplicate application on recovery.</sub>

```python
        while True:
            try:
                with urllib.request.urlopen(request, timeout=1) as response:
                    if response.status == 200:
                        break
            except (OSError, urllib.error.URLError):
                pass
            time.sleep(0.25)
```

## 8. Part 6 — Chandy-Lamport snapshot bonus

I completed this part as a solo bonus. Each of the three nodes starts with a balance of 1000. A snapshot records local balances and transfers that were still in flight across channels.

<sub>`start_snapshot` records `balance` and broadcasts a `marker`; `receive_bank` closes the sender channel on marker arrival, deduplicates transfers via `bank_received`, records in-flight amounts for open snapshots, and `snapshot_result` reports `done` once all peer channels are closed.</sub>

```python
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
```

## 9. Part 7 — Testing and publication

The Docker image packages the node program. GitHub Actions runs the tests and, after they pass on a push to `main`, publishes an image tagged with the full commit SHA to GitHub Packages.

<sub>`Handler` exposes the HTTP endpoints (`/health`, `/balance`, `/snapshot/<id>`, `/log`, `/kv/<key>`, `/snapshot`, `/transfer`, `/bank`, `/say`, `/replicate`, `/deliver`) used by the test suite and clients.</sub>

```python
        if self.path == "/snapshot":
            sid = str(uuid.uuid4())
            with lock:
                start_snapshot(sid)
            return self.reply(200, {"id": sid})
```

### Part 7 evidence to show

| Evidence | What it proves |
|---|---|
| Local terminal output with `14 passed` | The supplied local suite passed |
| GitHub Actions run with green `test` and `publish` jobs | CI tests passed and the image publish job completed |
| GitHub Packages page showing `cdc-lab2` as `Public` | The published image is publicly available |
| `NOTES.md` in the repository | Run instructions, design decision, and bug-fix note are present |

<sub>The screenshots should be genuine captures from the local test run and the user's GitHub pages. The assignment says not to put screenshots in `NOTES.md`, so keep evidence screenshots separately for the defense.</sub>

## 10. Conclusion

The lab demonstrates how logical clocks and message metadata help a distributed system reason about order without relying on synchronized wall clocks. Lamport clocks provide a scalar timestamp. Vector clocks represent causal history and concurrency. The `seen` metadata enforces causal display order. Version clocks preserve concurrent writes during partitions. Retry queues support communication recovery, and Chandy-Lamport markers capture node state and messages in flight.

The implementation passed the supplied tests and published a public container image. Its limits are the in-memory state and the assignment's documented same-node concurrent-write case. Those limits are important when comparing this teaching implementation with a production distributed database.

