# Lab 2 Report: Logical Clocks and Distributed State

**Course:** Concurrent and Distributed Computing  
**Assignment:** Lab 2 — Logical Clocks  
**Student:** Miras Nurgazy, IT-2402  
**Work mode:** Individual. Part 6 was completed as the solo bonus.

## Abstract

This report describes an in-memory distributed application made of three instances of one Python HTTP server. The nodes exchange chat messages, maintain logical clocks, preserve causal display order, replicate key-value data, and record a Chandy-Lamport snapshot. The implementation uses JSON over HTTP, per-peer outgoing queues, retries, and message IDs for duplicate suppression. The supplied test suite passed locally with 14 tests. GitHub Actions completed both the test and image publication jobs, and the published `cdc-lab2` container package is public.

## 1. Objective

The objective of the lab was to study event ordering and state coordination in a distributed system where machine clocks cannot be assumed to agree and network links can fail. The system must continue accepting local operations during a partition, retry communication after a failure, and preserve the meaning of messages and writes when they eventually arrive.

<sub>In my implementation, one Python program is started as three nodes. Each process gets a different `NODE_ID` and a list of peer addresses through environment variables. The HTTP API is used by the tests and by clients. Nodes use HTTP requests with JSON to communicate with each other. The state is held in memory, as required by the lab.</sub>

## 2. System design

The server uses Python's `ThreadingHTTPServer`. The `Handler` class maps HTTP paths and methods to the application logic. Shared state includes the clocks, chat log, pending messages, replicated store, balances, and snapshots. A lock protects these structures because requests can be handled by multiple threads at the same time.

<sub>I chose one outgoing queue per peer. A background worker for each peer takes messages from that queue and sends them in order. Each request uses a timeout. If the peer is not available, the worker retries after a short pause. The client-facing handler can return after placing work in the queue, so a temporary network failure does not hold the client request open. Messages and snapshot markers sent to a given peer use the same ordered queue.</sub>

## 3. Part 1 — Chat and Lamport clocks

The API provides `GET /health`, `POST /say`, and `GET /log`. A node records a locally sent message and then distributes it to its peers. The log contains the text, sender, Lamport timestamp, and vector clock.

<sub>When `POST /say` is received, `Handler.do_POST` reads the JSON body and calls `say`. Under the lock, `say` increments the Lamport clock, creates a unique message ID, creates the message data, appends the local log entry, and puts the message into each outgoing peer queue. The handler returns a response without waiting for remote delivery.</sub>

<sub>`deliver_to_peer` sends queued messages in order. It uses a one-second timeout and retries when the peer is unreachable. On receipt, `receive` checks the ID in `seen_ids`. A repeated delivery with an already seen ID is ignored, which prevents duplicate log entries while the process is running.</sub>

<sub>The Lamport clock is a scalar integer. Sending increments the local value. When an incoming message is displayed, `drain_waiting` sets the local clock to the maximum of the local and received values, then adds one. This preserves the rule that a causally later event has a larger Lamport timestamp. A larger timestamp alone does not prove causality between two events.</sub>

<sub>The log and duplicate-ID set are in memory. They support the lab's process lifetime but are not durable across a process restart.</sub>

### Part 1 code excerpt — sending and Lamport timestamp

<sub>This part of `say` creates the send event. It increments the Lamport clock and puts the message into the outgoing queues. The complete function also updates the vector clock and local log.</sub>

```python
with lock:
    clock += 1
    vector[NODE_ID] += 1
    message = {
        "id": str(uuid.uuid4()),
        "text": text,
        "from": NODE_ID,
        "lamport": clock,
        "vc": dict(vector),
        "seen": dict(shown_counts),
    }
    seen_ids.add(message["id"])
    messages.append({k: message[k] for k in ("text", "from", "lamport", "vc")})
    for pending in outgoing.values():
        pending.put(message)
```

## 4. Part 2 — Vector clocks

Each chat message also carries a vector clock. A vector contains one counter per node and records the event history known to the sender.

<sub>The program initializes the local vector with this node's ID at zero. In `say`, the sender increments its own component and attaches a copy of the complete vector to the outgoing message. The copy preserves the timestamp at the send event even as the live vector changes later.</sub>

<sub>When an incoming message becomes eligible for display, `drain_waiting` merges its vector into the local vector by taking the maximum for each node. It then increments the receiving node's own component. For example, after A sends with `{A: 1}`, B receives and records a receive event, then B's reply can carry `{A: 1, B: 2}`.</sub>

<sub>The `before` helper defines a strict vector-clock order. A vector is before another when every component is less than or equal to its matching component and at least one component is smaller. If neither vector is before the other, the events are concurrent. This comparison is used in the replicated store as well.</sub>

<sub>Compared with a Lamport clock, a vector clock uses more space because it stores a component for every node. In return, component-wise comparison can distinguish causally ordered events from concurrent events.</sub>

### Part 2 code excerpt — vector-clock merge

<sub>When a received message is displayed, the receiver merges every vector component using the maximum, then increments its own component for the receive event.</sub>

```python
clock = max(clock, ready["lamport"]) + 1
for node, count in ready["vc"].items():
    vector[node] = max(vector.get(node, 0), count)
vector[NODE_ID] += 1
```

## 5. Part 3 — Causal message ordering

A reply should not be displayed before the message that caused it. Network delays can cause a later message to arrive before an earlier dependency, so the receiver needs to delay display until the required messages are present.

<sub>Each chat message has a `seen` map. It records how many messages from each node the sender had already shown. The receiver tracks its own displayed-message counts in `shown_counts`.</sub>

<sub>`receive` puts a new, non-duplicate message into `waiting`. `drain_waiting` checks whether the local count for every sender is at least the count required by the message's `seen` map. If a dependency is missing, the message remains pending. After a message is displayed, the receiver increments the count for its sender and checks the waiting messages again.</sub>

<sub>For example, B receives A's question and then sends C an answer. B's answer includes a `seen` count showing that it had already displayed A's question. If C receives the answer first, C cannot satisfy that dependency and keeps the answer in `waiting`. When A's question arrives, C displays it, updates the count, and then displays B's answer. This keeps the causal order even when network arrival order differs.</sub>

<sub>The receive clocks are updated when the message is displayed, not while it is waiting. This matches the lab requirement that a message counts as received when it becomes visible in the log.</sub>

### Part 3 code excerpt — causal dependency check

<sub>The message is ready only when the receiver has displayed all messages required by its `seen` map. Otherwise it remains in the waiting collection.</sub>

```python
ready = next((m for m in waiting.values()
              if all(shown_counts.get(n, 0) >= count
                     for n, count in m["seen"].items())), None)
if ready is None:
    return
```

## 6. Part 4 — Replicated key-value store

Every node stores versions of each key. A version contains a value and a vector clock describing the write history for that key. The client supplies a context from a previous read when it writes.

<sub>`GET /kv/<key>` returns the current versions. `PUT /kv/<key>` calls `put_value`. The function copies the supplied context, chooses a local counter greater than the previous local counter and the local component in the context, creates a version, merges it locally, and queues a replication message for every peer.</sub>

<sub>When a replicated write arrives, `receive_write` calls `merge_version`. If a version is equal to or older than one already stored, it is discarded. Versions that are causally older than the incoming version are removed. Concurrent versions are kept because neither one is after the other according to `before`.</sub>

<sub>For example, after a network partition, A can write “milk,bread” while C independently writes “milk,tea”. Their clocks can be `{A: 2}` and `{A: 1, C: 1}`. Neither vector is before the other, so both versions are preserved. A client can read both, combine the values into “milk,bread,tea”, and write with a context containing both clocks. That merged version is causally after both earlier versions.</sub>

<sub>The lab specifies a known limitation: two clients writing at the same node with the same old context may create versions this per-node counter design cannot distinguish. The supplied tests do not cover that case. State is in memory and is not persisted across restarts.</sub>

### Part 4 code excerpt — deciding which versions survive

<sub>The merge keeps concurrent versions. A version that is already represented or is older than a stored version is ignored. Versions older than the incoming version are removed.</sub>

```python
versions = store.setdefault(key, [])
vc = version["vc"]
if any(v["vc"] == vc or before(vc, v["vc"]) for v in versions):
    return
store[key] = [v for v in versions if not before(v["vc"], vc)] + [version]
```

## 7. Part 5 — Chaos testing

Part 5 combines the earlier mechanisms while the test randomly cuts and restores network links. It checks that messages and writes are delivered, duplicates are suppressed, causal message order is preserved, and replicated versions converge after recovery.

<sub>No new endpoint is required for this part. The background peer workers retry queued requests during a partition. Message IDs prevent repeated deliveries from adding a second copy. Causal dependencies keep chat messages pending until they can be displayed in order. Vector-clock merging preserves concurrent store versions. When the network is repaired, workers continue delivering queued messages.</sub>

<sub>If a randomized test reports a seed, using the same seed repeats the same generated operation sequence. This makes a failure easier to reproduce and inspect.</sub>

### Part 5 code excerpt — retrying an unavailable peer

<sub>The worker uses a timeout and retries the same queue item until it receives a successful response. The receiver's ID check makes repeated chat delivery safe while the node is running.</sub>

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

<sub>`transfer` subtracts the amount from the sender and puts a transfer message into the destination's outgoing queue. When the receiver processes the transfer through `receive_bank`, it checks the transfer ID and adds the amount to its balance. The ID prevents a retried transfer from being applied twice.</sub>

<sub>`POST /snapshot` creates a snapshot ID and calls `start_snapshot`. The node records its current balance, initializes an in-flight list for each peer, and sends a marker to every peer. Markers and transfers use the same outgoing queue for each peer, preserving their send order on that channel.</sub>

<sub>When a node receives the first marker for a snapshot, it records its balance and forwards markers to its peers. It marks the channel from the marker sender as closed. Until a channel's marker arrives, transfers received from that sender are recorded as in flight. Such a transfer may have left the sender before the snapshot but not yet been included in the receiver's recorded balance.</sub>

<sub>`GET /snapshot/<id>` returns the local recorded balance, in-flight transfers, and a `done` flag. The flag becomes true after markers have closed all tracked peer channels. Across the three nodes, recorded balances plus in-flight money represent the initial total of 3000.</sub>

### Part 6 code excerpt — recording an in-flight transfer

<sub>For each active snapshot, an incoming transfer is recorded on the channel while that channel is still open. The live balance is then updated.</sub>

```python
for snap in snapshots.values():
    if sender not in snap["closed"]:
        snap["in_flight"][sender].append(message["amount"])
balance += message["amount"]
```

## 9. Part 7 — Testing and publication

The Docker image packages the node program. GitHub Actions runs the tests and, after they pass on a push to `main`, publishes an image tagged with the full commit SHA to GitHub Packages.

<sub>I ran the full local test suite and it reported 14 passing tests. The GitHub Actions run for commit `9310c32` showed successful `test` and `publish` jobs. The GitHub Packages page showed the `cdc-lab2` image marked `Public` with a tag corresponding to the published commit.</sub>

<sub>The repository also contains `NOTES.md` with run instructions, a design decision about separate per-peer outgoing queues, and a description of a bug and its fix. The final LMS submission is the URL of my fork.</sub>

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

## Suggested order for a demonstration

1. Introduce the three-node problem and explain why wall-clock timestamps are not enough.
2. Show `say`, `deliver_to_peer`, and `receive` for chat and retry delivery.
3. Show the clock update in `drain_waiting` and compare Lamport and vector clocks.
4. Trace a reply held in `waiting` until the earlier question arrives.
5. Show `put_value`, `before`, and `merge_version` and explain a concurrent write conflict.
6. Show `transfer`, `start_snapshot`, and `receive_bank` for the solo bonus.
7. Show the passing GitHub Actions run and the public package.
8. State the known limits and explain why the design handles the tested cases.
