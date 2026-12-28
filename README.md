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
