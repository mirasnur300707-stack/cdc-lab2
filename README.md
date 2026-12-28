# Lab 2: Logical Clocks

Three servers chat with each other and store the same data. Their wall clocks cannot be trusted and the
network between them breaks. You write the server, and you use **logical clocks** to keep everything in the
right order.

```mermaid
sequenceDiagram
    participant A as node-a
    participant B as node-b
    participant C as node-c
    A->>B: "who wants pizza?" vc = {a:1}
    Note over A,C: network between a and c is broken
    B->>C: "me!" vc = {a:1, b:2}
    Note over C: b had seen a message that c does not have, so wait
    A->>C: "who wants pizza?" (after the repair)
    Note over C: now show both, question first
```

You write **one program**. The tests start three copies of it as node-a, node-b and node-c, send requests, cut
the network between the copies and check the answers.

You build two kinds of logical clocks:

| Clock | What it is | What it tells you |
|---|---|---|
| **Lamport clock** (Part 1) | one number per message | an answer always has a larger number than its question |
| **Vector clock** (Parts 2 and 4) | one counter per node, e.g. `{"node-a": 2, "node-b": 1}` | whether two events are ordered or happened independently (concurrent) |

In general, clocks count **every event** on a node. In this lab there are two kinds of events: **sending** and **receiving** a
chat message. Sending one message to both other nodes is one event. A duplicate that you ignore is not an event.

Good explanation, with the same algorithms as here: [Kleppmann, Distributed Systems](https://www.cl.cam.ac.uk/teaching/2122/ConcDisSys/dist-sys-notes.pdf),
sections on logical time and broadcast, or his [video](https://www.youtube.com/watch?v=x-D8iFU1d-o).

## Start

1. Click **Fork** on this page. In your fork, open the **Actions** tab and enable workflows.
2. Clone **your fork**, not the original (Windows: inside WSL Ubuntu, with Docker Desktop running):

```bash
git clone https://github.com/YOUR-NAME/cdc-lab2.git
cd cdc-lab2
```

3. Write a `Dockerfile` that runs `node.py`.
4. Run the tests for Part 1. They fail, because the server does nothing yet:

```bash
sudo apt install python3-venv     # Ubuntu / WSL only, once
./test.sh -k part1
```

Then do the parts in order. For each part: write the code, run its test, then save and upload your work:

```bash
git add .
git commit -m "Part 1: Lamport clock"
git push
```

First time with git on this computer? Do this once. GitHub does not accept your password in the terminal, so log in with
the [GitHub CLI](https://cli.github.com):

```bash
git config --global user.name "Your Name"
git config --global user.email "you@example.com"     # visible in your public commits
gh auth login                                         # choose GitHub.com, HTTPS, login with a browser
```

`./test.sh` without options runs everything. GitHub runs the same tests after every push: a green check mark next to
your commit means that all tests passed, a red cross means that something failed (click it to see what).

`node.py` already contains an empty HTTP server. You may use another language if you prefer.

Every copy gets two environment variables: `NODE_ID` (`node-a`) and `PEERS` (`node-b:8000,node-c:8000`). The tests
only use the requests below, on port 8000, with JSON. How your nodes talk **to each other** is your decision: HTTP,
gRPC or your `rpc_lib.py` from Lab 1. Keep all data in memory.

## Part 1: Chat with Lamport clocks

| Request | Body | Answer |
|---|---|---|
| `GET /health` | | status 200 when the node is ready |
| `POST /say` | `{"text": "hi"}` | any JSON |
| `GET /log` | | `{"messages": [{"text": "hi", "from": "node-a", "lamport": 1}]}` in the order this node received them |

- `/say` adds the message to this node's log, answers the client **immediately**, and sends it to the other nodes in the background.
- If a node cannot be reached, keep trying. Every message must arrive exactly once.
- Lamport clock: sending a message adds 1. Receiving one sets the clock to `max(own, received) + 1`.

Test: `./test.sh -k part1`

## Part 2: Vector clocks

Add a vector clock `"vc"` to every message in `/log`: the clock of the sender at the moment it sent the message.

- Sending adds 1 to the node's **own** counter. The message carries a copy of the whole clock.
- Receiving takes the maximum of every counter, then adds 1 to the node's **own** counter.

```
node-a sends "pizza?"     {a:1}
node-b receives it        {a:1, b:1}
node-b sends "me!"        {a:1, b:2}
node-a receives it        {a:2, b:2}
```

Clock X is *before* Y if every counter in X is less than or equal to the one in Y, and they are not equal. If neither is before
the other, the messages are *concurrent*: neither sender knew about the other message.

Test: `./test.sh -k part2`

## Part 3: Causal order

The situation in the picture above: never show an answer before its question.

The vector clock counts all events, so it cannot tell you **which message** is missing. Send one more thing with every message:
`seen`, how many messages from each node the sender had in its log, for example `{"node-a": 1}`.

When a message arrives, compare `seen` with your own log:

- You have at least as many messages from every node: show it.
- You have fewer from some node: something is missing. Keep the message aside and check it again after every message you show.

A message counts as received (both clocks) when you show it, not while it waits.

Test: `./test.sh -k part3`

## Part 4: Replicated store

Every node keeps a full copy of a key-value store. Every stored version has its own vector clock.
This one counts only **writes** to that key: a copy of a version keeps the same clock on every node.

| Request | Body | Answer |
|---|---|---|
| `GET /kv/<key>` | | `{"versions": [{"value": "milk", "vc": {"node-a": 1}}]}`, or an empty list |
| `PUT /kv/<key>` | `{"value": "milk,eggs", "context": {"node-a": 1}}` | any JSON |

`context` is the clock of the version the client has read, or `{}` if it has read nothing.

- Clock of the new version: take `context` and raise this node's own counter. Never use the same counter twice for a key.
- Keep a version unless another one is *after* it. Two concurrent versions are a **conflict**: keep and return both, on every node.
- Known limit: if two clients write to the **same node** with the same old context, the second write replaces the first. One counter
  per node cannot tell them apart. The tests do not check this case.
- Write locally, answer the client in under 1 second, replicate in the background. This must also work while the node is cut off.

Example, a shopping cart during a network failure:

| Step | Every node returns |
|---|---|
| node-a writes `milk` | `milk` {a:1} |
| network breaks, node-a writes `milk,bread`, node-c writes `milk,tea` | node-a and node-c differ |
| network is repaired | **both**: `milk,bread` {a:2} and `milk,tea` {a:1, c:1} |
| a client merges them: `milk,bread,tea` with context {a:2, c:1} | one version again |

Amazon built its shopping cart this way: [Dynamo paper](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf), section 4.4.

Test: `./test.sh -k part4`

## Part 5: Chaos

Nothing new to build. The test sends random messages and writes while it breaks and repairs the network. At the end nothing may be
lost, doubled or in the wrong order. A failed run prints its `SEED`: repeat it with `SEED=123 ./test.sh -k part5`.

## Part 6: Snapshot (pairs: required, solo: +5 bonus)

Every node has a bank account with 1000. Implement the Chandy-Lamport snapshot: the recorded balances plus the money in flight are
always exactly 3000. One partner writes this part in a pull request, the other reviews and merges it.

| Request | Body | Answer |
|---|---|---|
| `GET /balance` | | `{"balance": 1000}` |
| `POST /transfer` | `{"to": "node-b", "amount": 5}` | any JSON; the money leaves at once and is added when the message arrives |
| `POST /snapshot` | | `{"id": "..."}` immediately, without waiting for the result |
| `GET /snapshot/<id>` | | what **this** node recorded: `{"done": true, "balance": 900, "in_flight": {"node-b": [5, 12], "node-c": []}}`; status 404 if it does not know the id yet |

Test: `./test.sh -k part6` (skipped until `GET /balance` works)

## Part 7: Publish

1. The job `publish` in `.github/workflows/ci.yml` is already written: when the tests pass on branch `main`, it pushes your
   image to `ghcr.io/<your GitHub name>/cdc-lab2:<full commit SHA>` (all lowercase). Push once and check that it ran.
2. Make the package public: your GitHub profile, **Packages**, `cdc-lab2`, **Package settings**, **Change visibility**.
   Check it: `docker logout ghcr.io`, then `docker pull` your image.
3. Fill in [NOTES.md](NOTES.md): half a page, no screenshots.

## Submit

Paste the link to your fork into the LMS, one per student or pair. We take your last commit before the deadline, pull the image you
published for it and run the original tests on it.

| | Solo | Pair |
|---|---|---|
| Part 1: Chat with Lamport clocks | 10 | 8 |
| Part 2: Vector clocks | 5 | 4 |
| Part 3: Causal order | 5 | 5 |
| Part 4: Replicated store | 20 | 15 |
| Part 5: Chaos | 10 | 8 |
| Part 6: Snapshot | +5 bonus | 10 |
| Part 7: image public 4, tests pass on GitHub 6, NOTES.md 10 | 20 | 20 |
| Defense: questions about the parts and your code | 30 | 30 |
| **Total** | **100** | **100** |

## Problems

| Problem | Fix |
|---|---|
| `GET /health must answer 200` | Your container crashed or does not listen on `0.0.0.0:8000`. Its output is printed above the error. |
| A test fails only after a `cut` | Connections to a cut node hang. Set a timeout of about 1 second and send from a background thread. |
| No tests run on GitHub | Enable workflows in the **Actions** tab of your fork. |
| `Permission denied` or `403` on push | You cloned the original. Run `git remote set-url origin https://github.com/YOUR-NAME/cdc-lab2.git`, then push again. |
| `refusing to allow ... workflow` on push | Log in again with `gh auth login` (HTTPS), or push with an SSH key. |
| `python3-venv` / `ensurepip` error | `sudo apt install python3-venv`, delete the folder `.venv`, run again. |

## Defense notes

<details>
<summary>Full Lab 2 defense</summary>

### Introduction

Hello. My assignment is Lab 2, “Logical Clocks.” The goal is to build a small distributed system with three nodes that exchange messages and replicate data.

A distributed system cannot always rely on wall-clock time. Different machines may have clocks that disagree, and the network can become unavailable. This lab uses logical clocks to represent event order and tests how the nodes behave during network failures.

The same Python program runs as three processes: node-a, node-b, and node-c. Each process receives its node ID and peer addresses through environment variables. The nodes expose an HTTP API and exchange JSON messages. Docker Compose starts the nodes, and the test script checks their behavior.

### Part 1: Lamport clocks and chat

The chat API has a health endpoint, a send endpoint, and a log endpoint. A client sends text to `/say`. The node adds the message to its local log and returns a response. It then sends the message to its peers in the background.

Every message has a unique ID. A receiving node remembers IDs it has already processed, which prevents duplicate messages when delivery is retried.

The Lamport clock is a single number. A node increments it when it sends a message. When it shows a received message, it sets the clock to the greater of its local value and the received value, then adds one. This makes a causally later event have a larger timestamp.

### Part 2: Vector clocks

A Lamport timestamp gives an order, but it cannot show whether two events happened independently. For this reason, the messages also contain vector clocks.

A vector clock has one counter for each node. When a node sends a message, it increments its own counter and attaches the vector to the message. When it shows a received message, it merges the counters by taking the maximum for each node, then increments its own counter.

If every counter in one vector is less than or equal to the corresponding counter in another, and at least one is smaller, the first event happened before the second. If neither vector is before the other, the events are concurrent.

### Part 3: Causal ordering

The next requirement is to avoid showing a reply before the message that caused it.

Every chat message includes a `seen` field. It records how many messages from each node the sender had already shown. When a message arrives, the receiver checks whether it has shown all the messages listed in `seen`.

If some dependency is missing, the message waits in a pending collection. The receiver checks pending messages again whenever it shows another message. This preserves causal order even when network connections are interrupted and messages arrive in a different order.

For example, if node B sees a question from node A and then sends an answer to node C, node C waits for the question if the answer arrives first. After the missing question arrives, C can show the question and then the answer.

### Part 4: Replicated key-value store

Each node keeps a copy of a key-value store. A stored value has a version and a vector clock for writes to that key.

When a client writes a value, it includes a context vector from a previous read. The node uses that context and increases its own counter to create the new version. It stores the version locally and queues replication to the other nodes.

When a replicated version arrives, the nodes compare its vector clock with the versions already stored. An older version can be removed when a later version arrives. Concurrent versions are both kept because neither one causally replaces the other. A client can read both versions, merge the values, and write a new version with a context that includes both.

The assignment describes a known limitation. If two clients write at the same node using the same old context, the per-node counter may not distinguish those writes. The tests do not cover that case.

### Part 5: Chaos testing

Part 5 checks the system during changing network conditions. The test sends messages and writes while links are cut and restored.

The test checks that messages are eventually delivered, that retries do not create duplicates, that causal order is respected, and that replicated data converges after the network is repaired. The background queues and retry logic support delivery after a peer becomes reachable again.

### Part 6: Chandy-Lamport snapshot

I completed the snapshot part as a solo bonus. Each node starts with a balance of 1000, so the initial total across three nodes is 3000.

A transfer reduces the sender’s balance when it is initiated. The receiver increases its balance when the transfer message arrives. To start a snapshot, a node records its local balance and sends marker messages to its peers.

When another node receives its first marker for that snapshot, it records its own balance and forwards markers. Until a marker closes an incoming channel, transfers received on that channel are recorded as in flight. The snapshot result contains the recorded local balance and the in-flight transfers.

This matters because a distributed snapshot must account for both state already recorded at the nodes and messages that were still traveling between nodes.

### Part 7: Testing and publishing

I ran the full test suite locally. It reported 14 passing tests. I also pushed the repository to my GitHub fork. GitHub Actions completed both the test job and the publish job successfully.

The workflow builds the Docker image and publishes it to GitHub Packages. I checked that the package is public. The repository contains the source code, the assignment README, and `NOTES.md`.

### Design decision and conclusion

One important design decision is to use one outgoing queue per peer. A node can answer the client quickly while a background worker sends messages and retries delivery if the network is unavailable. Messages for each peer remain ordered in that queue.

This assignment showed how logical clocks help describe event order without trusting wall-clock time. Vector clocks can reveal causality and concurrency. The `seen` field helps enforce causal display order. Version clocks preserve concurrent writes, and marker messages help record a consistent distributed snapshot.

</details>
