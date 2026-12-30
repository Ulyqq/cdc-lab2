# Lab 2 Report: Logical Clocks

**Student:** Kusherov Ulykpan  
**Group:** IT-2406  
**Course:** Concurrent and Distributed Computing (CDC)  
**Lab:** Lab 2 — Logical Clocks  
**Date:** December 30, 2026

---

## 1. Objective

Build one server program that runs as three cluster nodes (`node-a`, `node-b`, `node-c`) and
stays correct when the network between them is cut:

1. Reliable chat with Lamport clocks (Part 1).
2. Vector clocks that distinguish causal order from concurrency (Part 2).
3. Causal delivery: an answer is never shown before its question (Part 3).
4. A replicated key-value store that detects and keeps concurrent writes (Part 4).
5. Correctness under chaos: random messages, writes and partitions (Part 5).
6. Chandy–Lamport snapshots of bank balances with in-flight transfers (Part 6).
7. Containerization and CI-ready packaging (Part 7).

The implementation is in a single file, `node.py`, using only the Python standard library.

---

## 2. Architecture

### 2.1 Minimal dependencies and container

- `node.py` uses `ThreadingHTTPServer`, `threading`, `queue` and `http.client`.
- `Dockerfile` uses `python:3.12-slim`, copies `node.py` and listens on `0.0.0.0:8000`.
- All state is kept in memory; no database is required.

### 2.2 Shared state and locking

A single re-entrant lock (`LOCK`) guards every state transition: clocks, chat logs, pending chat
messages, KV versions, balances and snapshot records. This makes each local event atomic with respect
to concurrent HTTP requests.

### 2.3 Reliable background delivery

For every peer and every traffic type (`chat`, `kv`, `bank`) there is a dedicated `PeerChannel`:

- a thread-safe FIFO `queue.Queue`;
- one daemon worker thread;
- the worker takes the head message and repeatedly sends `POST /internal/...` with a 1-second
  timeout until it receives HTTP 200;
- failed attempts are retried every 150 ms, so nothing is dropped during a partition.

All internal communication is HTTP JSON. Retries are safe because:

| Traffic | Idempotency mechanism |
|---|---|
| Chat | unique message id `node-id:sequence`; delivered and pending IDs are tracked |
| KV | version merge is idempotent and clock-dominated versions are discarded |
| Bank transfer | unique transfer id; `transfers_seen` ignores duplicates |
| Snapshot marker | recording the same marker twice is a no-op |

Keeping request handlers free of network waits lets the public endpoints answer immediately even when
both peers are unreachable.

---

## 3. Part-by-part implementation

### Part 1 — Chat with Lamport clocks

Each node stores:

- `lamport` — local Lamport clock;
- `chat_log` — messages in the order this node showed them;
- `delivered_chat` and `pending_chat` — exactly-once and causal-buffering sets.

On `POST /say`:

1. The Lamport clock is incremented by 1 (sending is an event).
2. The message is appended to the local log immediately.
3. The message is queued for both peers in the background.

On receiving a message:

1. Duplicates are ignored and do **not** advance any clock.
2. When the message is shown, `lamport = max(local_lamport, message.lamport) + 1`.
3. The message keeps the sender's original `lamport` value in `/log`, so every node reports the same
   Lamport time for the same message, while local receive events still advance the clock.

`GET /log` returns `{"messages": [{"text", "from", "lamport", "vc"}, ...]}`.

### Part 2 — Vector clocks

Every node keeps `chat_vc[node]` for all three nodes. Messages carry a copy of the sender's full vector
clock (zero entries omitted):

- **Send:** increment own counter by 1, then send a copy.
- **Receive (when shown):** take the component-wise maximum with the incoming vector, then increment
  own counter by 1.

Example from the tests:

```
node-a sends "first"   -> vc {"node-a": 1}
node-b receives it     -> local vc {"node-a": 1, "node-b": 1}
node-b sends "second"  -> vc {"node-a": 1, "node-b": 2}
```

Two vectors are compared component-wise: `X < Y` if every counter of `X` is ≤ the corresponding
counter of `Y` and the vectors are not equal; otherwise they are concurrent. The stored message vector
is the sender's vector at send time, so all nodes agree on it.

### Part 3 — Causal delivery

Each message carries `seen`: the number of messages per origin that the sender had already delivered
before adding the new message itself. The sender's own message is deliberately excluded from `seen`
to avoid a self-dependency.

When a message arrives:

1. If it is a duplicate, ignore it.
2. Check for every origin `n`: `delivered_count[n] >= seen[n]`.
3. If true, show it (perform both clock updates, append to `/log`, update counts).
4. If false, put it in `pending_chat`.
5. After every message shown, re-scan the pending buffer and show any newly enabled messages.

A waiting message does not count as received and does not advance either clock. In the test scenario,
`node-c` holds `answer` until the missing `question` arrives, then shows `question` first and `answer`
second.

### Part 4 — Replicated key-value store

Each key maps to a set of versions `{"value": ..., "vc": {...}}`. Vector clocks here count only writes
to that key and are independent of chat clocks.

**Local write (`PUT /kv/<key>`):**

1. Take the client's `context` vector (empty if the client read nothing).
2. Choose the new own counter as
   `max(local_counter_for_key, context[self], max existing versions' self counter) + 1`.
   This guarantees an own counter is never reused for the same key, even if the client sends a stale
   context.
3. Set `vc[self] = counter`, merge the version locally, respond immediately, and replicate in the
   background.

**Merge rule (local and incoming versions):**

- If a stored version dominates the new one (component-wise ≥ and not equal), discard the new one.
- Otherwise remove all stored versions dominated by the new one and keep it.
- Equal versions are treated as duplicates.
- Concurrent versions (neither dominates) are both kept, which represents a conflict.

`GET /kv/<key>` returns all currently kept versions sorted deterministically. This gives the expected
Dynamo-style behaviour: a late old version is discarded, concurrent writes during a partition survive
on both sides and appear on every node after healing, and a client merge with a context covering all
versions replaces them with one dominating version.

### Part 5 — Chaos

No extra endpoints are needed. Reliability comes from the per-peer retry queues, and correctness from
deduplication, causal delivery and vector-clock merging. Each message and KV version is eventually
delivered directly from its origin to both peers after partitions are repaired. The chaos test with
random messages, cart updates and network cuts passes, including repeated runs with additional seeds.

### Part 6 — Chandy–Lamport snapshot

Each node starts with `balance = 1000`.

- `GET /balance` returns the current balance.
- `POST /transfer` atomically subtracts the amount locally, creates a transfer ID and queues the
  transfer to the target; the target adds the amount when the transfer arrives. Duplicate transfer
  IDs are ignored.
- `POST /snapshot` creates a snapshot ID, records local balance, and queues a marker to every peer
  before returning `{"id": ...}`.
- On the first marker with an unknown ID, a node records its balance, marks the incoming channel of
  that marker as closed, and queues markers to every peer. The balance record and marker enqueueing
  happen under the same lock as transfers, so the cut is consistent.
- Any transfer received on a channel that is still recording (its snapshot exists but the marker from
  that source has not arrived yet) is appended to `in_flight[source]` for that snapshot.
- Transfers and markers share the same FIFO bank channel per peer, which guarantees that a transfer
  sent before a marker is processed before that marker, and a transfer sent after a marker is not
  included in the snapshot.
- `GET /snapshot/<id>` returns `{"done", "balance", "in_flight"}` for this node, or 404 if the ID is
  not known yet. A snapshot is `done` once markers from all peers have been received.

Because markers travel on FIFO channels after the local state is recorded, the recorded balances plus
the recorded in-flight transfers always equal 3000, including under continuous transfers and during a
partition with 100 units in flight.

### Part 7 — Packaging and CI

- `Dockerfile` builds the node image; `compose.yml` was not modified.
- The provided GitHub Actions workflow builds, runs all tests and publishes the image on `main`.
- `NOTES.md` contains the required run instructions, design decision and bug-fix note.
- The repository was implemented and verified locally. To finish publication, the work must be pushed
  to the student's own GitHub fork on `main` with Actions enabled, and the resulting package made
  public as described in the README. (The local clone's `origin` still points to the original
  upstream repository, so no external push was made.)

---

## 4. Public HTTP API

| Method | Path | Purpose |
|---|---|---|
| GET | `/health` | 200 when ready |
| GET | `/log` | Chat messages with `text`, `from`, `lamport`, `vc` |
| POST | `/say` | Add chat message and replicate in background |
| GET | `/kv/<key>` | All kept versions for a key |
| PUT | `/kv/<key>` | Write a new version using a client context |
| GET | `/balance` | Current bank balance |
| POST | `/transfer` | Send money to a peer |
| POST | `/snapshot` | Start a Chandy–Lamport snapshot |
| GET | `/snapshot/<id>` | Read this node's recorded snapshot piece |

Internal endpoints under `/internal/chat`, `/internal/kv` and `/internal/bank` are used only
between nodes.

---

## 5. Testing and results

Environment: Docker Desktop (Linux containers), Python 3.11 test runner with `pytest 8.4.2` and
`pytest-xdist 3.8.0`.

Image build:

```bash
docker build -t lab2-node .
```

Full test run:

```text
14 passed in 22.73s
```

Breakdown:

- Part 1: 3 passed
- Part 2: 1 passed
- Part 3: 1 passed
- Part 4: 6 passed
- Part 5: 1 passed (plus separate chaos runs with `SEED=1`, `SEED=2`, `SEED=3` — all passed)
- Part 6: 2 passed

---

## 6. Bug found and fixed during development

After the first Part 6 run, `POST /transfer` returned HTTP 500 and the moving-money test emitted
thread exceptions. The failure was in `local_transfer`:

```python
bank_balance -= amount
```

Without `global bank_balance`, Python treated the variable as local and raised `UnboundLocalError`.
Adding `global bank_balance` fixed the handler; both snapshot tests passed afterwards.

Fix commit: `5a5de8c3d59da7da41f7b8b453113725a3e7a656`
(`Implement logical clocks, causal chat, replicated store and snapshots`).

---

## 7. Design notes and known limits

- **Single lock:** simple and race-free for this lab's scale; throughput is limited by serializing local
  state changes, but no network call is made while holding the lock.
- **FIFO retry channels:** preserve ordering per peer/channel and make Chandy–Lamport correct without
  extra sequence numbers on markers.
- **Known Part 4 limit:** two writes to the same node with the same stale context are ordered by the
  node's local per-key counter; the later write dominates and replaces the earlier one, as described in
  the README.
- **In-memory state:** all data and snapshots are lost when a node restarts; persistence is outside the
  scope of this lab.

---

## 8. How to run

```bash
docker build -t lab2-node .
IMAGE=lab2-node ./test.sh            # everything
IMAGE=lab2-node ./test.sh -k part1   # one part
```

Or run the three nodes with Docker Compose as defined in `compose.yml` (after building `lab2-node`):

```bash
docker build -t lab2-node .
docker compose up -d
```
