"""Lab 2: Logical Clocks.

One process implements a node of a three-node cluster:
  * Part 1-3: reliable causally-ordered chat with Lamport and vector clocks
  * Part 4:   a replicated key-value store with vector-clock conflicts
  * Part 6:   bank accounts and Chandy-Lamport snapshots
"""
import http.client
import json
import os
import queue
import threading
import time
import traceback
import urllib.parse
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

NODE_ID = os.environ.get("NODE_ID", "node-a")
PORT = int(os.environ.get("PORT", "8000"))


def parse_peer(entry):
    """Parse 'host:port' (node name == host) or 'name@host:port' for local runs."""
    if "@" in entry:
        name, address = entry.split("@", 1)
    else:
        address = entry
        name = entry.split(":", 1)[0]
    host, _, port = address.partition(":")
    return name, host, int(port or 8000)


RAW_PEERS = [p.strip() for p in os.environ.get("PEERS", "").split(",") if p.strip()]
PEERS = {name: (host, port) for name, host, port in (parse_peer(e) for e in RAW_PEERS)}
ALL_NODES = [NODE_ID] + list(PEERS.keys())

# One lock guards all in-memory state. Every transition of a clock, log,
# store version, balance or snapshot is atomic with respect to that lock.
LOCK = threading.RLock()


# ---------------------------------------------------------------------------
# Reliable background delivery: one FIFO queue + worker thread per
# (peer, kind). A message stays at the head of its queue until the peer
# acknowledges it with HTTP 200; retries are harmless because receivers
# deduplicate (chat ids, transfer ids) or merge idempotently (kv versions,
# snapshot markers).
# ---------------------------------------------------------------------------

def post_json(host, port, path, payload, timeout=1.0):
    body = json.dumps(payload).encode()
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        conn.request("POST", path, body=body, headers={"Content-Type": "application/json"})
        resp = conn.getresponse()
        data = resp.read()
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status}: {data[:200]!r}")
        return data
    finally:
        conn.close()


class PeerChannel:
    def __init__(self, host, port, path):
        self.host, self.port, self.path = host, port, path
        self.q = queue.Queue()
        threading.Thread(target=self._run, daemon=True).start()

    def send(self, payload):
        self.q.put(payload)

    def _run(self):
        while True:
            payload = self.q.get()
            while True:
                try:
                    post_json(self.host, self.port, self.path, payload)
                    break
                except Exception:
                    # Peer is cut off or not up yet: keep the message and retry.
                    time.sleep(0.15)


CHANNELS = {
    peer: {
        "chat": PeerChannel(host, port, "/internal/chat"),
        "kv": PeerChannel(host, port, "/internal/kv"),
        "bank": PeerChannel(host, port, "/internal/bank"),
    }
    for peer, (host, port) in PEERS.items()
}


def enqueue(peer, kind, payload):
    CHANNELS[peer][kind].send(payload)


# ---------------------------------------------------------------------------
# Chat (Parts 1-3): Lamport clock, vector clock, causal delivery
# ---------------------------------------------------------------------------

lamport = 0
chat_vc = {n: 0 for n in ALL_NODES}
chat_log = []                  # delivered messages, in delivery order
chat_counts = {n: 0 for n in ALL_NODES}   # delivered messages per origin
delivered_chat = set()         # ids already shown
pending_chat = {}              # id -> message waiting for missing predecessors
chat_seq = 0


def non_zero(vc):
    return {k: int(v) for k, v in vc.items() if int(v) > 0}


def public_chat_message(msg):
    return {
        "text": msg["text"],
        "from": msg["from"],
        "lamport": msg["lamport"],
        "vc": dict(msg["vc"]),
    }


def drain_pending_chat():
    """Show every buffered message whose causal predecessors have all been shown."""
    global lamport
    while True:
        ready = []
        for mid, msg in pending_chat.items():
            seen = msg.get("seen", {})
            if all(chat_counts.get(n, 0) >= int(count) for n, count in seen.items()):
                ready.append(msg)
        if not ready:
            return
        # Concurrent messages can be shown in any order; pick deterministically.
        ready.sort(key=lambda m: (int(m.get("lamport", 0)), m["id"]))
        msg = ready[0]
        del pending_chat[msg["id"]]

        # Receiving a message is one event: update Lamport and vector clocks.
        lamport = max(lamport, int(msg.get("lamport", 0))) + 1
        for n, value in msg.get("vc", {}).items():
            if int(value) > chat_vc.get(n, 0):
                chat_vc[n] = int(value)
        chat_vc[NODE_ID] = chat_vc.get(NODE_ID, 0) + 1

        chat_log.append(public_chat_message(msg))
        chat_counts[msg["from"]] = chat_counts.get(msg["from"], 0) + 1
        delivered_chat.add(msg["id"])


def local_say(text):
    global lamport, chat_seq
    with LOCK:
        # Counts of messages already delivered here (before this new one).
        seen = {n: count for n, count in chat_counts.items() if count > 0}

        # Sending is one event.
        lamport += 1
        chat_vc[NODE_ID] = chat_vc.get(NODE_ID, 0) + 1
        chat_seq += 1
        msg = {
            "id": f"{NODE_ID}:{chat_seq}",
            "text": text,
            "from": NODE_ID,
            "lamport": lamport,
            "vc": non_zero(chat_vc),
            "seen": seen,
        }

        # Show it locally at once.
        chat_log.append(public_chat_message(msg))
        chat_counts[NODE_ID] = chat_counts.get(NODE_ID, 0) + 1
        delivered_chat.add(msg["id"])

        # Replicate in the background.
        for peer in PEERS:
            enqueue(peer, "chat", msg)

        # A new delivered message can unblock buffered messages.
        drain_pending_chat()
        return {"ok": True, "lamport": lamport}


def receive_chat(msg):
    with LOCK:
        mid = msg.get("id")
        if not mid or mid in delivered_chat or mid in pending_chat:
            return  # duplicate: ignored, not an event
        pending_chat[mid] = msg
        drain_pending_chat()


def chat_log_view():
    with LOCK:
        return [dict(m) for m in chat_log]


# ---------------------------------------------------------------------------
# Replicated key-value store (Part 4)
# ---------------------------------------------------------------------------

kv_store = {}            # key -> [{"value": ..., "vc": {...}}, ...]
kv_local_counter = {}    # key -> highest own counter used for this key


def vc_dominates(a, b):
    """True if a >= b componentwise (a happened after or equals b)."""
    return all(a.get(k, 0) >= v for k, v in b.items())


def add_version(key, value, vc):
    """Merge a version into the local store, dropping dominated versions.

    Returns True if this call changed the local set of versions.
    """
    with LOCK:
        vc = non_zero(vc)
        versions = kv_store.setdefault(key, [])
        for existing in versions:
            ev = existing["vc"]
            if ev == vc:
                return False            # duplicate of a version we already have
            if vc_dominates(ev, vc):
                return False            # incoming is older than something we have

        # Drop versions this new one happened after.
        kept = [v for v in versions if not vc_dominates(vc, v["vc"])]
        kept.append({"value": value, "vc": vc})
        kv_store[key] = kept
        return True


def local_put(key, value, context):
    with LOCK:
        context = non_zero(context or {})
        # Never reuse an own counter for this key, even if the client's
        # context is older than versions we already hold.
        own = max(kv_local_counter.get(key, 0), context.get(NODE_ID, 0))
        for version in kv_store.get(key, []):
            own = max(own, version["vc"].get(NODE_ID, 0))
        own += 1
        kv_local_counter[key] = own

        new_vc = dict(context)
        new_vc[NODE_ID] = own
        new_vc = non_zero(new_vc)

        add_version(key, value, new_vc)
        for peer in PEERS:
            enqueue(peer, "kv", {"key": key, "value": value, "vc": new_vc})
        return {"ok": True, "vc": new_vc}


def kv_get(key):
    with LOCK:
        versions = [{"value": v["value"], "vc": dict(v["vc"])} for v in kv_store.get(key, [])]
    versions.sort(key=lambda v: json.dumps(v["vc"], sort_keys=True))
    return versions


def receive_kv(msg):
    add_version(msg["key"], msg["value"], msg.get("vc", {}))


# ---------------------------------------------------------------------------
# Bank and Chandy-Lamport snapshots (Part 6)
# ---------------------------------------------------------------------------

bank_balance = 1000
transfers_seen = set()   # transfer ids already applied (dedupe retries)
snapshots = {}           # sid -> snapshot record


def snapshot_done(rec):
    return all(peer in rec["recorded"] for peer in PEERS)


def create_snapshot_locked(sid, first_from=None):
    """Record local state and send markers on all outgoing channels.

    Called with LOCK held, so the balance snapshot and marker enqueueing are
    atomic with respect to transfers.
    """
    rec = {
        "balance": bank_balance,
        "in_flight": {peer: [] for peer in PEERS},
        "recorded": ({first_from} if first_from is not None else set()),
        "done": False,
    }
    snapshots[sid] = rec
    for peer in PEERS:
        enqueue(peer, "bank", {"type": "marker", "sid": sid, "from": NODE_ID})
    rec["done"] = snapshot_done(rec)
    return rec


def start_snapshot():
    sid = uuid.uuid4().hex
    with LOCK:
        create_snapshot_locked(sid)
    return {"id": sid}


def snapshot_view(sid):
    with LOCK:
        rec = snapshots.get(sid)
        if rec is None:
            return None
        return {
            "done": rec["done"],
            "balance": rec["balance"],
            "in_flight": {peer: list(amounts) for peer, amounts in rec["in_flight"].items()},
        }


def local_transfer(to, amount):
    global bank_balance
    with LOCK:
        bank_balance -= amount
        tid = uuid.uuid4().hex
        enqueue(to, "bank", {
            "type": "transfer",
            "id": tid,
            "from": NODE_ID,
            "to": to,
            "amount": amount,
        })
    return {"ok": True, "id": tid}


def receive_bank(msg):
    global bank_balance
    with LOCK:
        kind = msg.get("type")
        if kind == "transfer":
            tid = msg.get("id")
            amount = int(msg.get("amount", 0))
            source = msg.get("from")
            if not tid or tid in transfers_seen:
                return
            transfers_seen.add(tid)
            bank_balance += amount
            # If a snapshot is recording the channel from `source`, this
            # transfer belongs to its in-flight money.
            for rec in snapshots.values():
                if source not in rec["recorded"]:
                    rec["in_flight"].setdefault(source, []).append(amount)
        elif kind == "marker":
            sid = msg.get("sid")
            source = msg.get("from")
            if not sid or source not in PEERS:
                return
            rec = snapshots.get(sid)
            if rec is None:
                # First marker for this snapshot: record state, send markers.
                create_snapshot_locked(sid, first_from=source)
            elif source not in rec["recorded"]:
                rec["recorded"].add(source)
                rec["done"] = snapshot_done(rec)


# ---------------------------------------------------------------------------
# HTTP server
# ---------------------------------------------------------------------------

class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        length = int(self.headers.get("Content-Length", 0) or 0)
        raw = self.rfile.read(length) if length else b""
        return json.loads(raw or "{}")

    def path_tail(self, prefix):
        return urllib.parse.unquote(self.path[len(prefix):])

    def dispatch(self, method):
        try:
            self.handle_request(method)
        except Exception:
            traceback.print_exc()
            try:
                self.reply(500, {"error": "internal error"})
            except Exception:
                pass

    def handle_request(self, method):
        path = urllib.parse.urlsplit(self.path).path

        if method == "GET":
            if path == "/health":
                return self.reply(200, {"node": NODE_ID})
            if path == "/log":
                return self.reply(200, {"messages": chat_log_view()})
            if path == "/balance":
                with LOCK:
                    balance = bank_balance
                return self.reply(200, {"balance": balance})
            if path.startswith("/kv/"):
                return self.reply(200, {"versions": kv_get(self.path_tail("/kv/"))})
            if path.startswith("/snapshot/"):
                view = snapshot_view(self.path_tail("/snapshot/"))
                if view is None:
                    return self.reply(404, {"error": "unknown snapshot"})
                return self.reply(200, view)
            return self.reply(404, {"error": "not found"})

        if method == "POST":
            if path == "/say":
                body = self.body()
                return self.reply(200, local_say(body.get("text", "")))
            if path == "/transfer":
                body = self.body()
                to = body.get("to")
                if to not in PEERS:
                    return self.reply(400, {"error": "unknown target"})
                amount = int(body.get("amount", 0))
                return self.reply(200, local_transfer(to, amount))
            if path == "/snapshot":
                return self.reply(200, start_snapshot())
            if path == "/internal/chat":
                receive_chat(self.body())
                return self.reply(200, {"ok": True})
            if path == "/internal/kv":
                receive_kv(self.body())
                return self.reply(200, {"ok": True})
            if path == "/internal/bank":
                receive_bank(self.body())
                return self.reply(200, {"ok": True})
            return self.reply(404, {"error": "not found"})

        if method == "PUT":
            if path.startswith("/kv/"):
                key = self.path_tail("/kv/")
                body = self.body()
                result = local_put(key, body.get("value"), body.get("context", {}))
                return self.reply(200, result)
            return self.reply(404, {"error": "not found"})

        return self.reply(404, {"error": "not found"})

    def do_GET(self):
        self.dispatch("GET")

    def do_POST(self):
        self.dispatch("POST")

    def do_PUT(self):
        self.dispatch("PUT")

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


if __name__ == "__main__":
    Server(("0.0.0.0", PORT), Handler).serve_forever()
