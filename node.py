import json
import queue
import uuid
import os
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lock = threading.Lock()

lamport = 0
vc = {NODE_ID: 0}
seq = 0
log = []
delivered_ids = set()
delivered_counts = {}
pending = []
store = {}
store_counters = {}


def send_json(peer, path, payload, timeout=1.0):
    url = f"http://{peer}{path}"
    data = json.dumps(payload).encode()
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status


def replicate_chat_to_peer(peer, msg):
    while True:
        try:
            status = send_json(peer, "/internal/chat", msg, timeout=1.0)
            if 200 <= status < 300:
                return
        except (urllib.error.URLError, TimeoutError, OSError):
            pass
        time.sleep(0.15)


def can_deliver(msg):
    seen = msg.get("seen", {})
    for nid, count in seen.items():
        if delivered_counts.get(nid, 0) < count:
            return False
    return True


def deliver_message(msg):
    global lamport
    msg_id = msg["id"]
    if msg_id in delivered_ids:
        return

    lamport = max(lamport, msg["lamport"]) + 1

    msg_vc = msg["vc"]
    for nid, val in msg_vc.items():
        vc[nid] = max(vc.get(nid, 0), val)
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1

    delivered_ids.add(msg_id)
    sender = msg["from"]
    delivered_counts[sender] = delivered_counts.get(sender, 0) + 1

    log.append({
        "text": msg["text"],
        "from": sender,
        "lamport": msg["lamport"],
        "vc": dict(msg_vc),
    })


def flush_pending():
    progress = True
    while progress:
        progress = False
        still_pending = []
        for m in pending:
            if m["id"] in delivered_ids:
                progress = True
                continue
            if can_deliver(m):
                deliver_message(m)
                progress = True
            else:
                still_pending.append(m)
        pending[:] = still_pending


def clock_leq(a, b):
    return all(
        a.get(k, 0) <= b.get(k, 0)
        for k in set(a) | set(b)
    )


def merge_version(key, version):
    versions = store.get(key, [])

    if any(clock_leq(version["vc"], v["vc"])
           for v in versions):
        return

    store[key] = [
        v for v in versions
        if not clock_leq(v["vc"], version["vc"])
    ] + [version]


def replicate_store_to_peer(peer, key, version):
    payload = {"key": key, "version": version}

    while True:
        try:
            status = send_json(
                peer, "/internal/store", payload
            )
            if 200 <= status < 300:
                return
        except (urllib.error.URLError, TimeoutError, OSError):
            pass
        time.sleep(0.15)



# Part 6: Chandy-Lamport snapshot
bank_balance = 1000
bank_received = set()
snapshots = {}
bank_peers = {peer.split(":")[0]: peer for peer in PEERS}
bank_queues = {nid: queue.Queue() for nid in bank_peers}


def bank_worker(nid):
    outbox = bank_queues[nid]
    while True:
        msg = outbox.get()
        while True:
            try:
                status = send_json(bank_peers[nid], "/internal/bank", msg)
                if 200 <= status < 300:
                    break
            except (urllib.error.URLError, TimeoutError, OSError):
                pass
            time.sleep(0.15)
        outbox.task_done()


def start_snapshot(sid, first_sender=None):
    # Called with lock held.
    snapshots[sid] = {
        "balance": bank_balance,
        "in_flight": {nid: [] for nid in bank_peers},
        "closed": {first_sender} if first_sender else set(),
    }
    for nid in bank_peers:
        bank_queues[nid].put({
            "type": "marker", "id": sid, "from": NODE_ID
        })


def receive_bank(msg):
    global bank_balance
    sender = msg["from"]
    with lock:
        if msg["type"] == "marker":
            sid = msg["id"]
            if sid not in snapshots:
                start_snapshot(sid, sender)
            else:
                snapshots[sid]["closed"].add(sender)
        elif msg["type"] == "transfer":
            if msg["id"] in bank_received:
                return
            bank_received.add(msg["id"])
            amount = msg["amount"]
            bank_balance += amount
            for record in snapshots.values():
                if sender not in record["closed"]:
                    record["in_flight"][sender].append(amount)


def transfer_money(target, amount):
    global bank_balance
    with lock:
        bank_balance -= amount
        bank_queues[target].put({
            "type": "transfer", "id": uuid.uuid4().hex,
            "from": NODE_ID, "amount": amount
        })


def snapshot_result(sid):
    with lock:
        record = snapshots.get(sid)
        if record is None:
            return None
        return {
            "done": set(bank_peers) <= record["closed"],
            "balance": record["balance"],
            "in_flight": {
                nid: list(amounts)
                for nid, amounts in record["in_flight"].items()
            },
        }


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        length = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(length) or "{}")

    def do_GET(self):
        if self.path == "/balance":
            with lock:
                result = {"balance": bank_balance}
            return self.reply(200, result)

        if self.path.startswith("/snapshot/"):
            result = snapshot_result(self.path.split("/", 2)[2])
            if result is None:
                return self.reply(404, {"error": "unknown snapshot"})
            return self.reply(200, result)

        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                return self.reply(200, {"messages": list(log)})

        if self.path.startswith("/kv/"):
            key = self.path[4:]
            with lock:
                versions = list(store.get(key, []))
            return self.reply(200, {"versions": versions})

        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        if self.path == "/transfer":
            payload = self.body()
            target = payload["to"]
            amount = payload["amount"]
            if target not in bank_peers or amount <= 0:
                return self.reply(400, {"error": "invalid transfer"})
            transfer_money(target, amount)
            return self.reply(200, {"ok": True})

        if self.path == "/snapshot":
            sid = uuid.uuid4().hex
            with lock:
                start_snapshot(sid)
            return self.reply(200, {"id": sid})

        if self.path == "/internal/bank":
            receive_bank(self.body())
            return self.reply(200, {"ok": True})

        if self.path == "/say":
            global lamport, seq
            payload = self.body()
            text = payload["text"]

            with lock:
                seq += 1
                lamport += 1
                vc[NODE_ID] = vc.get(NODE_ID, 0) + 1

                msg_id = f"{NODE_ID}-{seq}"
                seen_snapshot = dict(delivered_counts)
                msg = {
                    "id": msg_id,
                    "text": text,
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": dict(vc),
                    "seen": seen_snapshot,
                }

                delivered_ids.add(msg_id)
                delivered_counts[NODE_ID] = delivered_counts.get(NODE_ID, 0) + 1
                log.append({
                    "text": text,
                    "from": NODE_ID,
                    "lamport": msg["lamport"],
                    "vc": dict(msg["vc"]),
                })

            for peer in PEERS:
                threading.Thread(
                    target=replicate_chat_to_peer,
                    args=(peer, msg),
                    daemon=True,
                ).start()

            return self.reply(200, {"id": msg_id, "lamport": msg["lamport"], "vc": msg["vc"]})

        if self.path == "/internal/chat":
            msg = self.body()
            with lock:
                msg_id = msg["id"]
                if msg_id not in delivered_ids and all(p["id"] != msg_id for p in pending):
                    if can_deliver(msg):
                        deliver_message(msg)
                        flush_pending()
                    else:
                        pending.append(msg)
            return self.reply(200, {"ok": True})

        if self.path == "/internal/store":
            payload = self.body()
            with lock:
                merge_version(payload["key"], payload["version"])
            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            key = self.path[4:]
            payload = self.body()

            with lock:
                context = dict(payload.get("context", {}))
                counter = max(
                    store_counters.get(key, 0),
                    context.get(NODE_ID, 0)
                ) + 1

                store_counters[key] = counter
                context[NODE_ID] = counter

                version = {
                    "value": payload["value"],
                    "vc": context
                }

                merge_version(key, version)

            for peer in PEERS:
                threading.Thread(
                    target=replicate_store_to_peer,
                    args=(peer, key, version),
                    daemon=True
                ).start()

            return self.reply(200, version)

        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


for nid in bank_peers:
    threading.Thread(target=bank_worker, args=(nid,), daemon=True).start()

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
