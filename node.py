import json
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


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
