import json
import os
import time
import threading
import queue
import uuid
import urllib.request
from urllib.parse import unquote
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lamport = 0
vector_clock = {}
messages = []
received_ids = set()
delivered_counts = {}
pending_messages = {}
kv_store = {}
kv_counters = {}
balance = 1000
snapshots = {}
transfer_ids = set()
peer_map = {peer.split(":")[0]: peer for peer in PEERS}
lock = threading.Lock()

outboxes = {peer: queue.Queue() for peer in PEERS}


def send_worker(peer):
    while True:
        message = outboxes[peer].get()

        while True:
            try:
                request = urllib.request.Request(
                    f"http://{peer}/{message.get('endpoint', 'receive')}", 
                    data=json.dumps(message).encode(),
                    headers={"Content-Type": "application/json"},
                    method="POST"
                )
                with urllib.request.urlopen(request, timeout=1) as response:
                    if response.status == 200:
                        break
            except Exception:
                pass

            time.sleep(0.2)

        outboxes[peer].task_done()


def start_snapshot(snapshot_id):
    snapshots[snapshot_id] = {
        "balance": balance,
        "closed": set(),
        "in_flight": {node: [] for node in peer_map}
    }

    for peer in PEERS:
        outboxes[peer].put({
            "endpoint": "marker",
            "id": snapshot_id,
            "from": NODE_ID
        })


def clock_before(a, b):
    nodes = set(a) | set(b)

    return (
        all(a.get(n, 0) <= b.get(n, 0) for n in nodes)
        and any(a.get(n, 0) < b.get(n, 0) for n in nodes)
    )


def merge_version(key, version):
    versions = kv_store.get(key, [])
    vc = version["vc"]

    kv_counters[key] = max(
        kv_counters.get(key, 0),
        vc.get(NODE_ID, 0)
    )

    for existing in versions:
        if existing["vc"] == vc:
            return

        if clock_before(vc, existing["vc"]):
            return

    versions = [
        existing for existing in versions
        if not clock_before(existing["vc"], vc)
    ]

    versions.append(version)
    kv_store[key] = versions


def deliver_pending():
    global lamport

    while True:
        progress = False

        for message_id, packet in list(pending_messages.items()):
            message = packet["message"]
            seen = message["seen"]

            ready = all(
                delivered_counts.get(node, 0) >= count
                for node, count in seen.items()
            )

            if not ready:
                continue

            lamport = max(lamport, message["lamport"]) + 1

            for node, counter in message["vc"].items():
                vector_clock[node] = max(
                    vector_clock.get(node, 0), counter
                )

            vector_clock[NODE_ID] = vector_clock.get(NODE_ID, 0) + 1

            messages.append(message)
            received_ids.add(message_id)

            sender = message["from"]
            delivered_counts[sender] = delivered_counts.get(sender, 0) + 1

            del pending_messages[message_id]
            progress = True

        if not progress:
            break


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
                result = balance

            return self.reply(200, {"balance": result})

        if self.path.startswith("/snapshot/"):
            snapshot_id = self.path.split("/", 2)[2]

            with lock:
                snapshot = snapshots.get(snapshot_id)

                if snapshot is None:
                    result = None
                else:
                    result = {
                        "done": len(snapshot["closed"]) == len(PEERS),
                        "balance": snapshot["balance"],
                        "in_flight": {
                            node: list(amounts)
                            for node, amounts in snapshot["in_flight"].items()
                        }
                    }

            if result is None:
                return self.reply(404, {"error": "unknown snapshot"})

            return self.reply(200, result)

        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                result = list(messages)
            return self.reply(200, {"messages": result})

        if self.path.startswith("/kv/"):
            key = unquote(self.path[4:])

            with lock:
                versions = list(kv_store.get(key, []))

            return self.reply(200, {"versions": versions})

        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global lamport, balance

        if self.path == "/say":
            data = self.body()

            with lock:
                lamport += 1
                vector_clock[NODE_ID] = vector_clock.get(NODE_ID, 0) + 1

                message = {
                    "text": data["text"],
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": dict(vector_clock),
                    "seen": dict(delivered_counts)
                }

                message_id = f"{NODE_ID}:{lamport}"

                messages.append(message)
                received_ids.add(message_id)
                delivered_counts[NODE_ID] = delivered_counts.get(NODE_ID, 0) + 1

                packet = {
                    "id": message_id,
                    "message": message
                }

                for peer in PEERS:
                    outboxes[peer].put(packet)

                deliver_pending()

            return self.reply(200, {"ok": True})

        if self.path == "/transfer":
            data = self.body()
            target = data["to"]
            amount = data["amount"]

            if target not in peer_map or amount <= 0:
                return self.reply(400, {"error": "invalid transfer"})

            with lock:
                balance -= amount

                outboxes[peer_map[target]].put({
                    "endpoint": "receive_transfer",
                    "id": uuid.uuid4().hex,
                    "from": NODE_ID,
                    "amount": amount
                })

            return self.reply(200, {"ok": True})

        if self.path == "/receive_transfer":
            packet = self.body()

            with lock:
                if packet["id"] not in transfer_ids:
                    transfer_ids.add(packet["id"])
                    sender = packet["from"]
                    amount = packet["amount"]

                    for snapshot in snapshots.values():
                        if sender not in snapshot["closed"]:
                            snapshot["in_flight"][sender].append(amount)

                    balance += amount

            return self.reply(200, {"ok": True})

        if self.path == "/snapshot":
            snapshot_id = uuid.uuid4().hex

            with lock:
                start_snapshot(snapshot_id)

            return self.reply(200, {"id": snapshot_id})

        if self.path == "/marker":
            packet = self.body()
            snapshot_id = packet["id"]

            with lock:
                if snapshot_id not in snapshots:
                    start_snapshot(snapshot_id)

                snapshots[snapshot_id]["closed"].add(packet["from"])

            return self.reply(200, {"ok": True})

        if self.path == "/replicate":
            packet = self.body()

            with lock:
                merge_version(packet["key"], packet["version"])

            return self.reply(200, {"ok": True})

        if self.path == "/receive":
            packet = self.body()

            with lock:
                message_id = packet["id"]

                if message_id not in received_ids:
                    pending_messages[message_id] = packet
                    deliver_pending()

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            key = unquote(self.path[4:])
            data = self.body()

            with lock:
                vc = {
                    node: count
                    for node, count in data.get("context", {}).items()
                    if count > 0
                }

                counter = max(
                    kv_counters.get(key, 0),
                    vc.get(NODE_ID, 0)
                ) + 1

                kv_counters[key] = counter
                vc[NODE_ID] = counter

                version = {
                    "value": data["value"],
                    "vc": vc
                }

                merge_version(key, version)

                packet = {
                    "endpoint": "replicate",
                    "key": key,
                    "version": version
                }

                for peer in PEERS:
                    outboxes[peer].put(packet)

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


for peer in PEERS:
    threading.Thread(
        target=send_worker,
        args=(peer,),
        daemon=True
    ).start()

ThreadingHTTPServer(
    ("0.0.0.0", 8000), Handler
).serve_forever()
