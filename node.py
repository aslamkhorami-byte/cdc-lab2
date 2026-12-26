import json
import os
import time
import threading
import queue
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lamport = 0
vector_clock = {}
messages = []
received_ids = set()
delivered_counts = {}
pending_messages = {}
lock = threading.Lock()

outboxes = {peer: queue.Queue() for peer in PEERS}


def send_worker(peer):
    while True:
        message = outboxes[peer].get()

        while True:
            try:
                request = urllib.request.Request(
                    f"http://{peer}/receive",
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
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                result = list(messages)
            return self.reply(200, {"messages": result})

        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global lamport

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
