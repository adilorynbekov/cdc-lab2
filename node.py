import json
import os
import time
import uuid
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lamport = 0
vc = {NODE_ID: 0}
messages = []
seen = set()
lock = threading.Lock()


def send_to_peer(peer, message):
    while True:
        try:
            data = json.dumps(message).encode()
            request = urllib.request.Request(
                f"http://{peer}/receive",
                data=data,
                headers={"Content-Type": "application/json"},
                method="POST"
            )
            with urllib.request.urlopen(request, timeout=2) as response:
                if response.status == 200:
                    return
        except Exception:
            time.sleep(0.5)


def broadcast(message):
    for peer in PEERS:
        threading.Thread(
            target=send_to_peer,
            args=(peer, message),
            daemon=True
        ).start()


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
            body = self.body()

            with lock:
                lamport += 1
                vc[NODE_ID] = vc.get(NODE_ID, 0) + 1

                message = {
                    "id": str(uuid.uuid4()),
                    "text": body["text"],
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": dict(vc)
                }

                seen.add(message["id"])
                messages.append(message)

            broadcast(message)
            return self.reply(200, message)

        if self.path == "/receive":
            message = self.body()

            with lock:
                if message["id"] not in seen:
                    lamport = max(lamport, message["lamport"]) + 1

                    for node, counter in message["vc"].items():
                        vc[node] = max(vc.get(node, 0), counter)

                    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1

                    seen.add(message["id"])
                    messages.append(message)

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(
    ("0.0.0.0", 8000), Handler
).serve_forever()
