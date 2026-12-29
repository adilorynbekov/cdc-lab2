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
delivered_counts = {}
pending = {}

store = {}
write_counters = {}

lock = threading.Lock()


def send_to_peer(peer, message, endpoint="/receive"):
    while True:
        try:
            data = json.dumps(message).encode()
            request = urllib.request.Request(
                f"http://{peer}{endpoint}",
                data=data,
                headers={"Content-Type": "application/json"},
                method="POST"
            )
            with urllib.request.urlopen(request, timeout=2) as response:
                if response.status == 200:
                    return
        except Exception:
            time.sleep(0.5)


def broadcast(message, endpoint="/receive"):
    for peer in PEERS:
        threading.Thread(
            target=send_to_peer,
            args=(peer, message, endpoint),
            daemon=True
        ).start()


def can_deliver(message):
    return all(
        delivered_counts.get(node, 0) >= count
        for node, count in message["seen"].items()
    )


def add_to_log(message):
    messages.append(message)
    seen.add(message["id"])

    sender = message["from"]
    delivered_counts[sender] = delivered_counts.get(sender, 0) + 1


def deliver_message(message):
    global lamport

    lamport = max(lamport, message["lamport"]) + 1

    for node, counter in message["vc"].items():
        vc[node] = max(vc.get(node, 0), counter)

    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1

    add_to_log(message)


def process_pending():
    while True:
        progress = False

        for message_id, message in list(pending.items()):
            if can_deliver(message):
                del pending[message_id]
                deliver_message(message)
                progress = True

        if not progress:
            break


def clock_before(x, y):
    nodes = set(x) | set(y)

    less_or_equal = all(
        x.get(node, 0) <= y.get(node, 0)
        for node in nodes
    )

    strictly_less = any(
        x.get(node, 0) < y.get(node, 0)
        for node in nodes
    )

    return less_or_equal and strictly_less


def clock_equal(x, y):
    nodes = set(x) | set(y)

    return all(
        x.get(node, 0) == y.get(node, 0)
        for node in nodes
    )


def merge_version(key, version):
    versions = store.get(key, [])
    new_clock = version["vc"]

    write_counters[key] = max(
        write_counters.get(key, 0),
        new_clock.get(NODE_ID, 0)
    )

    for existing in versions:
        old_clock = existing["vc"]

        if clock_equal(new_clock, old_clock):
            return

        if clock_before(new_clock, old_clock):
            return

    remaining = [
        existing
        for existing in versions
        if not clock_before(existing["vc"], new_clock)
    ]

    remaining.append(version)
    store[key] = remaining


def create_version(key, value, context):
    new_clock = dict(context)

    counter = max(
        write_counters.get(key, 0),
        new_clock.get(NODE_ID, 0)
    ) + 1

    write_counters[key] = counter
    new_clock[NODE_ID] = counter

    return {
        "value": value,
        "vc": new_clock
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
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                result = list(messages)

            return self.reply(200, {"messages": result})

        if self.path.startswith("/kv/"):
            key = self.path[len("/kv/"):]

            with lock:
                versions = list(store.get(key, []))

            return self.reply(200, {"versions": versions})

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
                    "vc": dict(vc),
                    "seen": dict(delivered_counts)
                }

                add_to_log(message)
                process_pending()

            broadcast(message)
            return self.reply(200, message)

        if self.path == "/receive":
            message = self.body()

            with lock:
                message_id = message["id"]

                if message_id not in seen and message_id not in pending:
                    if can_deliver(message):
                        deliver_message(message)
                        process_pending()
                    else:
                        pending[message_id] = message

            return self.reply(200, {"ok": True})

        if self.path == "/replicate":
            body = self.body()

            with lock:
                merge_version(body["key"], body["version"])

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            key = self.path[len("/kv/"):]
            body = self.body()

            with lock:
                version = create_version(
                    key,
                    body["value"],
                    body.get("context", {})
                )

                merge_version(key, version)

            broadcast(
                {
                    "key": key,
                    "version": version
                },
                "/replicate"
            )

            return self.reply(200, version)

        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(
    ("0.0.0.0", 8000), Handler
).serve_forever()
