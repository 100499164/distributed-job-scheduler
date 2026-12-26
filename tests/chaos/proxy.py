"""HTTP proxy that misbehaves like a network: slow, partitioned, losing or repeating messages."""

import http.client
import threading
import time
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from random import Random


class Link:
    """The network between one process and its servers. Every proxied port shares its condition."""

    def __init__(self, seed):
        self.random = Random(seed)
        self.condition = None
        self.connected = threading.Event()
        self.connected.set()
        self.counts = Counter()
        self.servers = []

    def serve(self, upstream_port):
        """Open a port that forwards to the given one, and return its URL."""
        server = Server(("127.0.0.1", 0), Handler)
        server.link, server.upstream_port = self, upstream_port
        self.servers.append(server)
        threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True).start()
        return f"http://127.0.0.1:{server.server_port}"

    def disturb(self, condition):
        self.condition = condition
        if condition == "partition":
            self.connected.clear()

    def heal(self):
        self.condition = None
        self.connected.set()

    def close(self):
        self.heal()
        for server in self.servers:
            server.shutdown()
            server.server_close()


class Server(ThreadingHTTPServer):
    daemon_threads = True
    block_on_close = False
    request_queue_size = 128

    def handle_error(self, request, client_address):
        pass  # Clients that give up on a request are part of the test.


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def relay(self):
        link = self.server.link
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))

        # Held rather than refused: when the partition heals, requests arrive long after their sender
        # gave up on them, like packets stuck in a real network.
        if not link.connected.is_set():
            link.counts["held"] += 1
            link.connected.wait()

        condition = link.condition if link.random.random() < 0.5 else None

        if condition == "delay_requests":
            link.counts["delayed"] += 1
            time.sleep(link.random.uniform(0.05, 1.5))

        try:
            response = self.forward(body)
            if condition == "duplicate_requests":
                link.counts["duplicated"] += 1
                response = link.random.choice([response, self.forward(body)])
        except (OSError, http.client.HTTPException):
            return  # Closing without a response is what a crashed server looks like.

        if condition == "drop_responses":
            link.counts["lost_responses"] += 1
            return

        status, content = response
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    do_GET = do_POST = relay

    def forward(self, body):
        connection = http.client.HTTPConnection("127.0.0.1", self.server.upstream_port, timeout=15)
        try:
            headers = {
                name: self.headers[name] for name in ("Content-Type", "Idempotency-Key") if self.headers[name]
            }
            connection.request(self.command, self.path, body or None, headers)
            response = connection.getresponse()
            status, content = response.status, response.read()
        finally:
            connection.close()

        self.server.link.counts[f"http_{status}"] += 1
        if status == 409 and self.path.endswith("/completion"):
            self.server.link.counts["rejected_results"] += 1
        return status, content
