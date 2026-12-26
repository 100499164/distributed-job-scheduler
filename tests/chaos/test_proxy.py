import json
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from tests.chaos.proxy import Link
from tools.client import call


class Always:
    """Stands in for the link's random numbers so that every request is disturbed."""

    random = staticmethod(lambda: 0)
    uniform = staticmethod(lambda low, high: 0.3)
    choice = staticmethod(lambda options: options[0])


@pytest.fixture
def network():
    received = []

    class Upstream(BaseHTTPRequestHandler):
        def do_POST(self):
            received.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps(len(received)).encode())

        def log_message(self, format, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Upstream)
    threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True).start()
    link = Link(1)
    link.random = Always()
    yield link, link.serve(server.server_port), received
    link.close()
    server.shutdown()
    server.server_close()


def test_healthy_link_relays_requests(network):
    _, url, received = network
    assert call(url, "/", {"n": 1}) == 1
    assert received == [{"n": 1}]


def test_lost_response_was_processed(network):
    link, url, received = network
    link.disturb("drop_responses")
    with pytest.raises(OSError):
        call(url, "/", {"n": 1})
    assert received == [{"n": 1}]


def test_duplicate_arrives_twice(network):
    link, url, received = network
    link.disturb("duplicate_requests")
    assert call(url, "/", {"n": 1}) == 1
    assert received == [{"n": 1}, {"n": 1}]


def test_partition_delivers_abandoned_requests_when_it_heals(network):
    link, url, received = network
    link.disturb("partition")
    with pytest.raises(OSError):
        call(url, "/", {"n": 1}, timeout=0.2)
    assert received == []

    link.heal()
    deadline = time.monotonic() + 5
    while not received and time.monotonic() < deadline:
        time.sleep(0.01)
    assert received == [{"n": 1}]
