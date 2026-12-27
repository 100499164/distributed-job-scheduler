import socket
from threading import Thread

import pytest

from scheduler.worker.runtime import Client


@pytest.fixture
def serve():
    """Start servers that send some bytes to every request and close the connection."""
    listeners = []

    def start(answer):
        listener = socket.create_server(("127.0.0.1", 0))
        listeners.append(listener)

        def answers():
            while True:
                try:
                    connection, _ = listener.accept()
                except OSError:
                    return
                with connection:
                    connection.recv(65536)
                    connection.sendall(answer)

        Thread(target=answers, daemon=True).start()
        return f"http://127.0.0.1:{listener.getsockname()[1]}"

    yield start
    for listener in listeners:
        listener.close()


@pytest.mark.parametrize(
    "cut_off",
    [
        b"",
        b"HTT",
        b"HTTP/1.1 200 OK\r\nContent-Length: 20\r\n\r\n",
        b'HTTP/1.1 200 OK\r\nContent-Length: 20\r\n\r\n{"status":',
        b"HTTP/1.1 409 Conflict\r\nContent-Length: 20\r\n\r\n",
    ],
)
def test_answer_cut_off_by_a_dying_scheduler_is_asked_again_to_another(serve, cut_off):
    healthy = serve(b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\n" + b'{"ok":true}')
    client = Client(f"{serve(cut_off)},{healthy}")

    assert client.post("/any", {}) == {"ok": True}
    assert client.base_url == healthy


def test_answer_cut_off_by_the_only_scheduler_is_a_connection_error(serve):
    # The worker loop and its heartbeats retry these; anything else would end their threads.
    with pytest.raises(ConnectionError):
        Client(serve(b"HTTP/1.1 200 OK\r\nContent-Length: 20\r\n\r\n")).post("/any", {})
