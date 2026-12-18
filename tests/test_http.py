"""Requêtes HTTP contre un serveur local."""

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from pipeline.core.landing import http_client
from pipeline.core.landing.http_client import SourceUnavailableError, http_get


@pytest.fixture
def server(monkeypatch):
    monkeypatch.setattr(http_client, "BACKOFF_SECONDS", 0)
    calls = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            calls.append(self.path)
            if self.path.startswith("/ok"):
                body = b"a;b\n1;2\n"
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif self.path.startswith("/truncated"):
                # Corps plus court que l'en-tête Content-Length : lecture incomplète côté client.
                self.send_response(200)
                self.send_header("Content-Length", "100")
                self.end_headers()
                self.wfile.write(b"a;b")
            else:
                self.send_error(int(self.path.strip("/").split("?")[0]))

        def log_message(self, *args):
            pass

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{httpd.server_port}", calls
    httpd.shutdown()


def test_get_with_params(server):
    url, calls = server
    assert http_get(f"{url}/ok", {"select": "a,b"}, "test") == b"a;b\n1;2\n"
    assert calls == ["/ok?select=a%2Cb"]


def test_server_error_is_retried_then_readable(server):
    url, calls = server
    with pytest.raises(SourceUnavailableError, match="test injoignable : HTTP 503"):
        http_get(f"{url}/503", {}, "test")
    assert len(calls) == http_client.RETRIES


def test_client_error_is_not_retried(server):
    url, calls = server
    with pytest.raises(SourceUnavailableError, match="HTTP 404"):
        http_get(f"{url}/404", {}, "test")
    assert len(calls) == 1


def test_truncated_response_is_retried(server):
    url, calls = server
    with pytest.raises(SourceUnavailableError, match="test injoignable"):
        http_get(f"{url}/truncated", {}, "test")
    assert len(calls) == http_client.RETRIES
