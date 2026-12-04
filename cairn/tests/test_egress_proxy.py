from __future__ import annotations

import base64
import http.client
import socket
import threading
from contextlib import closing, contextmanager
from http.client import HTTPConnection, HTTPMessage, HTTPResponse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryFile
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from cairn.egress_proxy import ProxyHandler, ProxyServer, ScopeAuthorizer, proxy_credentials


def _basic(project_id: str, token: str) -> str:
    username, password = proxy_credentials(project_id, token)
    encoded = base64.b64encode(f"{username}:{password}".encode()).decode()
    return f"Basic {encoded}"


def test_scope_authorizer_enforces_project_endpoints(tmp_path: Path):
    projects = tmp_path / "projects"
    projects.mkdir()
    (projects / "proj_040.project-context.yaml").write_text(
        """project:
  project_id: proj_040
  target_summary: |-
    http://10.102.35.135/ncycx/
    https://10.102.35.134:8443/
""",
        encoding="utf-8",
    )
    authorizer = ScopeAuthorizer(tmp_path, "proxy-secret", {("vsllm.com", 443)})

    assert authorizer.allowed("proj_040", "10.102.35.135", 80)
    assert authorizer.allowed("proj_040", "10.102.35.134", 8443)
    assert not authorizer.allowed("proj_040", "10.102.35.135", 8000)
    assert not authorizer.allowed("proj_040", "127.0.0.1", 8000)
    assert not authorizer.allowed("proj_040", "host.docker.internal", 80)
    assert not authorizer.allowed("proj_040", "10.102.35.200", 80)
    assert authorizer.allowed("proj_040", "vsllm.com", 443)


def test_scope_authorizer_uses_project_scoped_credentials(tmp_path: Path):
    authorizer = ScopeAuthorizer(tmp_path, "proxy-secret", set())

    assert authorizer.authenticate(_basic("proj_040", "proxy-secret")) == "proj_040"
    assert authorizer.authenticate(_basic("proj_039", "proxy-secret")) == "proj_039"
    assert authorizer.authenticate(_basic("proj_040", "wrong-secret")) is None
    assert authorizer.authenticate(None) is None


def test_startup_scope_only_allows_model_providers(tmp_path: Path):
    authorizer = ScopeAuthorizer(tmp_path, "proxy-secret", {("vsllm.com", 443)})

    assert authorizer.allowed("__startup__", "vsllm.com", 443)
    assert not authorizer.allowed("__startup__", "10.102.35.135", 80)


class _Origin(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        self.send_response(200)
        self.send_header("Transfer-Encoding", "chunked")
        self.send_header("Trailer", "X-Origin-Note")
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(b"3\r\none\r\n3\r\ntwo\r\n")
        if self.path != "/interrupted":
            self.wfile.write(b"0\r\nX-Origin-Note: done\r\n\r\n")

    def do_POST(self):
        if "Transfer-Encoding" in self.headers:
            self.send_error(400, "expected decoded request")
            return
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


@contextmanager
def _serving(server):
    with server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


@pytest.fixture
def proxied_origin(tmp_path, monkeypatch):
    with _serving(ThreadingHTTPServer(("127.0.0.1", 0), _Origin)) as origin:
        host, port = origin.server_address
        authorizer = ScopeAuthorizer(tmp_path, "test-secret", set())
        monkeypatch.setattr(authorizer, "allowed", lambda project, h, p: (project, h, p) == ("test", host, port))
        with _serving(ProxyServer(("127.0.0.1", 0), authorizer, connect_timeout=2, read_timeout=2)) as proxy:
            with closing(HTTPConnection(*proxy.server_address, timeout=3)) as client:
                yield client, f"http://{host}:{port}/", {"Proxy-Authorization": _basic("test", "test-secret")}


def test_chunked_response_completes_downstream(proxied_origin):
    client, url, headers = proxied_origin
    client.request("GET", url, headers=headers)
    with client.getresponse() as response:
        assert response.status == 200
        assert response.read() == b"onetwo"
        assert response.chunked
        assert response.getheader("Trailer") is None


def test_interrupted_chunked_response_does_not_complete_downstream(proxied_origin):
    client, url, headers = proxied_origin
    client.request("GET", url + "interrupted", headers=headers)
    with client.getresponse() as response:
        assert response.status == 200 and response.chunked
        with pytest.raises(http.client.IncompleteRead):
            response.read()


def test_chunked_response_to_http10_is_close_delimited(proxied_origin):
    client, url, headers = proxied_origin
    with socket.create_connection((client.host, client.port), timeout=3) as sock:
        request = f"GET {url} HTTP/1.0\r\nProxy-Authorization: {headers['Proxy-Authorization']}\r\n\r\n"
        sock.sendall(request.encode("ascii"))
        with HTTPResponse(sock) as response:
            response.begin()
            assert response.status == 200
            assert response.getheader("Transfer-Encoding") is None
            assert response.getheader("Connection") == "close"
            assert response.read() == b"onetwo"


def test_chunked_post_arrives_decoded_at_origin(proxied_origin):
    client, url, headers = proxied_origin
    client.request(
        "POST", url, body=b"2;note=first\r\n\xffA\r\n3\r\n\r\nB\r\n0\r\nX-Note: done\r\n\r\n",
        headers={**headers, "Transfer-Encoding": "chunked", "Trailer": "X-Note"},
    )
    with client.getresponse() as response:
        assert response.status == 200
        assert response.read() == b"\xffA\r\nB"
    # The receiver consumed the entire trailer section, not the next request.
    client.request("GET", url, headers=headers)
    with client.getresponse() as response:
        assert response.status == 200
        assert response.read() == b"onetwo"


@pytest.mark.parametrize("size", [0, 128 * 1024 + 1], ids=["empty", "spooled"])
def test_chunked_post_forwards_actual_content_length(proxied_origin, size):
    client, url, headers = proxied_origin
    body = b"z" * size
    client.request("POST", url, body=iter([body]), headers=headers, encode_chunked=True)
    with client.getresponse() as response:
        assert response.status == 200
        assert response.read() == body


def test_content_length_post_preserves_bytes_and_same_connection_reuse(proxied_origin):
    client, url, headers = proxied_origin
    for body in (b"\xffA\r\nB", b"second body"):
        client.request("POST", url, headers=headers, body=body)
        with client.getresponse() as response:
            assert response.status == 200 and not response.chunked and not response.will_close
            assert response.getheader("Content-Length") == str(len(body))
            assert response.read() == body


@pytest.mark.parametrize("delta", [-1, 0, 1], ids=["under-ceiling", "exact-ceiling", "over-ceiling"])
def test_chunked_post_enforces_total_decoded_ceiling(monkeypatch, tmp_path, delta):
    size = 64 * 1024 * 1024 + delta
    block = b"z" * (64 * 1024)
    blocks, tail = divmod(size, len(block))
    encoded_block = b"%x\r\n" % len(block) + block + b"\r\n"
    handler = ProxyHandler.__new__(ProxyHandler)
    handler.command = "POST"
    handler.path = "http://fixture.invalid/"
    handler.request_version = "HTTP/1.1"
    handler.requestline = f"POST {handler.path} HTTP/1.1"
    handler.client_address = ("127.0.0.1", 0)
    handler.close_connection = False
    handler.headers = HTTPMessage()
    handler.headers["Transfer-Encoding"] = "chunked"
    handler.wfile = BytesIO()
    handler.server = SimpleNamespace(read_timeout=1)
    monkeypatch.setattr(handler, "_authorize", lambda *_: "test")

    def receive(method, path, body, headers):
        assert (method, path, headers["Content-Length"]) == ("POST", "/", str(size))
        assert sum(len(part) for part in iter(lambda: body.read(len(block)), b"")) == size

    upstream = Mock()
    upstream.request.side_effect = receive
    upstream.getresponse.return_value = SimpleNamespace(
        status=200, reason="OK", headers=HTTPMessage(), chunked=False, length=0,
        getheaders=lambda: [("Content-Length", "0")], read=lambda _size: b"", close=lambda: None,
    )
    connect = Mock(return_value=upstream)
    monkeypatch.setattr(http.client, "HTTPConnection", connect)

    with TemporaryFile(dir=tmp_path) as client_body:
        for _ in range(blocks):
            client_body.write(encoded_block)
        if tail:
            client_body.write(b"%x\r\n" % tail + block[:tail] + b"\r\n")
        client_body.write(b"0\r\n\r\n")
        client_body.seek(0)
        handler.rfile = client_body
        handler._forward_http()

    if delta > 0:
        connect.assert_not_called()
        assert handler.wfile.getvalue().startswith(b"HTTP/1.1 413 chunked request body exceeds ")
        assert handler.close_connection
    else:
        upstream.request.assert_called_once()
        upstream.getresponse.assert_called_once()
        assert handler.wfile.getvalue().startswith(b"HTTP/1.1 200 OK\r\n")


@pytest.mark.parametrize(("framing", "body"), [
    ({"Transfer-Encoding": "chunked", "Content-Length": "0"}, b"0\r\n\r\n"),
    ({"Transfer-Encoding": "gzip, chunked"}, b"0\r\n\r\n"),
    ({"Transfer-Encoding": "chunked"}, b"not-hex\r\n"),
    ({"Transfer-Encoding": "chunked"}, b"0\r\ninvalid-trailer\r\n\r\n"),
], ids=["conflicting-length", "unsupported-coding", "invalid-size", "invalid-trailer"])
def test_invalid_chunked_request_is_rejected(proxied_origin, framing, body):
    client, url, headers = proxied_origin
    client.request("POST", url, body=body, headers={**headers, **framing})
    with client.getresponse() as response:
        assert response.status == 400
        assert response.will_close


def test_response_stream_ignores_client_disconnect():
    class _Response:
        def read(self, _size: int) -> bytes:
            return b"response chunk"

    class _DisconnectedWriter:
        def write(self, _chunk: bytes) -> None:
            raise BrokenPipeError

    handler = ProxyHandler.__new__(ProxyHandler)
    handler.wfile = _DisconnectedWriter()

    handler._stream_response(_Response())
