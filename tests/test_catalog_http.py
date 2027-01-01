"""A real `RestCatalog` against a local stub server: 5xx, a 4xx, and silence.

`test_catalog_retry.py` proves the retry logic with fakes that raise. These
tests prove the wiring underneath it: that the exception a real PyIceberg
`RestCatalog` raises on a `502` from the token endpoint is one the retry takes,
that a `401` is not, and that a server which accepts the connection and then
never answers becomes a `Timeout` after `CATALOG_HTTP_TIMEOUT_SECONDS` rather
than a run that hangs forever. Before `catalog.BoundedRestCatalog` nothing
bounded that wait, so the retries never fired.

The stub speaks just enough of the Iceberg REST protocol for the catalog's
start (OAuth2 client-credentials token, `GET /v1/config`) and the walk's
listings.
"""

import json
import threading
import time
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import pytest
import requests
from pyiceberg.exceptions import OAuthError

from iceberg_maintenance.catalog import BoundedRestCatalog
from iceberg_maintenance.maintenance import (
    CatalogPatience,
    all_namespaces,
    open_catalog,
)

HANG = "hang"
# How long the test catalog waits in silence. Short, so a hang costs the suite
# a fraction of a second; a regression that drops the timeout hangs instead
# until the stub lets go (HANG_CAP) and then fails on the elapsed time.
TIMEOUT = 0.3
HANG_CAP = 10.0

TOKEN = "/token"
CONFIG = "/catalog/v1/config"
NAMESPACES = "/catalog/v1/namespaces"


class Stub:
    """What the stub answers, per path, and what it was asked."""

    def __init__(self):
        # path -> behaviours consumed in order: a status code or HANG. An
        # empty (or absent) list answers normally.
        self.script: dict[str, list[int | str]] = {}
        self.calls: list[tuple[str, str]] = []
        self.release = threading.Event()
        self.lock = threading.Lock()

    def next(self, method: str, path: str) -> int | str | None:
        with self.lock:
            self.calls.append((method, path))
            queue = self.script.get(path)
            return queue.pop(0) if queue else None

    def count(self, path: str) -> int:
        return sum(1 for _, p in self.calls if p == path)


def _answer(path: str, query: dict[str, list[str]]) -> dict:
    if path == TOKEN:
        return {"access_token": "test-token", "token_type": "bearer"}
    if path == CONFIG:
        return {"defaults": {}, "overrides": {}}
    if path == NAMESPACES:
        return {"namespaces": [] if "parent" in query else [["ns"]]}
    raise KeyError(path)


def _handler(stub: Stub) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def _serve(self, method: str):
            url = urlparse(self.path)
            length = int(self.headers.get("Content-Length") or 0)
            if length:
                self.rfile.read(length)
            step = stub.next(method, url.path)
            if step == HANG:
                # Accepted, read, and then nothing: a half-open peer.
                stub.release.wait(HANG_CAP)
                return
            if isinstance(step, int):
                body = (
                    {"error": "invalid_client"}
                    if step in (400, 401)
                    else {"message": "Bad Gateway"}
                )
                self._send(step, body)
                return
            try:
                self._send(200, _answer(url.path, parse_qs(url.query)))
            except KeyError:
                self._send(404, {"error": {"message": "no such path", "code": 404}})

        def _send(self, status: int, body: dict):
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            self._serve("GET")

        def do_POST(self):
            self._serve("POST")

        def log_message(self, format, *args):
            pass

    return Handler


class _Server(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):
        # A released hang writes to a socket the client already closed.
        pass


@pytest.fixture
def stub() -> Iterator[tuple[Stub, str]]:
    state = Stub()
    server = _Server(("127.0.0.1", 0), _handler(state))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield state, f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        state.release.set()
        server.shutdown()
        server.server_close()


@pytest.fixture
def connect(stub, cfg):
    """`connect(attempts=...)` opens the catalog exactly as `main` does."""
    _, base = stub

    def make(attempts: int = 5):
        config = cfg(
            catalog_uri=f"{base}/catalog",
            oidc_token_url=f"{base}{TOKEN}",
            catalog_max_attempts=attempts,
            catalog_retry_backoff_seconds=15,
            catalog_http_timeout_seconds=TIMEOUT,
        )
        slept: list[float] = []
        patience = CatalogPatience(config, sleep=slept.append)
        return (lambda: open_catalog(config, patience)), patience, slept

    return make


def test_a_5xx_on_the_token_call_is_retried(stub, connect):
    state, _ = stub
    state.script[TOKEN] = [502, 503]
    open_, patience, slept = connect()

    catalog = open_()

    assert isinstance(catalog, BoundedRestCatalog)
    assert all_namespaces(catalog, patience) == [("ns",)]
    # 502, 503, then the start's two token requests (config's session, then
    # the catalog's own) and the config itself.
    assert state.count(TOKEN) == 4
    assert state.count(CONFIG) == 1
    assert slept == [15, 30]


def test_a_4xx_on_the_token_call_is_not_retried(stub, connect):
    """A rejected credential is an answer: asking again changes nothing."""
    state, _ = stub
    state.script[TOKEN] = [401]
    open_, _, slept = connect()

    with pytest.raises(OAuthError):
        open_()
    assert state.count(TOKEN) == 1
    assert slept == []


def test_a_hung_token_call_times_out_and_is_retried(stub, connect):
    state, _ = stub
    state.script[TOKEN] = [HANG]
    open_, patience, slept = connect()

    started = time.monotonic()
    catalog = open_()
    elapsed = time.monotonic() - started

    assert all_namespaces(catalog, patience) == [("ns",)]
    assert slept == [15]
    assert elapsed < HANG_CAP / 2, "the hang was waited out, not timed out"


def test_a_catalog_that_never_answers_fails_in_bounded_time(stub, connect):
    """Silence on every attempt ends the start with a Timeout, not a hang."""
    state, _ = stub
    state.script[TOKEN] = [HANG] * 10
    open_, _, slept = connect(attempts=3)

    started = time.monotonic()
    with pytest.raises(requests.exceptions.Timeout):
        open_()
    elapsed = time.monotonic() - started

    assert state.count(TOKEN) == 3
    assert slept == [15, 30]
    assert elapsed < HANG_CAP / 2, "the hang was waited out, not timed out"


def test_a_hung_read_after_the_start_is_bounded_too(stub, connect):
    """The catalog's own session carries the timeout, not only the start's."""
    state, _ = stub
    open_, patience, slept = connect()
    catalog = open_()
    state.script[NAMESPACES] = [HANG]

    started = time.monotonic()
    assert all_namespaces(catalog, patience) == [("ns",)]
    elapsed = time.monotonic() - started

    assert state.count(NAMESPACES) == 3  # the hang, its retry, the child listing
    assert slept == [15]
    assert elapsed < HANG_CAP / 2, "the hang was waited out, not timed out"


def test_the_timeout_is_read_from_its_property(stub):
    """`catalog_properties` carries the setting; the session is what uses it."""
    _, base = stub
    catalog = BoundedRestCatalog(
        "box",
        uri=f"{base}/catalog",
        credential="client:secret",
        **{
            "oauth2-server-uri": f"{base}{TOKEN}",
            "iceberg-maintenance.http-timeout-seconds": "7",
        },
    )
    adapter = catalog._session.get_adapter(f"{base}/catalog")
    assert getattr(adapter, "timeout", None) == 7.0
