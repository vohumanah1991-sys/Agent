"""Per-request OpenAI wire client reuse across sequential LLM calls.

Building a fresh ``openai.OpenAI`` client per LLM call costs ~19-35ms (new
httpx pool, TCP+TLS handshake), so ``_create_request_openai_client`` caches
ONE reusable wire client on the agent, keyed by the effective client kwargs:

- identical kwargs → same client object handed back (the reuse win);
- kwargs change (credential rotation, provider failover) → evict + rebuild;
- cross-thread abort (#29507) poisons the slot → the owner-thread close does
  a real close and the next create rebuilds;
- non-reuse close reasons (error cleanups, stale/interrupt kills, retry
  cleanups) discard — only a request that produced a response reports a
  reuse reason (request_complete / stream_request_complete);
- vision-header copilot variant is a distinct kwargs key;
- teardown (release_clients / close) really closes the cached client, or
  detaches it to the in-flight worker's own close when checked out (#29507);
- MoA facade and Mock passthroughs never enter the cache.
"""

import ipaddress
import socket
import ssl
import threading
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import httpx
import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID
from openai import OpenAI

from agent.agent_runtime_helpers import (
    _count_dead_pool_sockets,
    _idle_pool_socket_is_unusable,
    _iter_pool_sockets,
)
from run_agent import AIAgent


class _StubClient:
    """Minimal non-Mock client: _is_openai_client_closed reads ``is_closed``."""

    def __init__(self):
        self.is_closed = False

    def close(self):
        self.is_closed = True


class _PoolSocket:
    """Minimal socket probe target for the cached request-client pool."""

    def __init__(self, *, dead=False):
        self.dead = dead
        self.blocking = True
        self.recv_calls = 0

    def setblocking(self, value):
        self.blocking = value

    def recv(self, *_args):
        self.recv_calls += 1
        if self.dead:
            return b""
        raise BlockingIOError


class _LoopbackTLSServer:
    """One-request-per-connection TLS server with explicit peer-idle close."""

    _BODY = b'{"object":"list","data":[]}'

    def __init__(self, tmp_path):
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
        certificate = (
            x509
            .CertificateBuilder()
            .subject_name(subject)
            .issuer_name(subject)
            .public_key(key.public_key())
            .serial_number(1)
            .not_valid_before(datetime(2020, 1, 1, tzinfo=timezone.utc))
            .not_valid_after(datetime(2099, 1, 1, tzinfo=timezone.utc))
            .add_extension(
                x509.SubjectAlternativeName([
                    x509.DNSName("localhost"),
                    x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
                ]),
                critical=False,
            )
            .sign(key, hashes.SHA256())
        )
        cert_path = tmp_path / "loopback-cert.pem"
        key_path = tmp_path / "loopback-key.pem"
        cert_path.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
        key_path.write_bytes(
            key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            )
        )

        self._context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self._context.load_cert_chain(cert_path, key_path)
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen()
        self._listener.settimeout(0.1)
        self.address = self._listener.getsockname()

        self._condition = threading.Condition()
        self._stop = threading.Event()
        self._close_peer = threading.Event()
        self._connections = 0
        self._responses = 0
        self._closed = 0
        self._errors = []
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    @property
    def url(self):
        return f"https://{self.address[0]}:{self.address[1]}"

    @property
    def connection_count(self):
        with self._condition:
            return self._connections

    def _run(self):
        while not self._stop.is_set():
            try:
                raw_socket, _ = self._listener.accept()
            except TimeoutError:
                continue
            except OSError:
                if self._stop.is_set():
                    return
                raise

            tls_socket = None
            connection_counted = False
            try:
                tls_socket = self._context.wrap_socket(raw_socket, server_side=True)
                tls_socket.settimeout(5)
                with self._condition:
                    self._connections += 1
                    connection_counted = True
                    self._condition.notify_all()

                request = b""
                while b"\r\n\r\n" not in request:
                    chunk = tls_socket.recv(4096)
                    if not chunk:
                        break
                    request += chunk
                if not request:
                    continue

                tls_socket.sendall(
                    b"HTTP/1.1 200 OK\r\n"
                    b"Content-Type: application/json\r\n"
                    + f"Content-Length: {len(self._BODY)}\r\n".encode()
                    + b"Connection: keep-alive\r\n\r\n"
                    + self._BODY
                )
                with self._condition:
                    self._responses += 1
                    self._condition.notify_all()

                while not self._stop.is_set() and not self._close_peer.wait(0.05):
                    pass
                self._close_peer.clear()
            except (ConnectionError, OSError, ssl.SSLError) as exc:
                if not self._stop.is_set():
                    self._errors.append(exc)
            finally:
                if tls_socket is not None:
                    try:
                        tls_socket.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    tls_socket.close()
                else:
                    raw_socket.close()
                if connection_counted:
                    with self._condition:
                        self._closed += 1
                        self._condition.notify_all()

    def close_idle_peer(self):
        with self._condition:
            assert self._condition.wait_for(
                lambda: self._responses > self._closed, timeout=5
            ), "TLS server did not finish its response"
            expected_closed = self._closed + 1
            self._close_peer.set()
            assert self._condition.wait_for(
                lambda: self._closed >= expected_closed, timeout=5
            ), "TLS server did not close its idle peer"

    def close(self):
        self._stop.set()
        self._close_peer.set()
        self._listener.close()
        self._thread.join(timeout=5)
        assert not self._thread.is_alive(), "TLS server thread did not stop"
        assert not self._errors, f"TLS server failed: {self._errors!r}"

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.close()


def _read_http_response(sock):
    response = b""
    while b"\r\n\r\n" not in response:
        response += sock.recv(4096)
    headers, body = response.split(b"\r\n\r\n", 1)
    content_length = next(
        int(line.split(b":", 1)[1])
        for line in headers.split(b"\r\n")
        if line.lower().startswith(b"content-length:")
    )
    while len(body) < content_length:
        body += sock.recv(4096)
    return headers, body


def _client_for_pool_socket(pool_socket):
    client = _StubClient()
    stream = SimpleNamespace(_sock=pool_socket)
    connection = SimpleNamespace(_network_stream=stream)
    pool_entry = SimpleNamespace(_connection=connection)
    pool = SimpleNamespace(_connections=[pool_entry])
    setattr(
        client,
        "_client",
        SimpleNamespace(
            _transport=SimpleNamespace(_pool=pool),
            is_closed=False,
        ),
    )
    setattr(client, "_pool_socket", pool_socket)
    return client


def _client_with_pool_socket(*, dead=False):
    return _client_for_pool_socket(_PoolSocket(dead=dead))


def _set_cached_request_client(agent, client, *, in_use=False):
    request_kwargs = dict(agent._client_kwargs)
    request_kwargs["max_retries"] = 0
    agent._request_client_cache = {
        "client": client,
        "kwargs": request_kwargs,
        "poisoned": False,
        "in_use": in_use,
    }


def _make_agent(
    provider="openai", base_url="https://api.openai.com/v1", model="gpt-5.4"
):
    with patch("run_agent.OpenAI") as mock_openai:
        mock_openai.return_value = MagicMock()
        agent = AIAgent(
            api_key="sk-test",
            base_url=base_url,
            provider=provider,
            model=model,
            quiet_mode=True,
            skip_context_files=True,
            skip_memory=True,
        )
    # Non-Mock shared client so the Mock passthrough branch doesn't trigger.
    agent.client = _StubClient()
    return agent


class _Harness:
    """Patch the wire-client build/close/socket seams and record calls."""

    def __init__(self, agent):
        self.agent = agent
        self.built = []  # (kwargs_copy, reason)
        self.closed = []  # (client, reason)
        self._patchers = []

    def __enter__(self):
        def _fake_create(kwargs, *, reason, shared):
            # Only record per-request wire clients; teardown tests can also
            # trigger a shared-client rebuild via _ensure_primary_openai_client.
            if not shared:
                self.built.append((dict(kwargs), reason))
            return _StubClient()

        def _fake_close(client, *, reason, shared):
            self.closed.append((client, reason))

        self._patchers = [
            patch.object(self.agent, "_create_openai_client", side_effect=_fake_create),
            patch.object(self.agent, "_close_openai_client", side_effect=_fake_close),
            patch.object(self.agent, "_force_close_tcp_sockets", return_value=0),
        ]
        for p in self._patchers:
            p.start()
        return self

    def __exit__(self, *exc):
        for p in self._patchers:
            p.stop()

    def closed_clients(self):
        return [client for client, _reason in self.closed]


def test_reuse_on_identical_kwargs_same_object():
    agent = _make_agent()
    with _Harness(agent) as h:
        a = agent._create_request_openai_client(reason="chat_completion_request")
        # The agent's outer loop owns retries — the SDK loop must stay off.
        assert h.built[-1][0]["max_retries"] == 0
        agent._close_request_openai_client(a, reason="request_complete")
        assert h.closed == []  # kept for reuse, not really closed

        b = agent._create_request_openai_client(reason="chat_completion_request")
        assert b is a
        assert len(h.built) == 1


def test_rebuild_on_client_kwargs_change():
    agent = _make_agent()
    with _Harness(agent) as h:
        a = agent._create_request_openai_client(reason="r")
        agent._close_request_openai_client(a, reason="request_complete")

        # Credential rotation / provider failover mutate _client_kwargs.
        agent._client_kwargs["api_key"] = "sk-rotated"
        b = agent._create_request_openai_client(reason="r")
        assert b is not a
        # The stale cached client was really closed on eviction.
        assert a in h.closed_clients()
        assert h.built[-1][0]["api_key"] == "sk-rotated"

        # And the rotated client is itself reusable.
        agent._close_request_openai_client(b, reason="request_complete")
        c = agent._create_request_openai_client(reason="r")
        assert c is b


def test_pre_turn_cleanup_rebuilds_dead_primary_client():
    agent = _make_agent()
    agent.client = _client_with_pool_socket(dead=True)

    with patch.object(
        agent, "_replace_primary_openai_client", return_value=True
    ) as replace_primary:
        cleaned = agent._cleanup_dead_connections()

    assert cleaned is True
    replace_primary.assert_called_once_with(reason="dead_connection_cleanup")


def test_request_creation_evicts_dead_idle_cached_client_before_reuse():
    agent = _make_agent()
    cached = _client_with_pool_socket(dead=True)
    _set_cached_request_client(agent, cached)

    with _Harness(agent) as h:
        replacement = agent._create_request_openai_client(reason="next_request")

    assert replacement is not cached
    assert (cached, "reuse_evict:next_request") in h.closed
    assert len(h.built) == 1


@pytest.mark.parametrize("eviction_path", ["pre_reuse", "pre_turn"])
def test_real_tls_pool_evicts_closed_idle_peer_and_opens_fresh_connection(
    tmp_path, eviction_path
):
    """Exercise OpenAI -> production httpx/httpcore pool -> loopback TLS."""
    with _LoopbackTLSServer(tmp_path) as server:
        agent = _make_agent()
        agent.base_url = f"{server.url}/v1"
        agent._client_kwargs["base_url"] = agent.base_url
        agent._client_kwargs["ssl_verify"] = False
        cached = None
        replacement = None
        try:
            cached = agent._create_request_openai_client(reason="first_request")
            assert isinstance(cached, OpenAI)
            # An SDK-default client is SyncHttpxClientWrapper. Exact httpx.Client
            # proves create_openai_client injected _build_keepalive_http_client.
            assert type(cached._client) is httpx.Client
            assert list(cached.models.list().data) == []
            agent._close_request_openai_client(cached, reason="request_complete")

            pooled_sockets = list(_iter_pool_sockets(cached))
            assert len(pooled_sockets) == 1
            assert isinstance(pooled_sockets[0], ssl.SSLSocket)
            assert _count_dead_pool_sockets(cached) == 0

            server.close_idle_peer()
            assert _count_dead_pool_sockets(cached) == 1

            if eviction_path == "pre_turn":
                assert agent._cleanup_dead_connections() is True
                assert agent._request_client_cache["client"] is None

            replacement = agent._create_request_openai_client(reason="next_request")
            assert replacement is not cached
            assert cached.is_closed()
            assert list(replacement.models.list().data) == []
            assert server.connection_count == 2
        finally:
            if replacement is not None:
                agent._close_request_openai_client(
                    replacement, reason="request_complete"
                )
            agent._close_cached_request_openai_client(reason="test_teardown")


def test_dead_socket_probe_handles_tls_wrapped_connections():
    raw_socket, peer_socket = socket.socketpair()
    context = ssl.create_default_context()
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    tls_socket = context.wrap_socket(
        raw_socket,
        server_hostname="localhost",
        do_handshake_on_connect=False,
    )
    client = _client_for_pool_socket(tls_socket)

    try:
        assert AIAgent._dead_request_client_socket_count(client) == 0
        peer_socket.close()
        assert AIAgent._dead_request_client_socket_count(client) == 1
    finally:
        peer_socket.close()
        tls_socket.close()


def test_idle_socket_probe_uses_poll_for_high_posix_fds():
    sock = MagicMock()
    sock.fileno.return_value = 2048
    sock.getsockopt.return_value = 0
    poller = MagicMock()
    poller.poll.return_value = []

    with (
        patch("sys.platform", "linux"),
        patch("select.poll", return_value=poller, create=True),
        patch("select.POLLIN", 1, create=True),
        patch("select.select", side_effect=AssertionError("select must not run")),
    ):
        assert _idle_pool_socket_is_unusable(sock) is False

    poller.register.assert_called_once_with(2048, 1)


@pytest.mark.windows_only
def test_idle_socket_probe_on_native_windows_loopback_tls(tmp_path):
    """Exercise real WinSock select readiness on a connected SSLSocket."""
    with _LoopbackTLSServer(tmp_path) as server:
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        with socket.create_connection(server.address, timeout=5) as raw_socket:
            with context.wrap_socket(
                raw_socket, server_hostname="localhost"
            ) as tls_socket:
                tls_socket.sendall(
                    b"GET /v1/models HTTP/1.1\r\n"
                    b"Host: localhost\r\n"
                    b"Connection: keep-alive\r\n\r\n"
                )
                headers, body = _read_http_response(tls_socket)

                assert headers.startswith(b"HTTP/1.1 200 OK")
                assert body == _LoopbackTLSServer._BODY
                assert _idle_pool_socket_is_unusable(tls_socket) is False

                server.close_idle_peer()
                assert _idle_pool_socket_is_unusable(tls_socket) is True


def test_pre_turn_cleanup_evicts_dead_idle_cached_request_client():
    agent = _make_agent()
    cached = _client_with_pool_socket(dead=True)
    _set_cached_request_client(agent, cached)

    with (
        _Harness(agent) as h,
        patch.object(agent, "_replace_primary_openai_client") as replace_primary,
    ):
        cleaned = agent._cleanup_dead_connections()
        replacement = agent._create_request_openai_client(reason="next_request")

    assert cleaned is True
    assert (cached, "dead_connection_cleanup") in h.closed
    assert replacement is not cached
    assert len(h.built) == 1
    replace_primary.assert_not_called()


def test_pre_turn_cleanup_keeps_healthy_idle_cached_request_client():
    agent = _make_agent()
    cached = _client_with_pool_socket(dead=False)
    _set_cached_request_client(agent, cached)

    with _Harness(agent) as h:
        cleaned = agent._cleanup_dead_connections()
        reused = agent._create_request_openai_client(reason="next_request")

    assert cleaned is False
    assert h.closed == []
    assert reused is cached
    assert h.built == []


def test_pre_turn_cleanup_does_not_close_in_flight_request_client():
    agent = _make_agent()
    cached = _client_with_pool_socket(dead=True)
    _set_cached_request_client(agent, cached, in_use=True)

    with _Harness(agent) as h:
        cleaned = agent._cleanup_dead_connections()

    assert cleaned is False
    assert h.closed == []
    assert agent._request_client_cache["client"] is cached
    assert getattr(cached, "_pool_socket").recv_calls == 0


def test_agent_close_closes_cached_request_client():
    agent = _make_agent()
    with _Harness(agent) as h:
        a = agent._create_request_openai_client(reason="r")
        agent._close_request_openai_client(a, reason="request_complete")

        agent.close()
        assert (a, "agent_close") in h.closed

        # Idempotent: a second teardown must not double-close.
        before = len(h.closed)
        agent._close_cached_request_openai_client(reason="agent_close")
        assert len(h.closed) == before


def test_moa_passthrough_unaffected():
    agent = _make_agent()
    agent.provider = "moa"
    facade = agent.client
    with _Harness(agent) as h:
        a = agent._create_request_openai_client(reason="r")
        assert a is facade
        assert h.built == []  # facade handed back, no wire client built

        # Close behaves exactly as before the cache existed.
        agent._close_request_openai_client(facade, reason="request_complete")
        assert facade in h.closed_clients()
