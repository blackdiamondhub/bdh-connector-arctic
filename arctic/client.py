"""Read-only transport to an Arctic Controller.

Two ways in, both read-only by construction:

- :class:`EventStream`: the integration WebSocket ``wss://host:8443/api/v1/events``.
  TLS with the controller's self-signed certificate pinned by SHA-256: the
  pin is checked *before* the Bearer token is sent. The stream is only ever
  read (the client answers the controller's pings; it sends no messages).
- :func:`rest_get`: ``GET`` on an allowlist of read endpoints with the
  X-API-Key, for the event log and the history backfill.

Nothing here can reach a control endpoint (``/api/v1/control/*``, pairing,
OTA, settings): the only HTTP method is GET, and every path is checked
against :data:`READ_PATHS` first. The integration token can control the unit
(design §5.4), so this module is the code-review gate of design §5.2.
"""
import hashlib
import hmac
import http.client
import json
import socket
import ssl
from urllib.parse import urlencode, urlsplit

EVENTS_PATH = "/api/v1/events"

#: The only REST paths the connector may request (all GET).
READ_PATHS = frozenset({
    "/api/health",
    "/api/info",
    "/api/events",
    "/api/heatpump/temperature-history",
})

CONNECT_TIMEOUT = 10.0
RECV_TIMEOUT = 75.0  # the controller sends a full snapshot at least every 30 s
REST_TIMEOUT = 15.0
MAX_BODY = 4 * 1024 * 1024


class PinMismatch(Exception):
    """The controller's certificate isn't the pinned one: nothing was sent."""


class Rejected(Exception):
    """The controller refused the credential (HTTP 401/403)."""

    def __init__(self, status):
        super().__init__(f"HTTP {status}")
        self.status = status


class Busy(Exception):
    """The controller has no free integration slot (HTTP 503: three clients already)."""


class NotAllowed(Exception):
    """A request outside the read-only allowlist (a bug; never sent)."""


def _insecure_context():
    # Self-signed certificate: verified by the SHA-256 pin instead of a CA.
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    return ctx


def fingerprint(der):
    return hashlib.sha256(der).hexdigest()


def pinned_socket(host, port, pin, timeout=CONNECT_TIMEOUT):
    """A TLS socket to ``host:port`` whose certificate matches ``pin`` (hex SHA-256)."""
    if not pin:
        raise PinMismatch("no certificate fingerprint configured")
    raw = socket.create_connection((host, port), timeout=timeout)
    try:
        tls = _insecure_context().wrap_socket(raw, server_hostname=host)
        got = fingerprint(tls.getpeercert(binary_form=True) or b"")
        if not hmac.compare_digest(got, pin):
            tls.close()
            raise PinMismatch("certificate fingerprint mismatch")
        return tls
    except BaseException:
        raw.close()
        raise


class EventStream:
    """One read-only connection to ``/api/v1/events``: iterate decoded JSON messages."""

    def __init__(self, host, port, pin, token):
        self.host, self.port, self.pin, self._token = host, port, pin, token
        self._ws = None

    def __repr__(self):
        return f"EventStream({self.host}:{self.port})"

    def connect(self):
        import websocket  # websocket-client, in the SDK's runtime base

        if not self._token:
            raise Rejected(401)
        sock = pinned_socket(self.host, self.port, self.pin)
        ws = websocket.WebSocket(enable_multithread=True)
        try:
            ws.connect(f"wss://{self.host}:{self.port}{EVENTS_PATH}", socket=sock,
                       header=[f"Authorization: Bearer {self._token}"], timeout=CONNECT_TIMEOUT,
                       suppress_origin=True)
        except websocket.WebSocketBadStatusException as exc:
            sock.close()
            status = getattr(exc, "status_code", 0)
            if status in (401, 403):
                raise Rejected(status) from None
            if status == 503:
                raise Busy() from None
            raise ConnectionError(f"WebSocket upgrade refused: HTTP {status}") from None
        except BaseException:
            sock.close()
            raise
        ws.settimeout(RECV_TIMEOUT)
        self._ws = ws
        return self

    def recv(self):
        """The next JSON message (dict). Pings are answered inside; ``ConnectionError`` on loss."""
        import websocket

        while True:
            ws = self._ws
            if ws is None or not ws.connected:
                raise ConnectionError("stream closed")
            try:
                data = ws.recv()
            except (websocket.WebSocketException, OSError, AttributeError) as exc:
                # AttributeError: close() from another thread tore the socket down mid-recv
                raise ConnectionError(f"stream lost: {type(exc).__name__}") from None
            if not data:
                continue
            try:
                msg = json.loads(data)
            except ValueError:
                continue
            if isinstance(msg, dict):
                return msg

    def close(self):
        ws, self._ws = self._ws, None
        if ws is not None:
            try:
                ws.close(timeout=2)
            except Exception:  # noqa: BLE001 - closing a dead socket
                pass


def check_read_path(path):
    if path not in READ_PATHS:
        raise NotAllowed(f"{path!r} is not a read endpoint")
    return path


def rest_get(base, path, api_key, params=None, timeout=REST_TIMEOUT):
    """``GET base+path`` with the X-API-Key; the decoded JSON. Only :data:`READ_PATHS`."""
    check_read_path(path)
    parts = urlsplit(base)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise NotAllowed(f"bad REST base {base!r}")
    if parts.scheme == "https":
        conn = http.client.HTTPSConnection(parts.hostname, parts.port or 443, timeout=timeout,
                                           context=_insecure_context())
    else:
        conn = http.client.HTTPConnection(parts.hostname, parts.port or 80, timeout=timeout)
    target = path + ("?" + urlencode(params) if params else "")
    headers = {"Accept": "application/json"}
    if api_key:
        headers["X-API-Key"] = api_key
    try:
        conn.request("GET", target, headers=headers)
        resp = conn.getresponse()
        body = resp.read(MAX_BODY + 1)
    finally:
        conn.close()
    if resp.status in (401, 403):
        raise Rejected(resp.status)
    if resp.status != 200:
        raise ConnectionError(f"GET {path}: HTTP {resp.status}")
    if len(body) > MAX_BODY:
        raise ConnectionError(f"GET {path}: response too large")
    return json.loads(body)
