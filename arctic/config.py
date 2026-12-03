"""Settings: up to :data:`SLOTS` controllers, each one appliance.

Per slot ``N`` (1-3):

- ``cN_key``: the hub appliance key it reports for (``hp1``); blank = slot unused.
- ``cN_address``: the controller's LAN address, ``host`` or ``host:port`` (port 8443).
- ``cN_fingerprint`` (secret): SHA-256 of its integration certificate, hex.
- ``cN_token`` (secret): the integration token (Bearer). Interim: Home
  Assistant's, copied from the hass-macon config entry (design §5.4).
- ``cN_api_key`` (secret, optional): the REST X-API-Key, for the event log
  and the one-time history backfill. Without it, events come from the
  WebSocket and nothing is backfilled.
- ``cN_rest_url`` (optional): the REST base URL (``http://host`` until an
  admin certificate is installed, then ``https://host``); blank = try
  ``http://host`` then ``https://host``.
"""
import re
from dataclasses import dataclass

from bdh_sdk import Setting
from bdh_sdk import secrets
from bdh_sdk.plugins import SECRET, STR
from bdh_sdk.settings import app_setting

APP_ID = "arctic"
SLOTS = 3
DEFAULT_PORT = 8443

_KEY_RE = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
_HOST_RE = re.compile(r"[A-Za-z0-9.-]{1,253}")
_FP_RE = re.compile(r"[0-9a-f]{64}")


def _slot_settings(n):
    return (
        Setting(f"c{n}_key", f"Controller {n}: appliance key", STR, "",
                help="The appliance key on this hub (Settings → Connectors), e.g. hp1. Blank = not used."),
        Setting(f"c{n}_address", f"Controller {n}: address", STR, "",
                help="LAN address, e.g. 192.168.10.199 (port 8443 unless given)."),
        Setting(f"c{n}_fingerprint", f"Controller {n}: certificate fingerprint", SECRET,
                help="SHA-256 of the controller's integration certificate (hex), as in the "
                     "hass-macon config entry."),
        Setting(f"c{n}_token", f"Controller {n}: integration token", SECRET,
                help="The controller's integration token. Read-only use; the connector never "
                     "sends a control command."),
        Setting(f"c{n}_api_key", f"Controller {n}: REST API key", SECRET,
                help="Optional: the controller's X-API-Key, for its event log and history backfill."),
        Setting(f"c{n}_rest_url", f"Controller {n}: REST URL", STR, "",
                help="Optional, e.g. http://192.168.10.199. Blank tries http, then https."),
    )


SETTINGS = tuple(s for n in range(1, SLOTS + 1) for s in _slot_settings(n))


@dataclass(frozen=True)
class ControllerConfig:
    slot: int
    key: str
    host: str
    port: int
    fingerprint: str
    token: str = ""
    api_key: str = ""
    rest_url: str = ""

    def __repr__(self):  # never the secrets
        return f"ControllerConfig(slot={self.slot}, key={self.key!r}, host={self.host!r}, port={self.port})"

    @property
    def rest_bases(self):
        if self.rest_url:
            return (self.rest_url.rstrip("/"),)
        return (f"http://{self.host}", f"https://{self.host}")


def normalize_fingerprint(raw):
    fp = re.sub(r"[^0-9a-fA-F]", "", raw or "").lower()
    return fp if _FP_RE.fullmatch(fp) else ""


def parse_address(raw):
    """``(host, port)`` from ``host`` or ``host:port``; ``ValueError`` if it isn't one."""
    raw = (raw or "").strip()
    host, _, port = raw.partition(":")
    if not _HOST_RE.fullmatch(host) or (port and not port.isdigit()):
        raise ValueError(f"bad address {raw!r}")
    port = int(port) if port else DEFAULT_PORT
    if not 0 < port < 65536:
        raise ValueError(f"bad port in {raw!r}")
    return host, port


def _setting(key):
    value = app_setting(APP_ID, key, "")
    return value.strip() if isinstance(value, str) else ""


def load(log=None):
    """The configured controllers (slots with a key and address); bad slots are logged and skipped."""
    out, seen = [], set()
    for n in range(1, SLOTS + 1):
        key = _setting(f"c{n}_key").lower()
        if not key:
            continue
        try:
            if not _KEY_RE.fullmatch(key) or key in seen:
                raise ValueError(f"bad or duplicate key {key!r}")
            host, port = parse_address(_setting(f"c{n}_address"))
            rest_url = _setting(f"c{n}_rest_url")
            if rest_url and not re.fullmatch(r"https?://[A-Za-z0-9.:-]+/?", rest_url):
                raise ValueError("bad REST URL")
        except ValueError as exc:
            if log:
                log.warning("controller %d not used: %s", n, exc)
            continue
        seen.add(key)
        out.append(ControllerConfig(
            slot=n, key=key, host=host, port=port,
            fingerprint=normalize_fingerprint(secrets.get(f"c{n}_fingerprint", "", app=APP_ID)),
            token=secrets.get(f"c{n}_token", "", app=APP_ID) or "",
            api_key=secrets.get(f"c{n}_api_key", "", app=APP_ID) or "",
            rest_url=rest_url))
    return out
