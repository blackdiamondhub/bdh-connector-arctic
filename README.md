# bdh-connector-arctic

**Beta.** A [Black Diamond Hub](https://github.com/blackdiamondhub/BlackDiamondHub) connector for
Arctic air-to-water heat pumps run by an [Arctic Controller](https://github.com/sslivins/arctic-controller).
One install serves several controllers. Each controller is its own `heat_pump/1` appliance
(`hp1`, `hp2`) with its own online state, faults, verdict and history.

It is **read-only**. The connector holds the read connection (design §5.2 in the hub's
`docs/appliances-design.md`) and never sends a control command, even though the controller's
integration token would allow it. Control goes through the hub over the Home Assistant
(hass-macon) entities. `arctic/client.py` only opens the event WebSocket and `GET`s an allowlist
of read endpoints, and the tests enforce it.

## How it reads

- **Live:** the controller's integration WebSocket `wss://<controller>:8443/api/v1/events`.
  - TLS uses the controller's self-signed certificate, pinned by SHA-256. The pin is checked
    before the token is sent.
  - The controller sends a full state snapshot on every change and at least every 30 s.
  - The connector reports `heat_pump/1` values with `source = "arctic"`: at most one report every
    10 s, and at least one every 60 s.
  - The controller accepts three integration clients, so Home Assistant and the hub fit side by side.
- **Fallback:** if the link is down for more than 60 s, or the controller rejects the token, the hub's
  Home Assistant mapping (the hass-macon entities) supplies the values instead.
  - It raises `source_degraded` so this is never silent.
  - On a 401 it also raises `credential_rotated` and retries only every 15 minutes.
- **REST (optional, with the controller's X-API-Key):**
  - Polls the event log (`/api/events`) every 5 minutes.
  - Reads the firmware version from `/api/info`.
  - Backfills the controller's 14 days of 30 s history (`/api/heatpump/temperature-history`)
    **once**, at 5-minute steps.
  - REST is never used for live values.

### Events

- `compressor_start` / `compressor_stop`
- `defrost_start` / `defrost_end`
- `fault_raised` / `fault_cleared`
- `mode_change`
- `freeze_protection`

They come from the event log when there is an API key, and from the stream otherwise.

### Signals

| Code | When |
|---|---|
| fault code (e.g. `E27`) | the controller's active error, with Arctic's troubleshooting link |
| `unit_disconnected` | the controller can't reach the heat pump |
| `short_cycling` | more than 6 compressor starts in an hour |
| `frequent_defrost` | more defrosts in 6 h than the outdoor temperature explains (beta heuristic) |
| `frequent_freeze_protection` | more than 6 freeze-protection runs in 24 h |
| `source_degraded` | the hub is on Home Assistant's readings |
| `credential_rotated` / `certificate_changed` | the token or certificate no longer matches |

## Setting it up

1. Install the app from the catalog (beta channel).
   - It asks for **LAN network access** (`network: lan`): an admin must allow it, or it can't reach
     the controllers.
   - It asks for the `appliances.report` permission.
2. On **Settings → Connectors**, create one appliance per heat pump, type **Heat pump** (`heat_pump/1`),
   e.g. `hp1` and `hp2`. Optionally map and approve its hass-macon device (integration `macon`) so
   Home Assistant is the fallback.
3. In the app's settings on the hub, fill one slot per controller:

| Setting | |
|---|---|
| `cN_key` | the appliance key (`hp1`) |
| `cN_address` | the controller's LAN address (`192.168.10.199`; port 8443 unless given) |
| `cN_fingerprint` (secret) | the certificate SHA-256, from the hass-macon config entry (`fingerprint`) |
| `cN_token` (secret) | the integration token, from the hass-macon config entry (`token`) |
| `cN_api_key` (secret, optional) | the controller's REST X-API-Key, for events and the backfill |
| `cN_rest_url` (optional) | e.g. `http://192.168.10.199`; blank tries http, then https |

**Interim credential:** the controller has a single integration token, so the connector reuses
Home Assistant's. It is in `/config/.storage/core.config_entries` on the HA host, in the entry
with domain `macon`.

**Don't re-pair** to get a token: that rotates it and breaks Home Assistant. If HA is re-paired
later, copy the new token here.

Settings are re-read every minute; a changed slot reconnects.

## Development

```
pip install -e .
python -m pytest arctic/tests.py   # or the hub's manage.py test arctic
```

The fixtures in `arctic/fixtures/` are real HP1/HP2 messages with their device ids replaced.
CI (`app-ci.yml`) runs the tests inside the hub and smoke-tests the headless image; pushes to
`main` release it (`app-release.yml`).
