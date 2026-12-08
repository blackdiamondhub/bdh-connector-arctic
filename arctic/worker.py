"""The connector's own read connections: one thread per configured controller.

Each :class:`Link` holds the controller's integration WebSocket, turns every
snapshot into ``heat_pump/1`` values and reports them (``source="arctic"``),
throttled to one report per :data:`REPORT_MIN_S` and at least one per
:data:`HEARTBEAT_S`. It derives events and signals from the stream, and with a
REST API key also polls the controller's event log every :data:`EVENTS_EVERY_S`
and backfills its 14-day history once. Nothing here writes to a controller:
see :mod:`arctic.client`.
"""
import json
import logging
import os
import random
import re
import threading
import time
from collections import deque
from pathlib import Path

from bdh_sdk import appliances as ap

from . import client, config
from . import connector as conn
from . import decode as dec

log = logging.getLogger("arctic")

SOURCE = "arctic"
REPORT_MIN_S = 10.0
HEARTBEAT_S = 60.0
CONFIG_EVERY_S = 60.0
EVENTS_EVERY_S = 300.0
BACKOFF_MIN_S, BACKOFF_MAX_S = 5.0, 300.0
REJECTED_RETRY_S = 900.0  # a rotated token won't come back by itself: don't hammer the controller
BUSY_RETRY_S = 120.0  # three integration clients already connected
HISTORY_DAYS = 14
HISTORY_WINDOW_S = 28800
HISTORY_STEP_S = 300
REST_PAUSE_S = 0.5
SEND_PAUSE_S = 0.1  # the broker allows 20 calls/s per app
STALE_AFTER_S = 30.0  # connected, but no reading the hub took for this long: let Home Assistant take over
DELIVERY_RETRY_S = 60.0  # the hub didn't take event-log entries or history: try again this soon
OUTBOX_MAX = 200  # stream events waiting for the hub (oldest dropped past this)

SHORT_CYCLE_STARTS = 6  # compressor starts in an hour
SHORT_CYCLE_CLEAR = 4
FREEZE_RUNS_24H = 6

clock = time.time
mono = time.monotonic
sleep = time.sleep

_CODE_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,39}")

SEVERITY = {"info": ap.CHECK, "warning": ap.CHECK, "error": ap.PROBLEM, "critical": ap.CRITICAL}

# Controller event-log types -> hub event kinds.
REST_KINDS = {
    "compressor_on": "compressor_start",
    "compressor_off": "compressor_stop",
    "defrost_start": "defrost_start",
    "defrost_end": "defrost_end",
    "error_appeared": "fault_raised",
    "error_cleared": "fault_cleared",
    "mode_changed": "mode_change",
}


def defrost_limit_6h(outdoor_c):
    """How many defrosts in 6 h the outdoor temperature explains (beta heuristic)."""
    if outdoor_c is None:
        return None
    if outdoor_c >= 7.0:
        return 2  # frost hardly forms on the coil
    if outdoor_c >= -7.0:
        return 12  # the wet, frosty band: up to one every 30 min
    return 18  # cold and dry: frequent, short defrosts


# -- persisted state ---------------------------------------------------------------------------------

class NotDelivered(Exception):
    """The hub didn't take a write (its broker restarting, say): progress up to it is kept and the
    rest is retried, so nothing is skipped and nothing taken is sent twice."""


class Store:
    """Small JSON state per appliance key, in ``$BDH_DATA_DIR/arctic_state.json``."""

    def __init__(self, path=None):
        self.path = Path(path) if path else Path(os.environ.get("BDH_DATA_DIR", "/data")) / "arctic_state.json"
        self._lock = threading.Lock()
        try:
            self._data = json.loads(self.path.read_text())
            if not isinstance(self._data, dict):
                self._data = {}
        except (OSError, ValueError):
            self._data = {}

    def get(self, key):
        with self._lock:
            return json.loads(json.dumps(self._data.get(key) or {}))

    def update(self, key, **fields):
        with self._lock:
            self._data.setdefault(key, {}).update(fields)
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                tmp = self.path.with_suffix(".tmp")
                tmp.write_text(json.dumps(self._data))
                tmp.replace(self.path)
            except OSError as exc:
                log.warning("state not saved: %s", exc)


# -- one controller --------------------------------------------------------------------------------

class Link(threading.Thread):
    def __init__(self, cfg, store):
        super().__init__(name=f"arctic-{cfg.key}", daemon=True)
        self.cfg, self.store = cfg, store
        self.stop_event = threading.Event()
        self.stream = None
        # Raised before a restart: cleared by the first snapshot that doesn't confirm them.
        self.signals = set(store.get(cfg.key).get("signals") or [])
        self._raised = {}
        self.last_values, self.last_sent, self.last_sent_at = None, None, 0.0
        self.prev = None  # previous decoded values, for transitions
        self.compressor_starts = deque()
        self.defrost_starts = deque()
        self.freeze_runs = deque()
        self.outdoor = deque()  # (t, °C) for the defrost heuristic
        self.rest_ok = None  # None = not tried; True/False after the latest event poll
        self.rest_base = None
        self.backoff = BACKOFF_MIN_S
        self.outbox = deque(maxlen=OUTBOX_MAX)  # (kind, at, data) stream events not yet taken by the hub
        self._failing = set()  # delivery steps failing now (logged once per run of failures)

    def __repr__(self):
        return f"Link({self.cfg.key})"

    # lifecycle

    def stop(self):
        self.stop_event.set()
        stream = self.stream
        if stream is not None:
            stream.close()

    def run(self):
        self._mark_down()
        if self.cfg.api_key:
            threading.Thread(target=self._rest_loop, name=f"arctic-{self.cfg.key}-rest", daemon=True).start()
        while not self.stop_event.is_set():
            wait = self._guarded_session()
            if self.stop_event.wait(wait * random.uniform(0.8, 1.2)):
                break
        self._mark_down()

    def _guarded_session(self):
        """One session that can never end the thread. Anything it raises (the hub's broker
        restarting under a report or signal, an unexpected client error) is logged by type, never
        its text, and the next connection waits the usual backoff. The Manager only restarts a
        link whose settings change, so a dead thread would stop this heat pump's readings."""
        try:
            return self._session()
        except Exception as exc:  # noqa: BLE001 - keep the link; never log upstream text
            stream, self.stream = self.stream, None
            if stream is not None:
                try:
                    stream.close()
                except Exception:  # noqa: BLE001
                    pass
            self._mark_down()
            wait, self.backoff = self.backoff, min(self.backoff * 2, BACKOFF_MAX_S)
            log.error("%s: session failed (%s); reconnecting in about %.0fs", self.cfg.key,
                      type(exc).__name__, wait)
            return wait

    def _mark_down(self):
        try:
            conn.link_down(self.cfg.key)
        except Exception as exc:  # noqa: BLE001
            log.error("%s: marking the link down failed (%s)", self.cfg.key, type(exc).__name__)

    def _session(self):
        """One connection; returns how long to wait before the next."""
        key = self.cfg.key
        if not (self.cfg.token and self.cfg.fingerprint):
            conn.link_down(key, rejected=True)  # not set up for a direct link: Home Assistant only
            return REJECTED_RETRY_S
        try:
            self.stream = client.EventStream(self.cfg.host, self.cfg.port, self.cfg.fingerprint,
                                             self.cfg.token).connect()
        except client.Rejected as exc:
            log.warning("%s: the controller rejected the token (HTTP %s)", key, exc.status)
            conn.link_down(key, rejected=True)
            self._raise("credential_rotated", "credential", ap.CHECK,
                        "The heat pump controller no longer accepts the hub's token (Home Assistant was "
                        "probably re-paired). Readings come from Home Assistant until it is updated.",
                        howto=ap.HowTo("Update the controller token", (
                            "Open Settings → Arctic heat pumps on the hub.",
                            "Copy the new token from the Macon entry in Home Assistant "
                            "(/config/.storage/core.config_entries) into this controller's slot.",
                            "Save; the connector reconnects within a minute.")))
            self._degraded()
            return REJECTED_RETRY_S
        except client.PinMismatch as exc:
            log.warning("%s: %s", key, exc)
            conn.link_down(key, rejected=True)
            self._raise("certificate_changed", "credential", ap.CHECK,
                        "The heat pump controller's certificate doesn't match the pinned one. Readings come "
                        "from Home Assistant until the fingerprint is updated.")
            self._degraded()
            return REJECTED_RETRY_S
        except client.Busy:
            log.warning("%s: the controller has no free integration slot", key)
            conn.link_down(key)
            self._degraded()
            return BUSY_RETRY_S
        except (OSError, ConnectionError) as exc:
            log.info("%s: can't connect: %s", key, type(exc).__name__)
            conn.link_down(key)
            self._degraded()
            wait, self.backoff = self.backoff, min(self.backoff * 2, BACKOFF_MAX_S)
            return wait
        self._clear("credential_rotated")
        self._clear("certificate_changed")
        log.info("%s: connected", key)
        try:
            self._read()
        except ConnectionError as exc:
            log.info("%s: %s", key, exc)
        finally:
            self.stream.close()
            self.stream = None
            conn.link_down(key)
        if self.stop_event.is_set():
            return 0
        self._degraded()
        wait, self.backoff = self.backoff, min(self.backoff * 2, BACKOFF_MAX_S)
        return wait

    def _read(self):
        """Snapshots until the stream drops. The link counts as up (the hub ignores Home Assistant's
        readings) only while snapshots decode and the hub takes them; after :data:`STALE_AFTER_S`
        without one it is marked down, so Home Assistant takes over, and the next good snapshot
        on the same socket marks it up again."""
        up, good_at = False, mono()
        while not self.stop_event.is_set():
            msg = self.stream.recv()
            kind = msg.get("type")
            if kind != "snapshot" or not isinstance(msg.get("snapshot"), dict):
                continue
            if self._snapshot(msg["snapshot"].get("state")):
                good_at = mono()
                if not up and self._mark_up():
                    up = True
                    self.backoff = BACKOFF_MIN_S
                continue
            if up and mono() - good_at >= STALE_AFTER_S:
                up = False
                log.warning("%s: no usable reading for %.0fs; Home Assistant's readings take over",
                            self.cfg.key, STALE_AFTER_S)
                self._mark_down()
            if not up:
                self._step("fallback", lambda: self._degraded() or True)

    def _mark_up(self):
        try:
            conn.link_up(self.cfg.key)
        except Exception as exc:  # noqa: BLE001 - retried with the next good snapshot
            log.error("%s: marking the link up failed (%s)", self.cfg.key, type(exc).__name__)
            return False
        self._step("signals", lambda: self._clear("source_degraded") or True)
        return True

    def _snapshot(self, state):
        """:meth:`on_state` for one snapshot, never raising: the stream stays up whatever fails.
        Returns whether the reading is usable (decoded, and the hub has it)."""
        usable = []

        def run():
            usable.append(self.on_state(state))
            return True  # a reading the hub didn't take is logged by the report step

        self._step("reading", run)
        return bool(usable and usable[0])

    def _step(self, what, fn):
        """Run one delivery step; returns its truth. A raise or a False (the hub didn't take it) is
        logged by type once per run of failures, never its text; what wasn't delivered is retried."""
        try:
            ok = bool(fn())
            why = None if ok else "not taken"
        except Exception as exc:  # noqa: BLE001 - keep the stream; never log upstream text
            ok, why = False, type(exc).__name__
        if why and what not in self._failing:
            self._failing.add(what)
            log.error("%s: %s failed (%s); retrying with the next reading", self.cfg.key, what, why)
        elif not why and what in self._failing:
            self._failing.discard(what)
            log.info("%s: %s working again", self.cfg.key, what)
        return ok

    def _degraded(self):
        if conn.on_fallback(self.cfg.key):
            self._raise("source_degraded", "source_degraded", ap.CHECK,
                        "The hub can't read this heat pump's controller directly; it is using Home "
                        "Assistant's readings instead.")

    # values, events and signals from one snapshot

    def on_state(self, state, now=None):
        """Values, events and signals from one snapshot; returns whether the hub has the reading
        (reported now, or held back only by the throttle).

        Edges (a compressor start, say) are counted against the previous snapshot before anything is
        sent, so a snapshot the hub didn't take is never counted twice; their events wait in
        :attr:`outbox` until the hub takes them. The report goes first and the events and signals
        after it, each on its own, so neither can hold a reading back."""
        now = clock() if now is None else now
        values = dec.from_state(state)
        self._transitions(values, now)
        self.prev = values
        self.last_values = values
        usable = self._step("report", lambda: self._report(values, now))
        self._step("events", self._flush)
        self._step("signals", lambda: self._signals(values, state if isinstance(state, dict) else {}, now) or True)
        return usable

    def _report(self, values, now):
        due = values != self.last_sent and now - self.last_sent_at >= REPORT_MIN_S
        if not (due or now - self.last_sent_at >= HEARTBEAT_S):
            return True  # throttled: the hub took a report moments ago
        if ap.report(self.cfg.key, values, observed_at=now, source=SOURCE):
            self.last_sent, self.last_sent_at = values, now
            return True
        return False

    def _queue(self, kind, at, **data):
        self.outbox.append((kind, at, data))

    def _flush(self):
        """Send the waiting stream events in order; stop at the first the hub doesn't take."""
        while self.outbox:
            kind, at, data = self.outbox[0]
            if not ap.event(self.cfg.key, kind, observed_at=at, **data):
                return False
            self.outbox.popleft()
        return True

    def _transitions(self, v, now):
        """Count this snapshot's edges and queue their events (no hub calls here)."""
        p = self.prev or {}
        ws_events = self.rest_ok is not True  # the event log has exact times; use it when we can
        if self.prev is not None:
            if v["compressor_on"] and not p.get("compressor_on"):
                self.compressor_starts.append(now)
                if ws_events:
                    self._queue("compressor_start", now)
            elif p.get("compressor_on") and v["compressor_on"] is False and ws_events:
                self._queue("compressor_stop", now)
            if v["defrost_on"] and not p.get("defrost_on"):
                self.defrost_starts.append(now)
                if ws_events:
                    self._queue("defrost_start", now)
            elif p.get("defrost_on") and not v["defrost_on"] and ws_events:
                self._queue("defrost_end", now)
            if v["working_mode"] != p.get("working_mode") and ws_events:
                self._queue("mode_change", now, from_mode=p.get("working_mode"), to_mode=v["working_mode"])
            if v["operation"] == "freeze_protection" and p.get("operation") != "freeze_protection":
                self.freeze_runs.append(now)
                self._queue("freeze_protection", now, outdoor_temp=v["outdoor_temp"])
            old, new = set(p.get("fault_codes") or []), set(v["fault_codes"])
            if ws_events:
                for code in sorted(new - old):
                    self._queue("fault_raised", now, code=code)
                for code in sorted(old - new):
                    self._queue("fault_cleared", now, code=code)
        if v["outdoor_temp"] is not None:
            self.outdoor.append((now, v["outdoor_temp"]))

    def _signals(self, v, state, now):
        for q, span in ((self.compressor_starts, 3600), (self.defrost_starts, 6 * 3600),
                        (self.freeze_runs, 24 * 3600)):
            while q and now - q[0] > span:
                q.popleft()
        while self.outdoor and now - self.outdoor[0][0] > 6 * 3600:
            self.outdoor.popleft()
        keep = {"credential_rotated", "certificate_changed", "source_degraded"}

        fault = dec.fault_of(state)
        if fault:
            code = fault["code"] if _CODE_RE.fullmatch(fault["code"]) else "fault"
            keep.add(code)
            label = fault["name"] or fault["description"] or "a fault"
            steps = tuple(s for s in (fault["description"][:200],
                                      "See Arctic's troubleshooting guide for this code.") if s)
            url = fault["help_url"] if fault["help_url"].startswith("https://") else ""
            self._raise(code, ap.VENDOR_ALARM, SEVERITY.get(fault["severity"], ap.PROBLEM),
                        f"The heat pump reports {fault['code']}: {label}."[:300],
                        howto=ap.HowTo(f"Fault {fault['code']}"[:80], steps, url) if url else None,
                        facts={"code": fault["code"], "severity": fault["severity"]})

        if v["online"] is False:
            keep.add("unit_disconnected")
            self._raise("unit_disconnected", ap.OFFLINE, ap.PROBLEM,
                        "The controller can't talk to the heat pump (no RS-485 link).")

        starts = len(self.compressor_starts)
        if starts > SHORT_CYCLE_STARTS or ("short_cycling" in self.signals and starts > SHORT_CYCLE_CLEAR):
            keep.add("short_cycling")
            self._raise("short_cycling", "short_cycling", ap.CHECK,
                        f"The compressor started {starts} times in the last hour (short-cycling).",
                        facts={"starts_per_hour": starts})

        temps = [t for _at, t in self.outdoor]
        limit = defrost_limit_6h(sum(temps) / len(temps) if temps else None)
        if limit is not None and len(self.defrost_starts) > limit:
            keep.add("frequent_defrost")
            self._raise("frequent_defrost", "defrost", ap.CHECK,
                        f"{len(self.defrost_starts)} defrosts in 6 hours, more than the outdoor "
                        f"temperature explains.",
                        facts={"defrosts_6h": len(self.defrost_starts),
                               "outdoor_c": round(sum(temps) / len(temps), 1)})

        if len(self.freeze_runs) > FREEZE_RUNS_24H:
            keep.add("frequent_freeze_protection")
            self._raise("frequent_freeze_protection", "freeze_protection", ap.CHECK,
                        f"{len(self.freeze_runs)} freeze-protection runs in 24 hours.",
                        facts={"runs_24h": len(self.freeze_runs)})

        for code in sorted(self.signals - keep):
            self._clear(code)

    def _raise(self, code, family, severity, text, howto=None, facts=None):
        sig = ap.Signal(code, family, severity, True, text[:300], howto=howto, facts=facts or {})
        key = (family, severity, sig.text)
        if self._raised.get(code) == key:
            return
        if ap.signal(self.cfg.key, sig):
            self._raised[code] = key
            self.signals.add(code)
            self.store.update(self.cfg.key, signals=sorted(self.signals))

    def _clear(self, code):
        if code not in self.signals:
            return
        family = (self._raised.get(code) or ("cleared",))[0]
        if ap.signal(self.cfg.key, ap.Signal(code, family, ap.CHECK, False, "")):
            self.signals.discard(code)
            self._raised.pop(code, None)
            self.store.update(self.cfg.key, signals=sorted(self.signals))

    # REST: identity, event log, one-time history backfill

    def _identity(self):
        info = self._get("/api/info")
        version = info.get("version") if isinstance(info, dict) else None
        return {"firmware": f"Arctic Controller {version}"[:200]} if isinstance(version, str) and version else {}

    def _get(self, path, **params):
        bases = (self.rest_base,) if self.rest_base else self.cfg.rest_bases
        last = None
        for base in bases:
            try:
                data = client.rest_get(base, path, self.cfg.api_key, params or None)
                self.rest_base = base
                return data
            except client.Rejected:
                raise
            except (OSError, ConnectionError, ValueError) as exc:
                last = exc
        raise last or ConnectionError("no REST base")

    def _rest_loop(self):
        """Identity, the event log every :data:`EVENTS_EVERY_S` and the one-time backfill (own thread)."""
        identity = None
        while not self.stop_event.is_set():
            wait = EVENTS_EVERY_S
            try:
                if identity is None:
                    found = self._identity()
                    conn.set_identity(self.cfg.key, found)
                    identity = found  # only once it is set: a failed set is retried next poll
                self.poll_events()
                self.rest_ok = True
                self.backfill_history()
            except NotDelivered as exc:
                self.rest_ok = True  # the controller answered; the hub didn't take it all
                log.info("%s: the hub didn't take the %s; retrying in %.0fs", self.cfg.key, exc,
                         DELIVERY_RETRY_S)
                wait = DELIVERY_RETRY_S
            except client.Rejected:
                log.warning("%s: the controller rejected the REST API key", self.cfg.key)
                self.rest_ok = False
                wait = REJECTED_RETRY_S
            except (OSError, ConnectionError, ValueError) as exc:
                log.info("%s: REST: %s", self.cfg.key, type(exc).__name__)
                self.rest_ok = False
            except Exception as exc:  # noqa: BLE001 - never kill the poller; never log upstream text
                log.error("%s: REST poll failed (%s)", self.cfg.key, type(exc).__name__)
                self.rest_ok = False
            self.stop_event.wait(wait)

    def poll_events(self):
        """New entries of the controller's event log as hub events (the whole log the first time)."""
        saved = self.store.get(self.cfg.key)
        hwm = saved.get("events_hwm") or 0
        seen_at_hwm = set(saved.get("events_seen") or [])
        fresh, idents, offset = [], set(), 0
        while True:
            page = self._get("/api/events", limit=100, offset=offset)
            entries = page.get("events") if isinstance(page, dict) else None
            if not entries:
                break
            done, new = False, False
            for e in entries:
                ts = dec.num(e.get("timestamp"))
                if ts is None:
                    continue
                ident = f"{e.get('boot_id')}:{e.get('uptime_ms')}:{e.get('type')}"
                if ts < hwm or (ts == hwm and ident in seen_at_hwm):
                    done = True
                    continue
                if ident not in idents:
                    idents.add(ident)
                    new = True
                    fresh.append((ts, ident, e))
            offset += len(entries)
            if done or not new or offset >= (dec.num(page.get("total")) or 0) or self.stop_event.is_set():
                break
            sleep(REST_PAUSE_S)
        # Advance the high-water mark only past entries the hub took (or that map to no event), so
        # a broker restart mid-send resumes at the first entry it missed.
        top, at_top, delivered = None, [], True
        try:
            for ts, ident, e in sorted(fresh, key=lambda x: x[0]):
                kind = REST_KINDS.get(e.get("type"))
                if kind is not None:
                    if not ap.event(self.cfg.key, kind, observed_at=ts, **_event_data(e)):
                        delivered = False
                        break
                    sleep(SEND_PAUSE_S)
                if ts != top:
                    top, at_top = ts, []
                at_top.append(ident)
        finally:
            if top is not None:
                ids = at_top + (list(seen_at_hwm) if top == hwm else [])
                self.store.update(self.cfg.key, events_hwm=top, events_seen=sorted(set(ids))[-50:])
        if not delivered:
            raise NotDelivered("event log")
        return len(fresh)

    def backfill_history(self):
        """Report the controller's 30 s history once, every :data:`HISTORY_STEP_S` (oldest first).

        ``history_to`` keeps the last sample handled, so a broker restart mid-backfill resumes there
        instead of skipping the rest; only a run that reaches the end marks the backfill done."""
        saved = self.store.get(self.cfg.key)
        if saved.get("history_backfilled"):
            return 0
        end = clock()
        start = end - HISTORY_DAYS * 86400
        done_to = dec.num(saved.get("history_to"))
        if done_to is not None and not start <= done_to <= end:
            done_to = None
        sent, t = 0, (done_to if done_to is not None else start) + HISTORY_WINDOW_S
        last_slot = int(done_to // HISTORY_STEP_S) if done_to is not None else None
        try:
            while t <= end + HISTORY_WINDOW_S and not self.stop_event.is_set():
                data = self._get("/api/heatpump/temperature-history", window=HISTORY_WINDOW_S, end=int(t))
                for s in sorted(data.get("samples") or [], key=lambda s: dec.num(s.get("t")) or 0):
                    at = dec.num(s.get("t"))
                    if at is None or at < start or at > end:
                        continue
                    slot = int(at // HISTORY_STEP_S)
                    if last_slot is not None and slot <= last_slot:
                        continue
                    values = {k: v for k, v in dec.from_history_sample(s).items() if v is not None}
                    if values:
                        if not ap.report(self.cfg.key, values, observed_at=at, source=SOURCE):
                            raise NotDelivered("history")
                        sent += 1
                        sleep(SEND_PAUSE_S)
                    last_slot, done_to = slot, at
                t += HISTORY_WINDOW_S
                sleep(REST_PAUSE_S)
        finally:
            if done_to is not None:
                self.store.update(self.cfg.key, history_to=done_to)
        if not self.stop_event.is_set():
            self.store.update(self.cfg.key, history_backfilled=True)
            log.info("%s: backfilled %d history points", self.cfg.key, sent)
        return sent


def _event_data(e):
    payload = e.get("payload") if isinstance(e.get("payload"), dict) else {}
    src = {**payload, **{k: v for k, v in e.items() if k not in ("payload", "timestamp")}}
    out = {}
    for name in ("fault_code", "fault_label", "help_url", "from_mode", "to_mode", "boot_id"):
        value = src.get(name)
        if isinstance(value, (str, int, float)) and not isinstance(value, bool):
            out[name] = value if not isinstance(value, str) else value[:200]
    if "fault_code" in out:
        out["code"] = out.pop("fault_code")
    for name in ("from_mode", "to_mode"):
        if isinstance(out.get(name), str):
            out[name] = dec.normalize_mode(out[name])
    return out


# -- the manager ------------------------------------------------------------------------------------

class Manager(threading.Thread):
    """Starts a :class:`Link` per configured controller and restarts it when its settings change."""

    def __init__(self, store=None):
        super().__init__(name="arctic-manager", daemon=True)
        self.store = store or Store()
        self.links = {}
        self.stop_event = threading.Event()

    def sync(self):
        wanted = {c.key: c for c in config.load(log)}
        for key, link in list(self.links.items()):
            if wanted.get(key) != link.cfg:
                link.stop()
                del self.links[key]
                if key not in wanted:
                    conn.forget(key)
        for key, cfg in wanted.items():
            if key not in self.links:
                if not (cfg.token and cfg.fingerprint):
                    log.warning("%s: no token or certificate fingerprint set; Home Assistant only", key)
                link = Link(cfg, self.store)
                self.links[key] = link
                link.start()

    def run(self):
        while not self.stop_event.is_set():
            try:
                self.sync()
            except Exception as exc:  # noqa: BLE001 - keep managing; never log upstream text
                log.error("arctic: config reload failed (%s)", type(exc).__name__)
            self.stop_event.wait(CONFIG_EVERY_S)
        for link in self.links.values():
            link.stop()


_manager = None


def start():
    """``PluginSpec.startup``: run the links in the background."""
    global _manager
    if _manager is None or not _manager.is_alive():
        logging.basicConfig(level=logging.INFO)
        _manager = Manager()
        _manager.start()
    return _manager
