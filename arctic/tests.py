"""Tests: decoding the real HP1/HP2 stream, the HA fallback, signals, and that nothing ever writes."""
import ast
import json
import tempfile
import unittest
from importlib import resources
from pathlib import Path
from unittest import mock

from bdh_sdk import appliances as ap

from . import client, config, connector, decode, worker

T0 = 1_800_000_000.0
PKG = Path(__file__).resolve().parent


def _fixture(name):
    return json.loads(resources.files("arctic").joinpath("fixtures", name).read_text("utf-8"))


def _snapshot_state(name="hp1_stream.json"):
    return next(m for m in _fixture(name) if m.get("type") == "snapshot")["snapshot"]["state"]


def _state(**over):
    state = json.loads(json.dumps(_snapshot_state("hp2_stream.json")))
    for path, value in over.items():
        node = state
        *parts, last = path.split("__")
        for p in parts:
            node = node[p]
        node[last] = value
    return state


class _Sent:
    """Capture what the connector pushes through the SDK's memory backend."""

    def setUp(self):
        ap.set_backend(None)
        connector.forget()
        self.tmp = tempfile.TemporaryDirectory()
        self.store = worker.Store(Path(self.tmp.name) / "state.json")

    def tearDown(self):
        ap.set_backend(None)
        connector.forget()
        self.tmp.cleanup()

    def sent(self, op=None):
        return [s for s in ap.sent() if op is None or s["op"] == op]

    def link(self, **cfg):
        base = dict(slot=1, key="hp2", host="192.0.2.19", port=8443, fingerprint="a" * 64, token="t" * 64)
        base.update(cfg)
        return worker.Link(config.ControllerConfig(**base), self.store)


class DecodeTests(unittest.TestCase):
    def test_real_snapshots_decode_to_valid_heat_pump_values(self):
        for name in ("hp1_stream.json", "hp2_stream.json"):
            values = decode.from_state(_snapshot_state(name))
            ap.check_values(values, "heat_pump/1")
            self.assertTrue(values["online"])
            self.assertIn(values["working_mode"], ("hot_water_cooling", "heating", "hot_water", "cooling"))

    def test_hp2_heating_hot_water(self):
        v = decode.from_state(_snapshot_state("hp2_stream.json"))
        self.assertEqual(v["operation"], "heating")
        self.assertEqual(v["setpoint"], 50.0)  # hot_water_cooling while heating works to the DHW setpoint
        self.assertEqual((v["supply_temp"], v["return_temp"], v["delta_t"]), (34.4, 30.5, 3.9))
        self.assertEqual((v["power_w"], v["heat_out_w"], v["cop"]), (3400.0, 10424.0, 3.07))
        self.assertEqual(v["cop_source"], "external")
        self.assertEqual((v["tank_temp"], v["outdoor_temp"], v["eev_steps"]), (33.0, -2.0, 90.0))
        self.assertTrue(v["compressor_on"])
        self.assertEqual(v["fault_codes"], [])

    def test_operation_uses_live_direction_and_special_states(self):
        self.assertEqual(decode.from_state(_state(operation="cooling"))["setpoint"], 10.0)
        self.assertEqual(decode.from_state(_state(defrosting=True))["operation"], "defrost")
        v = decode.from_state(_state(mode="fan_coil_heating", operation="heating"))
        self.assertEqual((v["working_mode"], v["operation"], v["setpoint"]),
                         ("freeze_protection", "freeze_protection", 40.0))
        self.assertEqual(decode.from_state(_state(mode="auto"))["working_mode"], "hot_water_cooling")
        self.assertIsNone(decode.from_state(_state(mode="mode_3"))["setpoint"])

    def test_fault_and_fallback_cop(self):
        v = decode.from_state(_state(error={"active": True, "code": "E27", "name": "Outdoor sensor",
                                            "description": "", "severity": "error", "help_url": None},
                                     readings__perf_fallback=True))
        self.assertEqual(v["fault_codes"], ["E27"])
        self.assertEqual(v["cop_source"], "fallback")

    def test_missing_fields_are_none_not_errors(self):
        v = decode.from_state({"connected": False})
        ap.check_values(v, "heat_pump/1")
        self.assertFalse(v["online"])
        self.assertEqual(v["operation"], "unknown")
        self.assertIsNone(v["tank_temp"])

    def test_history_sample_is_deci_celsius(self):
        sample = _fixture("hp1_rest.json")["history"]["samples"][0]
        v = decode.from_history_sample(sample)
        ap.check_values({k: x for k, x in v.items() if x is not None}, "heat_pump/1")
        self.assertEqual(v["setpoint"], sample["set"] / 10)


def _ha(**states):
    return {role: ap.RoleState(value, attrs, T0) for role, (value, attrs) in states.items()}


HA_HP = dict(
    connected=("on", {}), working_mode=("hot_water_cooling", {}), operation=("heating", {}),
    defrosting=("off", {}), compressor=("on", {}), active_error=("off", {}),
    tank_temperature=("33", {"unit_of_measurement": "°C"}),
    outdoor_temperature=("28.4", {"unit_of_measurement": "°F"}),
    power=("3.4", {"unit_of_measurement": "kW"}), cop=("3.07", {}), fault_code=("ok", {}),
)


class ConnectorTests(unittest.TestCase):
    def setUp(self):
        connector.forget()
        self.appliance = ap.ApplianceRef("hp1", "heat_pump/1", "Heat pump 1")

    tearDown = setUp

    def snap(self, **over):
        return ap.Snapshot("ha", _ha(**{**HA_HP, **over}))

    def test_mapping_binds_the_hass_macon_entities(self):
        spec = connector.mapping()
        self.assertEqual(spec.integration, "macon")
        self.assertTrue(spec.roles["connected"].matches("binary_sensor.mechanical_room_hp_1_heat_pump_connected"))
        self.assertTrue(spec.roles["cop"].matches("sensor.hp_1_coefficient_of_performance"))
        self.assertEqual(spec.identity["brand"], "Arctic")

    def test_ha_values_when_no_direct_link(self):
        d = connector.decode(self.appliance, self.snap()).check("heat_pump/1")
        self.assertEqual(d.values["operation"], "heating")
        self.assertEqual(d.values["outdoor_temp"], -2.0)
        self.assertEqual(d.values["power_w"], 3400.0)
        self.assertEqual(d.values["fault_codes"], [])
        self.assertEqual(d.observed_at, T0)

    def test_ha_fault_code(self):
        d = connector.decode(self.appliance, self.snap(fault_code=("E27", {}), active_error=("on", {})))
        self.assertEqual(d.values["fault_codes"], ["E27"])

    def test_direct_link_wins_until_down_for_a_minute(self):
        connector.link_up("hp1")
        self.assertEqual(connector.decode(self.appliance, self.snap()).values, {})
        with mock.patch.object(connector, "clock", return_value=1000.0):
            connector.link_down("hp1")
        with mock.patch.object(connector, "clock", return_value=1030.0):
            self.assertEqual(connector.decode(self.appliance, self.snap()).values, {})
        with mock.patch.object(connector, "clock", return_value=1061.0):
            self.assertTrue(connector.decode(self.appliance, self.snap()).values)

    def test_rejected_token_falls_back_at_once(self):
        connector.link_up("hp1")
        connector.link_down("hp1", rejected=True)
        self.assertTrue(connector.decode(self.appliance, self.snap()).values)


class WorkerTests(_Sent, unittest.TestCase):
    def test_reports_with_vendor_source_and_throttles(self):
        link = self.link()
        state = _snapshot_state("hp2_stream.json")
        link.on_state(state, now=T0)
        link.on_state(_state(temperatures_c__tank=34), now=T0 + 5)  # changed, but within 10 s
        link.on_state(state, now=T0 + 20)  # unchanged: waits for the heartbeat
        link.on_state(state, now=T0 + 61)
        reports = self.sent("report")
        self.assertEqual([r["observed_at"] for r in reports], [T0, T0 + 61])
        self.assertEqual({r["source"] for r in reports}, {"arctic"})
        self.assertEqual(reports[0]["key"], "hp2")

    def test_transitions_become_events(self):
        link = self.link()
        link.on_state(_state(components__compressor=False), now=T0)
        link.on_state(_state(), now=T0 + 30)
        link.on_state(_state(defrosting=True), now=T0 + 60)
        link.on_state(_state(mode="mode_fake"), now=T0 + 90)
        kinds = [e["kind"] for e in self.sent("event")]
        self.assertEqual(kinds, ["compressor_start", "defrost_start", "defrost_end", "mode_change"])

    def test_fault_signal_raised_once_and_cleared(self):
        link = self.link()
        err = {"active": True, "code": "E27", "name": "Outdoor sensor fault", "description": "Check the sensor.",
               "severity": "critical", "help_url": "https://example.com/e27"}
        link.on_state(_state(error=err), now=T0)
        link.on_state(_state(error=err), now=T0 + 30)
        link.on_state(_state(), now=T0 + 60)
        sigs = [s["signal"] for s in self.sent("signal")]
        self.assertEqual([(s["code"], s["active"]) for s in sigs], [("E27", True), ("E27", False)])
        self.assertEqual(sigs[0]["severity"], ap.CRITICAL)
        self.assertEqual(sigs[0]["howto"]["url"], "https://example.com/e27")

    def test_persisted_signal_cleared_after_restart(self):
        self.store.update("hp2", signals=["E27"])
        self.link().on_state(_state(), now=T0)
        self.assertEqual([(s["signal"]["code"], s["signal"]["active"]) for s in self.sent("signal")],
                         [("E27", False)])

    def test_unit_disconnected_and_short_cycling(self):
        link = self.link()
        link.on_state(_state(connected=False), now=T0)
        on = False
        for i in range(16):
            on = not on
            link.on_state(_state(components__compressor=on), now=T0 + 60 + i * 60)
        codes = {s["signal"]["code"] for s in self.sent("signal") if s["signal"]["active"]}
        self.assertEqual(codes, {"unit_disconnected", "short_cycling"})

    def test_rejected_token_signals_and_falls_back(self):
        link = self.link()
        with mock.patch.object(client.EventStream, "connect", side_effect=client.Rejected(401)):
            wait = link._session()
        self.assertEqual(wait, worker.REJECTED_RETRY_S)
        self.assertTrue(connector.on_fallback("hp2"))
        codes = {s["signal"]["code"] for s in self.sent("signal")}
        self.assertEqual(codes, {"credential_rotated", "source_degraded"})

    def test_busy_controller_backs_off(self):
        link = self.link()
        with mock.patch.object(client.EventStream, "connect", side_effect=client.Busy()):
            self.assertEqual(link._session(), worker.BUSY_RETRY_S)

    def test_stop_mid_read_ends_the_session_cleanly(self):
        link = self.link()
        stream = client.EventStream("h", 8443, "0" * 64, "t")
        stream._ws = mock.Mock(connected=True)
        stream._ws.recv.side_effect = lambda: link.stop() or ""
        with mock.patch.object(client.EventStream, "connect", return_value=stream):
            self.assertEqual(link._session(), 0)

    def test_no_token_means_home_assistant_only(self):
        link = self.link(token="")
        with mock.patch.object(client.EventStream, "connect") as connect:
            self.assertEqual(link._session(), worker.REJECTED_RETRY_S)
        connect.assert_not_called()
        self.assertTrue(connector.on_fallback("hp2"))

    def test_event_log_poll_dedupes(self):
        rest = _fixture("hp1_rest.json")["events"]
        link = self.link(api_key="k")
        with mock.patch.object(link, "_get", return_value=rest), mock.patch.object(worker, "sleep"):
            first = link.poll_events()
            second = link.poll_events()
        self.assertEqual((first, second), (len(rest["events"]), 0))
        kinds = [e["kind"] for e in self.sent("event")]
        self.assertIn("compressor_start", kinds)
        self.assertNotIn("fan_on", kinds)

    def test_history_backfill_once(self):
        hist = _fixture("hp1_rest.json")["history"]
        t_end = max(s["t"] for s in hist["samples"])
        link = self.link(api_key="k")
        with mock.patch.object(link, "_get", return_value=hist), mock.patch.object(worker, "sleep"), \
                mock.patch.object(worker, "clock", return_value=t_end + 1):
            sent = link.backfill_history()
            again = link.backfill_history()
        self.assertGreater(sent, 0)
        self.assertEqual(again, 0)
        self.assertTrue(all(r["source"] == "arctic" for r in self.sent("report")))


class ConfigTests(unittest.TestCase):
    def test_address(self):
        self.assertEqual(config.parse_address("192.168.10.199"), ("192.168.10.199", 8443))
        self.assertEqual(config.parse_address("hp1.local:9443"), ("hp1.local", 9443))
        for bad in ("", "a b", "http://x", "x:y", "x:0"):
            with self.assertRaises(ValueError):
                config.parse_address(bad)

    def test_load_reads_slots_and_secrets(self):
        settings = {"c1_key": "HP1", "c1_address": "192.0.2.1", "c2_key": "hp2", "c2_address": "bad host"}
        secret = {"c1_fingerprint": "AA:" * 31 + "AA", "c1_token": "tok"}
        with mock.patch.object(config, "_setting", side_effect=lambda k: settings.get(k, "")), \
                mock.patch.object(config.secrets, "get", side_effect=lambda k, d="", app=None: secret.get(k, d)):
            cfgs = config.load()
        self.assertEqual([c.key for c in cfgs], ["hp1"])
        self.assertEqual(cfgs[0].fingerprint, "aa" * 32)
        self.assertNotIn("tok", repr(cfgs[0]))

    def test_plugin_spec(self):
        from .plugin import spec

        self.assertTrue(spec.headless)
        self.assertEqual(spec.network, "lan")
        self.assertEqual(spec.appliance_types, ("heat_pump/1",))
        self.assertEqual(spec.permissions, ("appliances.report",))


# -- the read-only guarantee (design §5.2) ----------------------------------------------------------

class ReadOnlyTests(_Sent, unittest.TestCase):
    """The integration token can control the unit: prove the connector never asks it to."""

    WRITE_WORDS = ("/control", "/pair", "/ota", "/config", "/settings", "/restart", "/reboot",
                   "/factory", "/setpoint", "/power", "/mode")

    def test_source_names_no_write_endpoint_or_method(self):
        for path in PKG.glob("*.py"):
            if path.name == "tests.py":
                continue
            src = path.read_text("utf-8")
            for word in self.WRITE_WORDS:
                self.assertNotIn(f'"/api/v1{word}', src, path.name)
                self.assertNotIn(f'"/api{word}', src, path.name)
            for node in ast.walk(ast.parse(src)):
                if isinstance(node, ast.Constant) and isinstance(node.value, str):
                    self.assertNotIn(node.value, ("POST", "PUT", "PATCH", "DELETE"), path.name)

    def test_read_paths_are_reads(self):
        for path in client.READ_PATHS:
            self.assertFalse(any(w in path for w in self.WRITE_WORDS), path)

    def test_rest_refuses_anything_outside_the_allowlist(self):
        with mock.patch("http.client.HTTPConnection") as http:
            for path in ("/api/v1/control/power", "/api/v1/control/mode", "/api/v1/control/setpoint",
                         "/api/v1/control/restart", "/api/v1/pair", "/api/ota", "/api/events/clear"):
                with self.assertRaises(client.NotAllowed):
                    client.rest_get("http://192.0.2.1", path, "k")
        http.assert_not_called()

    def test_a_whole_session_only_reads(self):
        """Run the link over the real stream with the network faked: only GETs and no WS sends."""
        stream = [json.dumps(m) for m in _fixture("hp2_stream.json")]
        rest = _fixture("hp1_rest.json")
        calls, sent_frames = [], []

        class FakeWS:
            def __init__(self, *a, **k):
                self.frames = list(stream)
                self.connected = True

            def connect(self, url, **kw):
                calls.append(("WS", url, kw.get("header")))

            def settimeout(self, t):
                pass

            def recv(self):
                if not self.frames:
                    link.stop_event.set()
                    raise ConnectionError("done")
                return self.frames.pop(0)

            def send(self, *a, **k):
                sent_frames.append(a)

            send_text = send_binary = ping = pong = send

            def close(self, **k):
                pass

        class FakeResp:
            status = 200

            def __init__(self, body):
                self.body = body

            def read(self, n=-1):
                return self.body

        class FakeHTTP:
            def __init__(self, host, port, timeout=None, **kw):
                pass

            def request(self, method, target, headers=None, body=None):
                calls.append((method, target, None))
                self.target = target

            def getresponse(self):
                path = self.target.split("?")[0]
                data = {"/api/events": rest["events"], "/api/heatpump/temperature-history": rest["history"],
                        "/api/info": {"version": "3.4.12"}}[path]
                return FakeResp(json.dumps(data).encode())

            def close(self):
                pass

        import websocket

        link = self.link(api_key="k", rest_url="http://192.0.2.19")
        with mock.patch.object(websocket, "WebSocket", FakeWS), \
                mock.patch.object(client, "pinned_socket", return_value=mock.Mock()), \
                mock.patch.object(client.http.client, "HTTPConnection", FakeHTTP), \
                mock.patch.object(client.http.client, "HTTPSConnection", FakeHTTP), \
                mock.patch.object(worker, "sleep"):
            link._session()
            link._identity()
            link.poll_events()
            link.backfill_history()
        self.assertEqual(sent_frames, [])
        self.assertTrue(calls)
        for method, target, _h in calls:
            if method == "WS":
                self.assertTrue(target.endswith("/api/v1/events"), target)
            else:
                self.assertEqual(method, "GET")
                self.assertIn(target.split("?")[0], client.READ_PATHS)
        self.assertTrue(self.sent("report"))


# -- a failure never ends a link's thread ---------------------------------------------------------

class _StopAfter:
    """A link's stop event without the waits: the loop runs session after session at once, and
    stops after ``n`` waits. ``waits`` holds what each wait was asked for (the backoff)."""

    def __init__(self, n):
        self.n, self.waits, self._set = n, [], False

    def is_set(self):
        return self._set

    def set(self):
        self._set = True

    def wait(self, timeout=None):
        self.waits.append(timeout)
        if len(self.waits) >= self.n:
            self._set = True
        return self._set


class _FakeStream:
    """A controller that sends two snapshots (compressor off, then on with a fault) and drops."""

    def __init__(self, *args):
        self.states = [_state(components__compressor=False), _state(error=_FAULT)]

    def connect(self):
        return self

    def recv(self):
        if self.states:
            return {"type": "snapshot", "snapshot": {"state": self.states.pop(0)}}
        raise ConnectionError("stream closed")

    def close(self):
        pass


_FAULT = {"active": True, "code": "E27", "name": "Outdoor sensor fault", "description": "Check the sensor.",
          "severity": "error", "help_url": None}


def _broker_down(*args, **kwargs):
    from bdh_sdk.rpc import BrokerError
    raise BrokerError("broker connection failed after connecting: RemoteDisconnected", "unavailable",
                      maybe_sent=True)


def _boom(*args, **kwargs):
    raise RuntimeError("boom")


class LinkSurvivesEveryFailureTests(_Sent, unittest.TestCase):
    """A session that raises, at any step, never ends the link's thread: the next connection runs.

    Each hub restart makes broker calls raise ``BrokerError``; ``Link.run`` caught only the client's
    own errors, so one from a report, signal or event ended the thread, and the Manager doesn't
    restart a link whose settings are unchanged: the heat pump went unreported until the app restarted.
    """

    SESSIONS = 3

    # Every call a session makes, at the connector's boundaries.
    STEPS = (
        ("connect (unexpected client error)", _FakeStream, "connect", _boom),
        ("read (unexpected client error)", _FakeStream, "recv", _boom),
        ("close", _FakeStream, "close", _boom),
        ("decode", decode, "from_state", _boom),
        ("link up", connector, "link_up", _boom),
        ("link down", connector, "link_down", _boom),
        ("fallback check", connector, "on_fallback", _boom),
        ("report (broker down)", ap, "report", _broker_down),
        ("event (broker down)", ap, "event", _broker_down),
        ("signal (broker down)", ap, "signal", _broker_down),
        ("state save", worker.Store, "update", _boom),
    )

    def _run_link(self, failing, unguarded=False):
        """Run Link.run in a thread for SESSIONS sessions; return (sessions run, uncaught errors)."""
        import contextlib
        import itertools
        import threading

        died, self.reached = [], {}
        link = self.link()
        link.stop_event = _StopAfter(self.SESSIONS)
        ticks = itertools.count(T0, 100)

        def hook(args):
            died.append(args.exc_type)

        def counted(label, fn):
            def run(*args, **kwargs):
                self.reached[label] = self.reached.get(label, 0) + 1
                return fn(*args, **kwargs)
            return run

        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.object(client, "EventStream", _FakeStream))
            stack.enter_context(mock.patch.object(worker, "clock", lambda: next(ticks)))
            stack.enter_context(mock.patch.object(threading, "excepthook", hook))
            if unguarded:  # the loop as it was: no guard around a session or a snapshot
                stack.enter_context(mock.patch.object(worker.Link, "_guarded_session",
                                                      lambda self: self._session()))
                stack.enter_context(mock.patch.object(worker.Link, "_snapshot",
                                                      lambda self, state: self.on_state(state)))
                stack.enter_context(mock.patch.object(worker.Link, "_step", lambda self, what, fn: fn()))
            for label, owner, name, fn in failing:
                stack.enter_context(mock.patch.object(owner, name, counted(label, fn)))
            for label, owner, name, _fn in self.STEPS:  # count the healthy steps too
                if all(label != f[0] for f in failing):
                    stack.enter_context(mock.patch.object(owner, name, counted(label, getattr(owner, name))))
            link.start()
            link.join(10)
            self.assertFalse(link.is_alive(), "the link never stopped")
        self.waits = link.stop_event.waits
        return len(self.waits), died

    def test_a_healthy_session_reaches_every_step(self):
        sessions, died = self._run_link([])
        self.assertEqual((sessions, died), (self.SESSIONS, []))
        for label, *_ in self.STEPS:
            self.assertGreaterEqual(self.reached.get(label, 0), self.SESSIONS, f"{label} isn't reached")
        self.assertTrue(self.sent("report") and self.sent("event") and self.sent("signal"))

    def test_every_step_that_raises_leaves_the_link_running(self):
        for step in self.STEPS:
            label = step[0]
            with self.subTest(step=label):
                ap.set_backend(None)
                connector.forget()
                sessions, died = self._run_link([step])
                self.assertEqual(died, [], f"{label}: the link thread died")
                self.assertEqual(sessions, self.SESSIONS, f"{label}: the next session didn't run")
                self.assertGreaterEqual(self.reached.get(label, 0), self.SESSIONS, f"{label}: never ran")

    def test_every_step_raising_at_once_still_reconnects_with_backoff(self):
        sessions, died = self._run_link(list(self.STEPS))
        self.assertEqual((sessions, died), (self.SESSIONS, []))
        # Never a tight loop: each retry waits at least the minimum backoff, and it grows.
        self.assertGreaterEqual(min(self.waits), worker.BACKOFF_MIN_S * 0.8)  # less the jitter
        self.assertEqual(self.waits, sorted(self.waits))
        self.assertGreater(self.waits[-1], self.waits[0])

    def test_negative_control_an_unguarded_link_dies_on_the_broker_error(self):
        sessions, died = self._run_link([self.STEPS[7]], unguarded=True)  # report: broker down
        self.assertEqual(sessions, 0)
        from bdh_sdk.rpc import BrokerError
        self.assertEqual(died, [BrokerError])

    def test_a_failed_report_keeps_the_stream_and_the_next_snapshot_reports(self):
        real, calls = ap.report, []

        def report(*args, **kwargs):
            calls.append(1)
            if len(calls) == 1:
                _broker_down()
            return real(*args, **kwargs)

        with mock.patch.object(ap, "report", report):
            self._run_link([])
        self.assertEqual(self.reached.get("read (unexpected client error)"), self.SESSIONS * 3)
        self.assertEqual(len(self.sent("report")), len(calls) - 1)
        self.assertGreaterEqual(len(calls), 2)

    def test_the_failure_is_logged_by_type_only(self):
        with self.assertLogs("arctic", level="ERROR") as logs:
            self._run_link([self.STEPS[9]])  # signal: broker down
        text = "\n".join(logs.output)
        self.assertIn("BrokerError", text)
        self.assertNotIn("RemoteDisconnected", text)


class RestLoopSurvivesEveryFailureTests(_Sent, unittest.TestCase):
    """The REST poller (identity, event log, history) keeps polling whatever a step raises."""

    POLLS = 3
    STEPS = (
        ("identity", worker.Link, "_identity", _boom),
        ("set identity", connector, "set_identity", _boom),
        ("event log (broker down)", worker.Link, "poll_events", _broker_down),
        ("history (broker down)", worker.Link, "backfill_history", _broker_down),
    )

    def _run_rest(self, failing):
        import contextlib
        import threading

        died, reached = [], {}
        link = self.link(api_key="k")
        link.stop_event = _StopAfter(self.POLLS)

        def counted(label, fn):
            def run(*args, **kwargs):
                reached[label] = reached.get(label, 0) + 1
                return fn(*args, **kwargs)
            return run

        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.object(worker.Link, "_identity", lambda self: {"firmware": "x"}))
            stack.enter_context(mock.patch.object(worker.Link, "poll_events", lambda self: 0))
            stack.enter_context(mock.patch.object(worker.Link, "backfill_history", lambda self: 0))
            stack.enter_context(mock.patch.object(threading, "excepthook", lambda a: died.append(a.exc_type)))
            for label, owner, name, fn in failing:
                stack.enter_context(mock.patch.object(owner, name, counted(label, fn)))
            t = threading.Thread(target=link._rest_loop, daemon=True)
            t.start()
            t.join(10)
            self.assertFalse(t.is_alive(), "the REST loop never stopped")
        return len(link.stop_event.waits), died, reached

    def test_every_step_that_raises_leaves_the_poller_running(self):
        for step in self.STEPS:
            with self.subTest(step=step[0]):
                polls, died, reached = self._run_rest([step])
                self.assertEqual((polls, died), (self.POLLS, []))
                self.assertEqual(reached.get(step[0]), self.POLLS, f"{step[0]}: not retried every poll")

    def test_every_step_raising_at_once_still_polls_again(self):
        polls, died, _reached = self._run_rest(list(self.STEPS))
        self.assertEqual((polls, died), (self.POLLS, []))

# -- the hub going away: nothing stale, nothing counted twice, nothing skipped ---------------------

class _Hub:
    """The broker's appliances backend with a hub that can go away: an op in ``down`` raises
    BrokerError, as a restarting hub does, and the SDK turns that into False."""

    app_from_token = True
    ALL = frozenset({"report", "event", "signal"})

    def __init__(self):
        self.down, self.took = set(), []

    def _call(self, op, payload):
        if op in self.down:
            _broker_down()
        self.took.append({"op": op, **payload})
        return True

    def report(self, app_id, payload):
        return self._call("report", payload)

    def event(self, app_id, payload):
        return self._call("event", payload)

    def signal(self, app_id, payload):
        return self._call("signal", payload)

    def ops(self, op):
        return [t for t in self.took if t["op"] == op]


_BAD = {"_bad": True}  # a snapshot decode() can't read


class _Script:
    """A controller stream played at set times: ``(t, state)`` steps, then the socket drops.
    ``probes`` gets ``(t, on_fallback)`` once each snapshot has been handled."""

    def __init__(self, steps, now):
        self.steps, self.now, self.probes, self.last = list(steps), now, [], None

    def connect(self):
        return self

    def _probe(self):
        if self.last is not None:
            self.probes.append((self.last, connector.on_fallback("hp2")))

    def recv(self):
        self._probe()
        if not self.steps:
            self.last = None
            raise ConnectionError("stream closed")
        t, state = self.steps.pop(0)
        self.now[0], self.last = t, t
        return {"type": "snapshot", "snapshot": {"state": state}}

    def close(self):
        pass


class HubOutageTests(_Sent, unittest.TestCase):
    """Through the SDK's real send path (a backend whose hub restarts), the link keeps readings
    honest: readings survive event and signal failures, unusable readings hand over to Home
    Assistant and come back on the same socket, an edge is counted once however often its delivery
    is retried, and the event log and history resume where the hub stopped taking them."""

    def setUp(self):
        super().setUp()
        self.hub = _Hub()
        ap.set_backend(self.hub)
        self.now = [0.0]
        real = decode.from_state

        def from_state(state):
            if isinstance(state, dict) and state.get("_bad"):
                raise ValueError("unreadable snapshot")
            return real(state)

        for patch in (mock.patch.object(worker, "mono", lambda: self.now[0]),
                      mock.patch.object(connector, "clock", lambda: self.now[0]),
                      mock.patch.object(worker, "clock", lambda: T0 + self.now[0]),
                      mock.patch.object(worker, "sleep", lambda s: None),
                      mock.patch.object(decode, "from_state", from_state)):
            patch.start()
            self.addCleanup(patch.stop)

    def play(self, link, steps):
        stream = _Script(steps, self.now)
        with mock.patch.object(client, "EventStream", lambda *a: stream):
            wait = link._session()
        return wait, dict(stream.probes)

    def test_unusable_readings_hand_over_to_home_assistant_and_recover_on_the_same_socket(self):
        link = self.link()
        connector.link_down("hp2")  # as Link.run starts
        steps = [(0, _state())] + [(t, _BAD) for t in range(10, 101, 10)] + [(110, _state()), (120, _state())]
        _wait, fallback = self.play(link, steps)
        self.assertFalse(fallback[0], "a good reading puts the direct link up")
        self.assertFalse(fallback[20], "a short gap keeps it")
        self.assertTrue(fallback[100], "unusable readings for long enough hand over to Home Assistant")
        self.assertFalse(fallback[110], "the next good reading on the same socket takes it back")
        sigs = [(s["signal"]["code"], s["signal"]["active"]) for s in self.hub.ops("signal")]
        self.assertIn(("source_degraded", True), sigs)
        self.assertEqual(sigs[-1], ("source_degraded", False))
        self.assertEqual([r["observed_at"] for r in self.hub.ops("report")], [T0, T0 + 110])

    def test_a_hub_that_takes_no_reports_hands_over_too(self):
        link = self.link()
        connector.link_down("hp2")
        self.hub.down = {"report"}
        steps = [(t, _state(temperatures_c__tank=30 + t / 10)) for t in range(0, 121, 10)]
        _wait, fallback = self.play(link, steps)
        self.assertTrue(fallback[120])
        self.assertEqual(self.hub.ops("report"), [])

    def test_readings_survive_event_and_signal_failures(self):
        link = self.link()
        connector.link_down("hp2")
        self.hub.down = {"event", "signal"}
        steps = [(0, _state(components__compressor=False)), (20, _state()), (40, _state(error=_FAULT)),
                 (60, _state(error=_FAULT, temperatures_c__tank=40)), (80, _state(error=_FAULT))]
        _wait, fallback = self.play(link, steps)
        self.assertFalse(any(fallback.values()), "event and signal failures must not cost the readings")
        self.assertEqual([r["observed_at"] for r in self.hub.ops("report")],
                         [T0, T0 + 20, T0 + 40, T0 + 60, T0 + 80])
        self.assertEqual(self.hub.ops("event"), [])
        # The hub is back: what waited is delivered once, in order.
        self.hub.down = set()
        link.on_state(_state(error=_FAULT), now=T0 + 100)
        link.on_state(_state(error=_FAULT), now=T0 + 110)
        self.assertEqual([(e["kind"], e["observed_at"]) for e in self.hub.ops("event")],
                         [("compressor_start", T0 + 20), ("fault_raised", T0 + 40)])
        self.assertEqual([s["signal"]["code"] for s in self.hub.ops("signal")], ["E27"])

    def test_a_snapshot_retried_after_a_failed_delivery_counts_its_edge_once(self):
        for how in ("the hub refuses", "the call raises"):
            with self.subTest(how=how):
                self.hub.took.clear()
                link = self.link()
                patch = mock.patch.object(ap, "event", _broker_down) if how == "the call raises" else None
                self.hub.down = set(_Hub.ALL)
                link.on_state(_state(components__compressor=False), now=T0)
                if patch:
                    patch.start()
                for i in range(1, 9):  # the same start, again and again, while delivery fails
                    link.on_state(_state(), now=T0 + i * 10)
                if patch:
                    patch.stop()
                self.assertEqual(len(link.compressor_starts), 1)
                self.hub.down = set()
                link.on_state(_state(), now=T0 + 100)
                link.on_state(_state(), now=T0 + 110)
                self.assertEqual([e["kind"] for e in self.hub.ops("event")], ["compressor_start"])
                self.assertNotIn("short_cycling", {s["signal"]["code"] for s in self.hub.ops("signal")})

    def _baseline(self, run):
        """What the hub gets when it never goes away (a separate link, store and hub)."""
        hub, store = _Hub(), self.store
        ap.set_backend(hub)
        self.store = worker.Store(Path(self.tmp.name) / "baseline.json")
        try:
            run(self.link(api_key="k"))
        finally:
            self.store = store
            ap.set_backend(self.hub)
        return hub.took

    def _down_after(self, n, op):
        real = self.hub._call

        def call(o, payload):
            if o == op and len(self.hub.ops(op)) >= n:
                self.hub.down.add(op)
            return real(o, payload)
        self.hub._call = call

    def test_the_event_log_resumes_at_the_first_entry_the_hub_missed(self):
        rest = _fixture("hp1_rest.json")["events"]
        link = self.link(api_key="k")
        with mock.patch.object(worker.Link, "_get", lambda self, *a, **k: rest):
            want = [(e["kind"], e["observed_at"]) for e in self._baseline(lambda l: l.poll_events())]
            self.assertGreaterEqual(len(want), 3)
            self._down_after(2, "event")
            with self.assertRaises(worker.NotDelivered):
                link.poll_events()
            self.assertEqual(len(self.hub.ops("event")), 2)
            del self.hub._call
            self.hub.down = set()
            link.poll_events()
            link.poll_events()
        self.assertEqual([(e["kind"], e["observed_at"]) for e in self.hub.ops("event")], want)

    def test_the_history_backfill_resumes_and_is_done_only_when_complete(self):
        hist = _fixture("hp1_rest.json")["history"]
        t_end = max(s["t"] for s in hist["samples"])
        link = self.link(api_key="k")
        with mock.patch.object(worker.Link, "_get", lambda self, *a, **k: hist), \
                mock.patch.object(worker, "clock", return_value=t_end + 1):
            want = [r["observed_at"] for r in self._baseline(lambda l: l.backfill_history())]
            self.assertGreaterEqual(len(want), 3)
            self._down_after(2, "report")
            with self.assertRaises(worker.NotDelivered):
                link.backfill_history()
            self.assertFalse(self.store.get("hp2").get("history_backfilled"))
            del self.hub._call
            self.hub.down = set()
            link.backfill_history()
            self.assertTrue(self.store.get("hp2").get("history_backfilled"))
            link.backfill_history()
        self.assertEqual([r["observed_at"] for r in self.hub.ops("report")], want)

    def test_the_rest_poller_retries_soon_when_the_hub_missed_entries(self):
        import threading
        link = self.link(api_key="k")
        link.stop_event = _StopAfter(1)
        with mock.patch.object(worker.Link, "_identity", lambda self: {}), \
                mock.patch.object(worker.Link, "poll_events", side_effect=worker.NotDelivered("event log")):
            t = threading.Thread(target=link._rest_loop, daemon=True)
            t.start()
            t.join(10)
        self.assertEqual(link.stop_event.waits, [worker.DELIVERY_RETRY_S])
        self.assertTrue(link.rest_ok)

    def test_backoff_grows_caps_and_resets_after_a_usable_session(self):
        link = self.link()
        waits = []
        with mock.patch.object(client.EventStream, "connect", side_effect=OSError("refused")):
            for _ in range(9):
                waits.append(link._session())
        self.assertEqual(waits, [5, 10, 20, 40, 80, 160, 300, 300, 300])
        wait, _ = self.play(link, [(0, _BAD), (10, _BAD)])  # connected, but nothing usable
        self.assertEqual(wait, 300, "a session with no usable reading doesn't reset the backoff")
        wait, _ = self.play(link, [(20, _state())])
        self.assertEqual(wait, worker.BACKOFF_MIN_S, "a usable session resets it")
        with mock.patch.object(client.EventStream, "connect", side_effect=OSError("refused")):
            self.assertEqual(link._session(), worker.BACKOFF_MIN_S * 2)