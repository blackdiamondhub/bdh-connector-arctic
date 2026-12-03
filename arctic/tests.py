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
