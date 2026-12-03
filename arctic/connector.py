"""The hub-facing side: the Home Assistant mapping and ``decode`` for the fallback.

The live values come from each controller's own WebSocket (:mod:`arctic.worker`,
reported with ``source="arctic"``). The hub also reads the hass-macon entities
through the approved mapping and posts them here; while the direct link for
that appliance is healthy this returns nothing, so HA never overwrites the
direct values. Once the link has been down for :data:`FALLBACK_AFTER_S`, or
the controller rejected the token, the HA values are decoded and applied
(design §5.2).
"""
import threading
import time

from bdh_sdk import appliances as ap

from . import decode as dec

TYPE = dec.TYPE
INTEGRATION = "macon"  # hass-macon's domain in Home Assistant
DEVICE_MODEL = "Arctic Controller"
IDENTITY = {"brand": "Arctic", "model": "060ZA/BE"}
FALLBACK_AFTER_S = 60.0

clock = time.monotonic


def _role(domain, match, required=False, help=""):
    return ap.Role(domain, match, required, help)


#: Role id -> the hass-macon entity it binds (``<domain>.<anything>_<match>``).
ROLES = {
    "connected": _role("binary_sensor", "heat_pump_connected", True,
                       help="Whether the controller can talk to the heat pump."),
    "unit_power": _role("binary_sensor", "unit_power"),
    "defrosting": _role("binary_sensor", "defrosting"),
    "active_error": _role("binary_sensor", "active_error"),
    "compressor": _role("binary_sensor", "compressor"),
    "working_mode": _role("sensor", "working_mode", True, help="The selected working mode."),
    "operation": _role("sensor", "operation", True,
                       help="What the unit is doing now (heating, cooling, idle...)."),
    "tank_temperature": _role("sensor", "tank_temperature"),
    "outlet_temperature": _role("sensor", "outlet_temperature"),
    "inlet_temperature": _role("sensor", "inlet_temperature"),
    "outdoor_temperature": _role("sensor", "outdoor_temperature"),
    "supply_temperature": _role("sensor", "supply_temperature"),
    "return_temperature": _role("sensor", "return_temperature"),
    "water_delta_t": _role("sensor", "water_delta_t"),
    "active_setpoint": _role("sensor", "active_setpoint"),
    "compressor_frequency": _role("sensor", "compressor_frequency"),
    "fan_speed": _role("sensor", "fan_speed"),
    "expansion_valve_position": _role("sensor", "expansion_valve_position"),
    "power": _role("sensor", "power", help="Electrical power in W."),
    "thermal_output": _role("sensor", "thermal_output", help="Heat delivered in W."),
    "cop": _role("sensor", "coefficient_of_performance"),
    "cop_source": _role("sensor", "cop_source"),
    "loop_flow": _role("sensor", "loop_flow"),
    "fault_code": _role("sensor", "fault_code"),
}


def mapping():
    return ap.MappingSpec(INTEGRATION, DEVICE_MODEL, roles=dict(ROLES), default_freshness=3600,
                          identity=dict(IDENTITY))


# -- direct-link health, written by the worker ---------------------------------------------------

class _Link:
    __slots__ = ("up", "down_since", "rejected", "identity")

    def __init__(self):
        self.up, self.down_since, self.rejected, self.identity = False, clock(), False, {}


_links = {}
_lock = threading.Lock()


def link_up(key, identity=None):
    with _lock:
        link = _links.setdefault(key, _Link())
        link.up, link.down_since, link.rejected = True, None, False
        if identity:
            link.identity = dict(identity)


def set_identity(key, identity):
    with _lock:
        _links.setdefault(key, _Link()).identity = dict(identity or {})


def link_down(key, rejected=False):
    with _lock:
        link = _links.setdefault(key, _Link())
        if link.up or link.down_since is None:
            link.down_since = clock()
        link.up = False
        link.rejected = link.rejected or rejected


def forget(key=None):
    with _lock:
        if key is None:
            _links.clear()
        else:
            _links.pop(key, None)


def on_fallback(key):
    """Whether ``key``'s values must come from Home Assistant now."""
    with _lock:
        link = _links.get(key)
        if link is None:
            return True  # not one of ours (any more): HA is all there is
        if link.up:
            return False
        return link.rejected or clock() - (link.down_since or 0.0) >= FALLBACK_AFTER_S


def _identity(key):
    with _lock:
        link = _links.get(key)
        return dict(link.identity) if link else {}


def decode(appliance, snapshot):
    identity = _identity(appliance.key)
    if not on_fallback(appliance.key):
        return ap.Decoded(identity=identity)
    values = dec.from_ha(snapshot.states)
    observed = max((st.observed_at for st in snapshot.states.values() if st.observed_at), default=None)
    return ap.Decoded(values=values, observed_at=observed, identity=identity)
