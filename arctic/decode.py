"""Arctic Controller state (or the hass-macon entities) -> ``heat_pump/1`` values.

Pure functions, no I/O. Field names follow the controller's integration
snapshot (``/api/v1/events``, ``/api/v1/state``): ``state.temperatures_c``,
``state.readings``, ``state.setpoints_c``, ``state.components``,
``state.error``. ``operation`` is the controller's live operation, never
inferred from the selected mode (the mode register goes stale in Auto).
"""
import math

TYPE = "heat_pump/1"

# Older controllers used these names for the same working modes (hass-macon).
LEGACY_MODES = {
    "floor_heating": "heating",
    "fan_coil_heating": "freeze_protection",
    "mode_2": "freeze_protection",
    "auto": "hot_water_cooling",
}
OPERATIONS = ("off", "idle", "heating", "cooling", "defrost", "freeze_protection", "fault", "unknown")

_MISSING = {"", "unavailable", "unknown", "none", "null", "nan"}


def num(value):
    """A finite float, or None (bools, text and NaN are not numbers)."""
    if isinstance(value, bool) or value is None:
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _bool(value):
    return value if isinstance(value, bool) else None


def normalize_mode(mode):
    mode = mode if isinstance(mode, str) and mode else "unknown"
    return LEGACY_MODES.get(mode, mode)


def operation_of(mode, operation, defrosting):
    """The live operation: ``defrost`` while defrosting, ``freeze_protection`` for its pump run."""
    if defrosting:
        return "defrost"
    op = operation if isinstance(operation, str) and operation else "unknown"
    if normalize_mode(mode) == "freeze_protection" and op in ("heating", "idle"):
        return "freeze_protection"
    return op


def setpoint_kind(mode, operation):
    """Which setpoint the unit works to (hass-macon's rule); None for modes 3/4 and unknown."""
    mode = normalize_mode(mode)
    if mode in ("cooling", "hot_water"):
        return mode
    if mode in ("heating", "freeze_protection"):
        return "heating"
    if mode == "hot_water_cooling":
        return "cooling" if operation == "cooling" else "hot_water"
    return None


def fault_of(state):
    """The active fault as a dict (code, name, description, severity, help_url), or None."""
    error = state.get("error") if isinstance(state, dict) else None
    if not isinstance(error, dict) or not error.get("active"):
        return None
    code = error.get("code")
    code = str(code).strip() if code not in (None, "") else "unknown"
    return {
        "code": code[:40],
        "name": str(error.get("name") or "")[:200],
        "description": str(error.get("description") or "")[:500],
        "severity": str(error.get("severity") or ""),
        "help_url": error.get("help_url") if isinstance(error.get("help_url"), str) else "",
    }


def cop_source(readings):
    if readings.get("perf_fallback") is True:
        return "fallback"  # an external sensor is failing; the unit's own probes are used
    src = readings.get("perf_source")
    return src if isinstance(src, str) and src else None


def from_state(state):
    """``heat_pump/1`` values from a snapshot's ``state`` (the link itself is up)."""
    state = state if isinstance(state, dict) else {}
    comps = state.get("components") or {}
    temps = state.get("temperatures_c") or {}
    sets = state.get("setpoints_c") or {}
    rd = state.get("readings") or {}
    mode = normalize_mode(state.get("mode"))
    defrosting = bool(state.get("defrosting"))
    op = operation_of(mode, state.get("operation"), defrosting)
    kind = setpoint_kind(mode, op)
    fault = fault_of(state)
    return {
        "online": bool(state.get("connected")),
        "working_mode": mode,
        "operation": op,
        "compressor_on": _bool(comps.get("compressor")),
        "compressor_hz": num(rd.get("compressor_frequency_hz")),
        "supply_temp": num(rd.get("supply_c")),
        "return_temp": num(rd.get("return_c")),
        "delta_t": num(rd.get("delta_t")),
        "inlet_temp": num(temps.get("inlet")),
        "outlet_temp": num(temps.get("outlet")),
        "tank_temp": num(temps.get("tank")),
        "outdoor_temp": num(temps.get("outdoor_ambient")),
        "setpoint": num(sets.get(kind)) if kind else None,
        "power_w": num(rd.get("power_w")),
        "heat_out_w": num(rd.get("thermal_w")),
        "cop": num(rd.get("cop")),
        "cop_source": cop_source(rd),
        "flow_lpm": num(rd.get("flow_lpm")),
        "fan_rpm": num(rd.get("fan_rpm")),
        "eev_steps": num(rd.get("primary_eev")),
        "defrost_on": defrosting,
        "fault_codes": [fault["code"]] if fault else [],
    }


# -- the controller's 30 s history (REST), for the one-time backfill ---------------------------------

def _deci(value):
    v = num(value)
    return None if v is None else round(v / 10.0, 1)


def from_history_sample(sample):
    """Values from one ``/api/heatpump/temperature-history`` sample (deci-°C)."""
    return {
        "online": _bool(sample.get("conn")),
        "compressor_on": _bool(sample.get("run")),
        "inlet_temp": _deci(sample.get("in")),
        "outlet_temp": _deci(sample.get("out")),
        "tank_temp": _deci(sample.get("tank")),
        "outdoor_temp": _deci(sample.get("air")),
        "setpoint": _deci(sample.get("set")),
        "power_w": num(sample.get("p")),
        "heat_out_w": num(sample.get("q")),
        "cop": num(sample.get("cop")),
    }


# -- Home Assistant fallback (hass-macon entities, through the hub's mapping) ------------------------

def _ha_raw(states, role):
    st = states.get(role)
    if st is None or st.state is None:
        return None
    if isinstance(st.state, str) and st.state.strip().lower() in _MISSING:
        return None
    return st.state


def _ha_bool(states, role):
    raw = _ha_raw(states, role)
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, str) and raw.lower() in ("on", "off", "true", "false"):
        return raw.lower() in ("on", "true")
    return None


def _ha_num(states, role):
    return num(_ha_raw(states, role))


def _ha_temp(states, role):
    v = _ha_num(states, role)
    st = states.get(role)
    unit = (st.attributes or {}).get("unit_of_measurement") if st is not None else None
    if v is not None and unit == "°F":
        v = round((v - 32.0) * 5.0 / 9.0, 2)
    return v


def _ha_watts(states, role):
    v = _ha_num(states, role)
    st = states.get(role)
    unit = (st.attributes or {}).get("unit_of_measurement") if st is not None else None
    return v * 1000.0 if v is not None and unit == "kW" else v


def _ha_str(states, role):
    raw = _ha_raw(states, role)
    return raw.strip() if isinstance(raw, str) else None


def from_ha(states):
    """``heat_pump/1`` values from the mapped hass-macon entities (``{role: RoleState}``)."""
    connected = _ha_bool(states, "connected")
    mode_raw = _ha_str(states, "working_mode")
    mode = normalize_mode(mode_raw) if mode_raw else None
    defrosting = _ha_bool(states, "defrosting")
    op_raw = _ha_str(states, "operation")
    op = operation_of(mode, op_raw, bool(defrosting)) if (op_raw or defrosting) else None
    fault = _ha_str(states, "fault_code")
    active = _ha_bool(states, "active_error")
    if fault is None or fault.lower() in ("ok", "none"):
        fault_codes = [] if active is not True else ["unknown"]
    else:
        fault_codes = [fault[:40]]
    return {
        "online": connected,
        "working_mode": mode,
        "operation": op,
        "compressor_on": _ha_bool(states, "compressor"),
        "compressor_hz": _ha_num(states, "compressor_frequency"),
        "supply_temp": _ha_temp(states, "supply_temperature"),
        "return_temp": _ha_temp(states, "return_temperature"),
        "delta_t": _ha_num(states, "water_delta_t"),
        "inlet_temp": _ha_temp(states, "inlet_temperature"),
        "outlet_temp": _ha_temp(states, "outlet_temperature"),
        "tank_temp": _ha_temp(states, "tank_temperature"),
        "outdoor_temp": _ha_temp(states, "outdoor_temperature"),
        "setpoint": _ha_temp(states, "active_setpoint"),
        "power_w": _ha_watts(states, "power"),
        "heat_out_w": _ha_watts(states, "thermal_output"),
        "cop": _ha_num(states, "cop"),
        "cop_source": _ha_str(states, "cop_source"),
        "flow_lpm": _ha_num(states, "loop_flow"),
        "fan_rpm": _ha_num(states, "fan_speed"),
        "eev_steps": _ha_num(states, "expansion_valve_position"),
        "defrost_on": defrosting,
        "fault_codes": fault_codes,
    }
