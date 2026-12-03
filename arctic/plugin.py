from bdh_sdk import PluginSpec

from .config import SETTINGS

# A connector that holds its own read connection (design §5.2): each Arctic
# Controller's integration WebSocket on the LAN, with the hass-macon entities
# in Home Assistant as the fallback the hub reads through the mapping. It
# never writes to a controller. No pages, so it runs headless (no Django).
spec = PluginSpec(
    id="arctic",
    app="arctic",
    kind="connector",
    headless=True,
    startup="arctic.worker.start",
    appliance_types=("heat_pump/1",),
    connector="arctic.connector",
    permissions=("appliances.report",),
    settings=SETTINGS,
    lifecycle="always",
    network="lan",
    memory_mb=64,
)
