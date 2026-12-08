# Changelog

## 0.1.0b3

- A heat pump's link survives any error, not only the controller's own: for example the hub
  restarting under a report, a signal or an event. Before, one such error ended that controller's
  thread and the heat pump went unreported until the app restarted. A failed reading no longer
  drops the controller's stream either; the next reading retries it.
- The link, the REST poller and the settings reload log errors by type only, never their text.
- The controller's firmware version is retried on the next poll if passing it to the hub fails.