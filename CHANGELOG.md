# Changelog

## 0.1.0b3

- A heat pump's link survives any error, not only the controller's own: for example the hub
  restarting under a report, a signal or an event. Before, one such error ended that controller's
  thread and the heat pump went unreported until the app restarted.
- A reading the hub doesn't take, or one that can't be decoded, no longer counts as a live link:
  after 30 seconds without a usable reading Home Assistant's readings take over, and the next good
  reading on the same connection takes the link back. Event and signal failures never hold back
  the readings.
- An event the hub doesn't take waits and is sent when the hub is back, counted once: a retried
  reading no longer counts the same compressor start twice (which could raise a false
  short-cycling alert).
- The controller's event log and the 14-day history backfill resume where the hub stopped taking
  them, instead of skipping the rest; the backfill is marked done only when it is complete.
- The reconnect backoff resets only after a session with a usable reading.
- The link, the REST poller and the settings reload log errors by type only, never their text.
- The controller's firmware version is retried on the next poll if passing it to the hub fails.