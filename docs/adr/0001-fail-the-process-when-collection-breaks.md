# Fail the whole process when collection breaks

When an endpoint or the WebSocket streamer stops for any reason other than a shutdown request, the collector stops everything and exits with code 1, so systemd's `Restart=` restarts it. The alternative, letting healthy endpoints carry on, was what we had: a crashed endpoint vanished silently while the service looked fine. We accept that one unrecoverable failure briefly interrupts all collection, because a visible restart is better than a gap nobody notices.

The same goes for a stream or endpoint that goes stale: the collector checks its own health and exits, whether or not systemd's watchdog is on. During a long outage it therefore restarts repeatedly.

Sources: #2, #3, #5, #7. Failed writes follow the same rule; see ADR-0006.
