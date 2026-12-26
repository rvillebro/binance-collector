# Fail the whole process when collection breaks

When an endpoint or the WebSocket streamer stops for any reason other than a shutdown request, the collector stops everything and exits with code 1, so systemd's `Restart=` restarts it. The alternative, letting healthy endpoints carry on, was what we had: a crashed endpoint vanished silently while the service looked fine. We accept that one unrecoverable failure briefly interrupts all collection, because a visible restart is better than a gap nobody notices.

Transient REST failures (5xx, 429, timeouts, invalid JSON) are retried, and a single bad stream message is logged and skipped; neither fails the process.

Sources: #2, #3, #5. How write failures should be treated is still open in #7 (A8).
