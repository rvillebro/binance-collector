# Keep only the Python collector

We had two collectors meant to be interchangeable: this one and a faster Go port. They kept drifting apart, and every fix had to be made twice, so we removed the Go one. It used less CPU and memory, but the Python collector already has far more capacity than we need, even on a Raspberry Pi 4.

## Considered Options

Measured on a Raspberry Pi 4 (4 GB), replaying 26 real `@depth` streams from a local fake server, in runs of under a minute. "Lag" is from the server sending a message to the collector having written it. Our load is about 20 messages/s.

| | Python | Go |
|---|---|---|
| CPU at 20 messages/s (one core) | 4% | 1% |
| p99 lag at 20 messages/s | 55 ms | 7 ms |
| CPU at 1,000 messages/s (one core) | 69% | 38% |
| 3,000 messages/s | falls behind | keeps up |
| Memory, streams | 72 MB | 25 MB |
| Memory, REST (26 endpoints) | 137 MB | 50 MB |

## Consequences

- Python falls behind at roughly 1,500 messages/s on a Pi 4. Reconsider if the load gets near that; lowering the gzip level from 9 to 6 comes first, as it cut CPU at 1,000 messages/s from 69% to 43%.
- The Go code is in the git history, last at commit a937cfe.
