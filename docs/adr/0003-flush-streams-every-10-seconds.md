# Flush streams at most every 10 seconds

Unflushed gzip output is lost in a crash, but every flush makes compression worse. Streams flush at most every 10 s, so a crash loses about the last 10 s; REST flushes every response, because polls are infrequent. This applies to both collectors.

## Considered Options

File size compared with no flushing, from one minute of 8 live `@depth` streams (a short sample, so rough). Thin streams suffer most:

| Flush | All streams | Thinnest stream |
|---|---|---|
| every message | +10% | +51% |
| every 1 s | +7% | +41% |
| **every 10 s** | **+1%** | **+9%** |
| every 30 s | about 0% | +1% |

## Consequences

- There is no timer: on a quiet stream, data written since the last flush waits for the next message or for close.
- In Go, the first write after opening a file always flushes. Stream health is judged by successful writes, and a write that is only buffered can't fail, so a full disk could otherwise look healthy.

Sources: #8, #10.
