# Binance Collector

Collects market data from Binance and stores it as files for downstream use.

## Collecting

**Collector**:
A service that records Binance market data to files. There are two implementations, Python and Go.

**Stream**:
One Binance WebSocket feed, such as `btcusdt@aggTrade`.
_Avoid_: channel, topic

**Endpoint**:
One Binance REST request that is polled repeatedly.

**Poll**:
One scheduled collection from an endpoint, including its retries.

**Name**:
The unique label a config gives a stream or endpoint; it identifies its output.

**Stale**:
Said of a stream or endpoint that has gone too long without new data.

## Connections

**Handover**:
The planned replacement of a stream connection before Binance's 24-hour limit, with old and new running side by side.
_Avoid_: refresh, seamless reconnect, warm-up, transition

**Overlap**:
The point in a handover when both connections have delivered the same message on a stream.

**Reconnect**:
Dialling again after a connection is lost.

## Files

**Output directory**:
The root of one collector's files; only one collector writes to it.

**Event time**:
When Binance says an event happened. Decides which file a stream message goes in.

**Poll time**:
When a REST response arrived. Decides which file it goes in.

**Rotation**:
Moving to a new file when the formatted date changes.

**Unfinished file**:
A file whose last gzip member was never closed, usually after a crash.

**Repair**:
Making an unfinished file safe to append to, keeping every complete line.

**Corrupt file**:
A file damaged in a way repair can't fix; it is set aside, not deleted.
