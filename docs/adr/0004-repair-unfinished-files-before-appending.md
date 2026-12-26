---
status: superseded by ADR-0006
---

# Repair unfinished files before appending

A crash leaves a file's last gzip member open, and anything appended after it is unreadable to standard gzip readers. Before first appending to an existing file, a collector therefore checks it: an unfinished file is rewritten with every complete line and replaced atomically, and a file damaged in another way is renamed to `*.corrupt`, because its data may still be recoverable by hand. The result is ordinary gzip JSONL, so downstream readers need no changes and no migration.

## Consequences

- Only one process may write to an output directory: a repair could replace a file another process is still writing. This is documented, not enforced.
- The check reads the whole file, so it runs before the first write, while stream messages are held in memory.

Sources: #8, #9.
