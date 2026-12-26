# Start a new file instead of repairing old ones

A collector only writes to files it created itself. If the file for a date already exists, it creates the next part: `2026-12-26.jsonl.gz`, then `2026-12-26_002.jsonl.gz`, and so on. This replaces the repair in ADR-0004, which read and sometimes rewrote whole files at startup (about 5 s per 10 MB file on a Raspberry Pi 4) while stream messages piled up in memory. Repairing and joining files is a job for whatever copies the data, not for the collector.

A failed write follows the same rule. What reached the disk may be cut off anywhere, so the file is abandoned and the process fails (ADR-0001). The restarted collector then starts new files.

## Consequences

- Every restart creates a new part, even after a clean stop, so readers must look for all parts of a date: `2026-12-26*.jsonl.gz`.
- After a crash, the part being written stays unfinished. Its lines are readable, but gzip tools report an unexpected end of file and the last line may be cut off. Drop that line before joining parts.
- Two processes writing to the same output directory get separate parts instead of destroying each other's data.
- A full disk stops all collection until there is space again.
