# External worker crash recovery

A standalone Go worker consumed Redis Streams and wrote effects to PostgreSQL 14.20. The runner started both stores on private Unix sockets, used a separate Postgres connection to inspect effects, and sent SIGKILL to the worker after its first operation. Redis Streams used a 200 ms claim window. Postgres ran with fsync and synchronous commit on.

| Mode | Trials | Jobs with one effect | Jobs missing an effect | Median kill to observed outcome |
|---|---:|---:|---:|---:|
| Commit before acknowledgment | 12 | 12 | 0 | 202 ms |
| Acknowledgment before commit | 12 | 0 | 12 | 815 ms |

In every commit-first trial, the original effect was visible in Postgres while Redis still held one pending claim. The replacement recorded a second attempt for the same ID and the transaction kept one effect. In every acknowledgment-first trial, Redis had no pending or ready work before the kill and Postgres had no effect. The replacement observed an empty queue through an 800 ms polling window. Its longer observation reflects that window.

The strict mode failed on the acknowledgment-first control. This experiment kills a worker process while both stores survive. It does not measure database crash durability.

```sh
./scripts/reproduce.sh external -trials 12 -json external.json
./scripts/reproduce.sh external -profile ack-first -require-safe
```

[Raw trial evidence](external-arm64.json) · [External worker protocol](../docs/external-worker.md)
