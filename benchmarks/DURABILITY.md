# Redis crash and rollback benchmark

Seven profiles ran seven trials each on an Apple M4 with 16 GB RAM, Go 1.25.4, and Redis 8.2.3. Each trial staged 120 accepted jobs in two waves, with 20 jobs in each state at the crash boundary. The six states were ready, leased before an effect, leased after an effect, delayed retry, completed, and dead lettered.

[Raw 49-trial data](durability-arm64.json) · [Small-wave every-second AOF data](everysec-small-arm64.json)

## Results

Counts and latencies are medians of seven trials. Redis enqueue p95 is the median of trial p95s and measures the individual enqueue call. It excludes the journal sync and batch-level wait. Restart measures SIGKILL through the first successful ping. Recovery measures reconciliation and draining after the ping.

| Profile | Missing at restart | Re-admitted | Missing after recovery | Duplicate effects | Redis enqueue p95 | Restart | Recovery |
|---|---:|---:|---:|---:|---:|---:|---:|
| Volatile | 120 | 0 | 120 | 0 | 0.116 ms | 107 ms | 2 ms |
| AOF every second | 0 | 0 | 0 | 0 | 0.167 ms | 107 ms | 393 ms |
| AOF always | 0 | 0 | 0 | 0 | 4.173 ms | 108 ms | 783 ms |
| AOF every second + batch WAITAOF | 0 | 0 | 0 | 0 | 0.165 ms | 108 ms | 239 ms |
| Checkpoint rollback | 60 | 0 | 60 | 0 | 4.187 ms | 107 ms | 426 ms |
| Rollback + replay with Redis dedupe | 60 | 60 | 0 | 20 | 4.174 ms | 107 ms | 1,786 ms |
| Rollback + replay with independent dedupe | 60 | 60 | 0 | 0 | 4.153 ms | 107 ms | 1,483 ms |

The batch WAITAOF added a median **682 ms** before the crash boundary, ranging from 246 to 1,066 ms. It also let more time elapse on existing leases, so the difference in recovery time is partly attributable to the longer pre-crash wait.

All seven rollback-and-replay runs with Redis deduplication duplicated 20 effects each. The external effects had already happened, but their dedupe receipts disappeared with the rolled-back queue state. Keeping deduplication at the independently journaled receiver suppressed 30 replays per trial, including replays of jobs abandoned after an effect. Reconciliation finished with zero missing jobs and zero duplicates.

The every-second AOF profile lost no accepted jobs in the measured seven 120-job trials or a follow-up of 15 24-job trials. One earlier exploratory 24-job run lost four accepted entries. The test targets just the Redis process with SIGKILL. Kernel caches and the separate journals stay available, so these runs cannot establish power-loss durability. The rollback profiles select an older copied AOF directory explicitly and do not estimate production recovery point objectives.

## Reproduce

```sh
go run . durability -trials 7 -jobs-per-wave 60 -json durability.json
go run . durability -profile aof-everysec -trials 15 -jobs-per-wave 12 -json everysec-small.json
```

The harness owns the Redis instances and enables no TCP listener. The independent admission and effect journals are fixture files outside the restored Redis directory. Real services need equivalent durable admission data and an idempotency contract at the system applying the effect. See [Redis persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/) and [WAITAOF](https://redis.io/docs/latest/commands/waitaof/).
