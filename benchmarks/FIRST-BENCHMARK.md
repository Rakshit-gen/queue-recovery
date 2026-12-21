# Local queue recovery benchmark

Five runs per policy, seeds 42–46. Each run offered 900 jobs to 12 workers. The receiver failed requests for three seconds, while the busy tenant added load. Redis 8.2.3, the Go 1.25.4 runner, and the receiver ran on one Apple M4 machine with 16 GB RAM. Redis used a Unix socket with persistence disabled, and webhook delivery used loopback HTTP.

```sh
./scripts/run-local.sh -trials 5 -json benchmarks/local-arm64.json
```

Each timing column gives the median across five runs. Queue wait covers fresh jobs submitted after the receiver recovered. Delivery latency covers all completed jobs throughout the run.

| Policy | Quiet queue p95 | Busy queue p95 | Backlog drain | Delivery p95 | Completions in first second after restore | Gate passes |
|---|---:|---:|---:|---:|---:|---:|
| Fixed retry, shared FIFO | 1,233 ms | 1,231 ms | 1,698 ms | 3,559 ms | 425 | 0/5 |
| Budgeted retry, shared FIFO | 1,200 ms | 1,193 ms | 2,018 ms | 3,735 ms | 425 | 0/5 |
| Budgeted retry, separate lanes | 792 ms | 786 ms | 2,217 ms | 4,044 ms | 430 | 5/5 |

The separate lanes lowered the quiet tenant's p95 wait by **36%** versus fixed retries. Backlog drain took **31% longer**, and end-to-end p95 across all jobs increased by **14%**. Compared with the same retry budget on a single FIFO, the separate lanes lowered quiet-tenant wait by 34%. Total attempts had the same median across all policies (1,330), so this experiment shows changed scheduling rather than reduced aggregate retry work.

All **13,500 accepted jobs** had one effect and one acknowledgment, with zero pending jobs at the end of their trial. Each trial exercised 32 replays after an effect had already been applied, for 480 replays across the experiment. Per-run p95 submission schedule slip was at most 1 ms.

For the separate-lane policy, quiet p95 ranged from 787 to 796 ms and backlog drain ranged from 2,079 to 2,237 ms. For fixed retry, the respective ranges were 1,230–1,262 ms and 1,690–1,729 ms. The gate uses limits of 1,000 ms for quiet p95 and 3,500 ms for backlog drain. The quiet threshold was chosen after inspecting a pilot run.

These are timings for one synthetic workload with a bounded HTTP worker pool. The separate lanes prioritize fresh work for both tenants. They do not isolate tenants from one another. The fixture does not measure production capacity, network failures, host failures, or the behavior of an existing queue service.

[Raw per-trial data](local-arm64.json)
