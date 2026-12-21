# Queue Recovery

Queue Recovery is a fault and conformance harness for job queues. It can compare Redis Streams and NATS JetStream under the same delivery failures, test Redis crash and rollback recovery, and gate changes against a paired benchmark baseline.

Queue Recovery runs a real Redis-backed webhook queue against a local HTTP receiver. It applies a repeatable load and fault schedule, then measures how long jobs wait and how long the backlog takes to reach terminal states. A separate effect ledger checks whether accepted jobs were applied exactly once.

The harness is distributed as a single Go binary. Crash probes start real worker processes, kill one with SIGKILL, and verify that a surviving session reclaims its jobs.

## Open the workbench

[Visit the project site](https://rakshit-gen.github.io/queue-recovery/) or [open the workbench](https://rakshit-gen.github.io/queue-recovery/workbench.html) or run the same interface from the release binary.

```sh
go run . web
```

The workbench contains recovery timelines, queue monitoring, a job inspector, dead-letter selection, a retry simulator, and broker benchmark evidence. It can import a saved report locally. To produce a report with per-job attempt events, run `./scripts/run-local.sh -policy fair -job-ledger -json run.json`. See the [design and interaction notes](docs/frontend-design.md).

## Reproduce the missing-effect failure

On a machine with Go, Redis and PostgreSQL installed, run:

```sh
./scripts/reproduce.sh
```

The demo launches a separately compiled Redis Streams worker with a Postgres effect ledger. It kills the process between its first and second operations. Commit-first replay leaves one effect. The acknowledgment-first control leaves the broker empty and the effect absent. Add `external -profile ack-first -require-safe` to make that failure exit nonzero.

## Run it

Requires Go 1.25.4, Bash, and Redis 7 or newer. The local wrapper starts an isolated Redis on a temporary Unix socket and cleans it up when the command exits.

```sh
./scripts/run-local.sh -list
./scripts/run-local.sh -scenario noisy-tenant -trials 3 -json noisy.json -html noisy.html
./scripts/run-local.sh -scenario worker-crash -policy fair -enforce
./scripts/run-local.sh -suite -trials 3 -json suite.json -html suite.html
./scripts/run-local.sh test
```

Open the HTML report locally. It includes policy comparisons, per-tenant wait and delivery latency, queue timelines, failed gates, and worker events. It works offline. To render saved data again, run `go run . -from-json suite.json -html suite.html`.

The process exits nonzero for a broken invariant. Add `-enforce` to make gate misses fail the command as well. A comparison run without enforcement can capture a passing policy and a failing baseline in the same report. The local wrapper can be replaced with `go run . -redis redis://127.0.0.1:6379/0` against a dedicated test instance. Redis and the runner should share a clock for timing comparisons. Use the wrapper to reproduce the published numbers.

## Compare broker delivery contracts

The engine suite runs against real Redis Streams and NATS JetStream servers. It provisions private brokers locally and drives each adapter through the same publish, pull, acknowledge, and inspection contract. Run it with Redis 7+ and a JetStream-capable NATS server on your machine.

```sh
GOBIN="$PWD/.engine-tools" go install github.com/nats-io/nats-server/v2@v2.12.4
go run . engines -nats-server "$PWD/.engine-tools/nats-server" \
  -trials 7 -jobs 900 -rates 300,1500 -json engines.json
go run . engines -engine redis-streams-fenced -jobs 150 -rates 300 -require-fencing
go run . engines -verify engines.json
```

| Probe | Evidence required |
|---|---|
| Worker dies after an effect | A child process commits to a separate fsynced HTTP sink and is killed before acknowledging. A replacement sees the same ID and the sink suppresses its replay. |
| Old owner acknowledges after a handoff | A second worker receives the same ID. The first worker deliberately acknowledges before any effect, then the second worker leaves. A third worker checks whether work survives. The probe runs with distinct and reused consumer names. |
| Sustained open-loop load | Every acknowledged publication reaches the effect ledger and a confirmed acknowledgment. The report includes publish latency, schedule slip, and end-to-end p95. |
| Temporary dependency blackout | Consumers skip effects and acknowledgments during the blackout. The broker must redeliver the accepted IDs, and the report measures how long old work takes to drain. |

The guarded Streams adapter captures the pending-entry delivery count in the same Lua operation that claims a message. It checks the consumer, delivery count and live idle window in the same operation as settlement. The check also works when two sessions use the same consumer name. Applications still need an idempotency contract at their actual side-effect destination because a worker can die after applying an effect.

The stale-ack probe deliberately violates application processing order to expose the acknowledgment contract. Native behavior is recorded as a control and the command can run with stricter fencing requirements using `-require-fencing`. See the [cross-engine benchmark and its limits](benchmarks/ENGINES.md) and the [adapter contract](docs/engine-contract.md).

## Test an external worker

The [external worker protocol](docs/external-worker.md) runs a user-supplied executable as a separate process. It sends the fixture endpoints and run ID over stdin and reads a checkpoint signal. The harness reconciles Redis consumer-group state against Postgres through an independent connection. The included example is a separate Redis Streams consumer and does not import the harness or its adapter.

```sh
./scripts/reproduce.sh external -trials 12 -json external.json
./scripts/reproduce.sh external -profile safe -require-safe
```

Both stores are disposable and use Unix sockets. The PostgreSQL server is started with fsync and synchronous commit enabled. When PostgreSQL binaries are outside PATH, pass `-pg-bin "$(pg_config --bindir)"`. The command needs `initdb` and `postgres` from the same installation and must run as a user who can start Postgres. See the [external worker benchmark](benchmarks/EXTERNAL.md).

## Kill a replicated JetStream leader

```sh
go run . failover -nats-server "$PWD/.engine-tools/nats-server" \
  -trials 7 -jobs 60 -json failover.json
```

The harness starts three separate NATS processes, provisions a file-backed stream and durable consumer with three replicas, then kills the actual stream leader during a burst of publishes. It verifies recovery of an abandoned delivery, reconciles every confirmed publication, and reports unconfirmed IDs that nevertheless appeared in the effect ledger. See the [failover benchmark](benchmarks/FAILOVER.md).

## Redis durability and rollback

```sh
go run . durability -trials 7 -jobs-per-wave 60 -json durability.json
go run . durability -profile rollback-reconciled -jobs-per-wave 12
```

The durability command owns its own Redis processes and temporary AOF directories. It stages two waves of accepted work, with ready jobs, delayed retries, abandoned leases, completed effects, and dead letters. It kills Redis with SIGKILL and either restarts from the same files or restores an older AOF checkpoint. A separate fsynced admission journal supplies the expected IDs, and an independent, fsynced effect journal records actual applications and duplicates.

| Profile | Experiment |
|---|---|
| `volatile` | Restart Redis with persistence disabled. All accepted entries should disappear. |
| `aof-everysec` | Restart the same AOF after SIGKILL, without a final flush barrier. Observes any loss. |
| `aof-always` | Compare every staged queue state before and after restart with per-write fsync. |
| `aof-waitaof` | Use every-second fsync with a batch barrier on the same connection before SIGKILL. |
| `rollback-only` | Restore the AOF checkpoint taken between the two waves. The second wave should disappear. |
| `rollback-redis-dedupe` | Re-admit lost jobs from the journal. Dedupe lives in the Redis state that was rolled back, so some external effects repeat. |
| `rollback-reconciled` | Re-admit the same jobs and dedupe at the independent effect sink. All work should reach a terminal state with no repeated effect. |

The last four profiles that use a flush barrier or take a checkpoint require Redis 7.2+ for [WAITAOF](https://redis.io/docs/latest/commands/waitaof/). Each profile checks its expected outcome. The loss and duplicate controls succeed only when they demonstrate that failure. Restoring a selected checkpoint models an explicit queue-storage rollback. It does not emulate a disk losing power, replica failover, or rollback of both journals.

See the [durability benchmark](benchmarks/DURABILITY.md) for measured restart times, enqueue latency, losses, and replay counts.

## Compare two benchmark runs

```sh
go run . compare -before baseline.json -after candidate.json -json comparison.json
```

Comparison uses the load/fault suite reports. It pairs runs by scenario, policy, and seed, and rejects different scenario definitions, incomplete reports, and mismatched trial sets. A correctness failure, increased dead-letter count, loss of a metric, or passing gate that starts failing makes the comparison exit nonzero. It also evaluates the median paired timing change for backlog drain, overall p95 delivery, and per-tenant post-restore queue p95. By default each metric gets an allowance of the larger of 25 ms and 20% of its baseline median. Use `-noise-floor-ms` and `-max-relative-pct` to set them. Run both reports on the same hardware and Redis setup for meaningful timings.

## Scenarios

| Scenario | Fault | What to inspect |
|---|---|---|
| [Slow receiver](scenarios/slow-receiver.json) | Receiver returns delayed 503s during a burst | Fresh queue wait versus clearing the original backlog |
| [Noisy tenant](scenarios/noisy-tenant.json) | One tenant bursts and receives delayed 429s | Whether quiet and steady traffic can get first attempts while the busy queue grows |
| [Deadline pressure](scenarios/deadline-pressure.json) | One tenant's HTTP responses arrive later than the worker deadline | Whether client timeouts exhaust workers and how healthy traffic recovers |
| [Worker crash](scenarios/worker-crash.json) | One process dies after the receiver commits an effect but before it responds | Reclaim through lease expiry, replay without a second effect, and process replacement |
| [Retry exhaustion](scenarios/retry-exhaustion.json) | One tenant's jobs repeatedly get 503s beyond their attempt budget | Bounded retries, dead-letter accounting, and successful completion for the other tenant |

Copy a bundled JSON file and pass the new path via `-scenario ./your-scenario.json`. Each load phase sets a start, an end, and a rate per tenant. Faults can target one tenant or the whole receiver. Each trial sets worker count, process count, HTTP timeout, lease length, attempt ceiling, measurement start, and test limits. The runner rejects overlapping faults for a tenant and emits the full configuration used in each saved report.

| Policy | Retry timing and admission | Ready queues |
|---|---|---|
| `fixed` | Fixed 40 ms delay | Shared FIFO |
| `budgeted-fifo` | Seeded exponential jitter up to 1.2 s, at most four due retries promoted per 20 ms tick | Shared FIFO |
| `budgeted` | Same jitter and promotion cap | Separate fresh and retry lanes, with a retry preference on every fourth claim per worker |
| `fair` | Same jitter and promotion cap | Round-robin fresh lanes by tenant and a shared retry lane, with the same retry preference |

The jitter seed is paired across policies and policy order rotates between trials. The receiver, Redis, and OS schedule wall-clock work, so replaying a seed reproduces per-job retry jitter. Timing and exact claim order can vary.

## Queue lifecycle

1. The producer submits jobs on the configured open-loop schedule. Redis records acceptance and inserts each ID into its ready list in one operation.
2. A worker claims a job, incrementing its generation and attaching a lease. An acknowledgment or retry only changes state if the generation matches and the lease is live.
3. Failure schedules a delayed retry or puts the job into the dead-letter ledger. On lease expiry, the scheduler reclaims the job and applies the same attempt ceiling. Due retries are promoted to the policy's ready queue.
4. The receiver atomically records an idempotency receipt and increments a separate effect counter. Repeated deliveries return success without incrementing the counter again.
5. After workers stop, reconciliation verifies acceptance, queue membership, terminal states, and application effects by job ID. A dead letter is a terminal outcome with its own limit. A missing job or an effect without a successful acknowledgment is an invariant violation.

In the crash scenario, the receiver holds a response after applying the effect, then the runner kills the delivering worker process and restarts it after the configured delay. The scenario requires a lease expiry and replay of the targeted job. Integration tests also attempt to settle both an expired lease and an old generation while its replacement lease is active.

## Metrics and limits

- **Queue wait** runs from Redis acceptance to first claim. Reports split p95 around the configured recovery measurement point, per tenant.
- **Backlog drain** runs from the measurement point to the last terminal transition for jobs scheduled before it. Jobs already terminal contribute zero. Dead letters count as terminal and are shown separately.
- **Delivery latency** runs from Redis acceptance to a successful acknowledgment. Dead letters are excluded from delivery percentiles and remain visible in counts and gate failures.
- **Goodput** counts successful acknowledgments in the first second after the measurement point. The JSON also reports client deadline expirations, lease expirations, stale settlements, effect replays, and p95 enqueue schedule slip.
- **Timeline** samples queue state about every 100 ms. In the shared FIFO variants the primary ready-list count includes promoted retries. Sampled peaks can miss shorter spikes.

Gates are examples for the fixtures, including the slow-receiver quiet-tenant threshold chosen after the original pilot. This is a reliability harness for a reference queue. The reference queue suite uses an in-memory Redis fixture. The separate durability, failover and external worker commands cover different contracts. Redis replica failover and host or disk failure remain outside this coverage. Tenant rotation only applies to first attempts and cannot preempt in-flight requests. The receiver and the queue share the Redis instance, which allows an atomic effect-and-receipt operation in the fixture.

See the [benchmark report](benchmarks/RESULTS.md) for measurements and raw data. The scenarios draw on [Metastable Failures in the Wild](https://www.usenix.org/conference/osdi22/presentation/huang-lexiang), [Amazon's retry guidance](https://d1.awsstatic.com/builderslibrary/pdfs/timeouts-retries-and-backoff-with-jitter.pdf), and [SQS fair queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-fair-queues.html).

## Build a release

```sh
./scripts/release.sh v0.1.0
```

The resulting archives in `dist/v0.1.0/` include the runner and companion worker for Linux and macOS on amd64 and arm64, plus a SHA-256 manifest. Runtime test commands still require the brokers and databases they exercise.
