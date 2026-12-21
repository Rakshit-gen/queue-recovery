# Cross-engine queue conformance

This benchmark runs the same delivery probes against Redis Streams, a guarded Redis Streams adapter, and NATS JetStream. It uses an independent effect ledger and broker-side pending counts so a successful acknowledgment by itself does not count as successful delivery.

[Raw trial data and experiment plan](engines-arm64.json)

## Where the delivery contracts differ

Seven rounds covered each adapter, with a distinct-consumer and reused-consumer handoff in every round.

| Adapter | Process kills recovered | Obsolete acknowledgments accepted | Jobs retired before any effect | Worker-kill to redelivery, median |
|---|---:|---:|---:|---:|
| Redis Streams native | 7/7 | 14/14 | 14 | 195.49 ms |
| Redis Streams guarded | 7/7 | 0/14 | 0 | 194.98 ms |
| NATS JetStream native | 7/7 | 14/14 | 14 | 198.94 ms |

**Process crash after applying an effect.** The worker reached an HTTP sink that fsynced an effect, then sent a readiness signal without acknowledging. The controller killed that actual process. All 21 trials observed a redelivery of the same ID, exactly one application effect, and exactly one suppressed replay.

**Obsolete acknowledgment after a handoff.** Worker A received a job and did no work. After the 200 ms acknowledgment window, worker B received it. The harness then deliberately made A acknowledge the job before any effect and closed B. Both native adapters retired the job and reported zero pending work. A third worker could no longer receive it. The guarded adapter rejected A's acknowledgment in every trial, including when B reused A's consumer name. A third worker performed the effect and acknowledged the job.

This is an intentional application-order violation used to compare broker behavior. It is not an engine data-loss claim for a correctly ordered consumer. JetStream documents that a broker can accept a late acknowledgment after redelivery. [JetStream consumer documentation](https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/consumers.md)

The guarded Redis implementation uses an atomic claim operation to capture the pending delivery generation. Its settlement operation compares the owner, delivery generation, and lease age before calling XACK. It assumes all settlers for the group use the guard and no administrator rewrites pending delivery counts. The guard controls broker acknowledgment. The effect receiver still needs durable idempotency. [Redis XAUTOCLAIM](https://redis.io/docs/latest/commands/xautoclaim/) · [Redis XPENDING](https://redis.io/docs/latest/commands/xpending/) · [Redis XACK](https://redis.io/docs/latest/commands/xack/)

## Load and dependency blackout

84 trials offered **75,600 jobs**, with eight worker sessions and 900 jobs per trial. Every job reached the in-process effect ledger and a confirmed acknowledgment. The blackout fixtures recorded 8,185 delivery attempts that skipped effects and acknowledgments. Afterward, every accepted ID reconciled and every group drained.

Each value below is a median of seven trials. Delivery p95 starts at scheduled submission and ends at confirmed acknowledgment. Drain starts at the end of the blackout and ends at the last acknowledgment for a job scheduled before it ended.

| Adapter | Offered jobs/s | Steady p95 | Blackout p95 | Backlog drain after blackout |
|---|---:|---:|---:|---:|
| Redis Streams native | 300 | 2.70 ms | 202.82 ms | 199.03 ms |
| Redis Streams guarded | 300 | 2.88 ms | 201.99 ms | 200.44 ms |
| NATS JetStream native | 300 | 1.19 ms | 200.93 ms | 197.57 ms |
| Redis Streams native | 1,500 | 2.12 ms | 207.67 ms | 199.49 ms |
| Redis Streams guarded | 1,500 | 2.24 ms | 207.55 ms | 199.97 ms |
| NATS JetStream native | 1,500 | 0.44 ms | 200.35 ms | 199.64 ms |

The blackout lasted 250 ms at 300 jobs/s and 200 ms at 1,500 jobs/s. Redelivery eligibility was 200 ms in both cases. These are harness timings rather than engine capacity measurements. Redis used a Unix socket and JetStream used loopback TCP. Streams polled with one-entry reads. JetStream requested one message at a time with an explicit, server-confirmed acknowledgment. Both were single-node and memory-backed. The load fixture used an in-process ledger. Only the targeted process-crash probe used an fsynced HTTP sink.

## Reproduce and audit

Tested on Apple M4 with 16 GB RAM, Go 1.25.4, Redis 8.2.3 and NATS 2.12.4. Seven rounds rotated adapter order. The report's experiment plan records the flags used for the measured run. It was attached to the raw results after the run, when the offline verifier gained required-plan validation.

```sh
GOBIN="$PWD/.engine-tools" go install github.com/nats-io/nats-server/v2@v2.12.4
go run . engines -nats-server "$PWD/.engine-tools/nats-server" \
  -trials 7 -jobs 900 -rates 300,1500 -json engines.json
go run . engines -verify engines.json
go run . engines -engine redis-streams-fenced -jobs 150 -rates 300 -require-fencing
```

The offline command checks the experiment plan against the complete set of engine, round, probe and offered-rate combinations. It rejects omitted rounds, failed positive controls, and missing reconciliation evidence. Add the fencing option to turn acceptance of an obsolete acknowledgment into an error. The published report intentionally includes native controls that fail that stricter requirement.
