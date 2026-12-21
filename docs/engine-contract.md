# Adding a queue adapter

The conformance suite treats publish, delivery, settlement, and effects as separate observations. A broker may confirm settlement even when the downstream effect is absent. A receiver can also commit an effect before the broker learns that the job finished.

## Driver boundary

An adapter implements the Go contract in [engine.go](../engine.go) and registers in the runner. The fixture provisions a disposable local engine, and each session opens independently against the same namespace.

| Operation | Required observation |
|---|---|
| Publish | Wait for the broker's acknowledgment before counting the job as accepted. |
| Pull | Return the stable job ID and an acknowledgment bound to the delivery. Return the distinguished empty result when no job is available. |
| Acknowledge | Return whether the broker accepted settlement. Confirm it with the broker when its protocol supports confirmed acknowledgment. |
| Inspect | Return pending work split between undispatched jobs and jobs delivered but unacknowledged. Report an error if that evidence is unavailable. |
| Close | Close the session without acknowledging its pending work. |

Redis Streams publishes with XADD, pulls from a consumer group, reclaims idle pending entries, and observes group lag and pending count. JetStream uses synchronous publish, a durable pull consumer, explicit acknowledgments, and consumer info. Details such as Unix versus TCP transport, lease polling, and acknowledgment batching affect the timings and must be reported alongside a new adapter.

## Ownership and generation

A consumer name alone is insufficient evidence of ownership. A restarted worker can use the same name and reacquire a message, while an earlier acknowledgment still exists. The guarded Streams adapter captures the pending delivery count when it claims the message. Settlement checks all three conditions atomically:

1. The pending-entry consumer is the captured consumer.
2. Its delivery count matches the captured generation.
3. Its idle time stays below the lease interval.

Both Lua operations share one Redis key. Bypassing the guarded settlement path, deleting pending history, or administratively overriding a delivery count invalidates these assumptions. Applications with jobs longer than the configured claim window need a renewal protocol outside the current fixture.

## Effect accounting

For a process crash, the HTTP effect sink commits to a separate file, then the producer confirms the exact ID observed by the surviving worker. The sink suppresses replay by ID and the broker must finish with zero pending work. For the handoff probe, the first session deliberately tries to acknowledge an obsolete generation before any effect. This is how the harness distinguishes an adapter's fencing guarantees from a worker's processing discipline.

For timed tests, the offered schedule and accepted publications are separate. The receiver and acknowledgment ledgers are joined by the scheduled job IDs. Latency measures from scheduled submission to confirmed acknowledgment. The manifest fixes the full engine, round, probe, and rate matrix before the offline verification step, so omission of a planned group is an error.

## Adding a result

Add the adapter's required contract outcomes explicitly, exercise it as part of the real-broker CI job, and report the version and settings. Include at least one recovery control that should succeed and one negative control that proves the test can observe the precondition violation. If an engine does not support a particular measurement, report that gap in the adapter contract rather than synthesizing a result.
