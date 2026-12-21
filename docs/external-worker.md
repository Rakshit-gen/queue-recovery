# External worker protocol

The runner launches the executable provided with `-worker`. The [protocol type](../internal/externalproto/protocol.go) defines one JSON document sent on stdin with the temporary Redis and Postgres socket paths, queue and consumer names, run ID, and requested checkpoint. It also specifies the schema used by the reference implementation.

An adapter for an independently built service should perform the following steps.

1. Connect to the supplied sockets and consume the specified Redis Streams group.
2. For the safe profile, insert an attempt row and apply the effect idempotently in a single Postgres transaction. Confirm the commit before acknowledging Redis.
3. During the first process, emit a single `ready` line immediately after the first operation and wait. The runner reads the two stores while the worker is paused and then sends SIGKILL.
4. The replacement receives a new consumer identity. Reclaim the pending delivery after the lease interval. If it is redelivered, commit and acknowledge it before sending `ready`. If no delivery arrives before the poll deadline, send `ready` and let the runner decide whether absence was allowed.
5. Keep stdout available for the checkpoint line. Put diagnostics on stderr. The runner terminates the replacement after verification.

The example supports an acknowledgment-first negative control. It flips the order of the two operations and pauses after acknowledgment. This lets the exact same process-kill boundary prove that broker settlement alone is insufficient.

The runner creates both databases locally for every invocation. The example worker uses its own Redis and Postgres clients and does not import the runner or its delivery adapter. The acceptance, broker state, Postgres effect IDs, and ordered attempt identities are observed independently. The protocol is designed for a test adapter and does not require exposing a production database.
