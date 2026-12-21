# JetStream leader failover

Seven trials ran three separate NATS 2.12.4 processes on an Apple M4. The stream and its durable consumer used three replicas and the stream used file storage. Each node bound to loopback and wrote to a separate directory. The controller waited for two current stream followers and an elected consumer leader before publishing.

Each trial attempted 60 publications. Eight were confirmed before the fault. The controller read one of those deliveries and left it unacknowledged. It started a concurrent burst while killing the actual stream leader with SIGKILL, then continued publishing with a 120 ms receipt deadline and no publish retries. After observing a different stream leader, it attempted another eight publications. Finally it drained the queue into an independent fsynced effect journal and reconciled every ID.

| Result | Across seven trials |
|---|---:|
| Confirmed before the kill | 56 |
| Confirmed during the failover attempts | 0 |
| Confirmed after a new stream leader appeared | 56 |
| Attempts with no confirmation | 308 |
| Unconfirmed IDs later found in the effect journal | 0 |
| Confirmed IDs missing an effect | **0** |
| Abandoned deliveries redelivered | **7/7** |

The median time from SIGKILL to observing a new stream leader was **4.82 s**. Results ranged from **4.28 to 8.38 s**. All eight post-election publishes received confirmation in every trial. One early pilot stopped when a consumer call returned “no responders” during election. The final runner waits for the consumer leader and retries inspection, pull, and acknowledgment on transient responses. It still never retries an unconfirmed publish under the same ID.

An unconfirmed call means the sender could not establish the outcome. In this sample none of those IDs appeared afterward, but the runner resolves each ID independently and reports any unconfirmed ID that does produce an effect. The test covers one local process failure and surviving quorum. It does not model power loss, independent machine failure, or a network partition. [NATS replication and quorum](https://docs.nats.io/learn/clustering/replication-and-r3)

```sh
go run . failover -nats-server /path/to/nats-server -trials 7 -jobs 60 -json failover.json
```

[Raw per-trial IDs and leader timings](failover-arm64.json)
