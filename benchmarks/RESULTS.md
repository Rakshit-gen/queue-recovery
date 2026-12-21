# Queue Recovery benchmark

The suite compared **four policies across five scenarios and three seeds**, for 60 trials. It offered 40,440 jobs. Of those, 39,936 acknowledged successfully with exactly one recorded effect and 504 intentionally exhausted their retry budgets and entered the dead-letter ledger. There were no lost jobs, duplicate effects, or invariant violations. An independent check also reconciled queue totals in all 2,661 captured timeline samples.

[Open the interactive report](suite-arm64.html) · [Raw JSON with trial configurations](suite-arm64.json)

## What changed with per-tenant scheduling

- In the noisy-tenant scenario, round-robin first attempts reduced the quiet tenant's median fresh p95 queue wait from **2,207 ms to 17 ms** versus fixed-retry FIFO. The steady tenant went from 2,194 ms to 20 ms. The busy tenant rose from 2,189 ms to 2,312 ms. The policy shifted who got served first while the large backlog drained.
- In the all-tenant slow-receiver scenario, the quiet tenant's fresh p95 fell from 1,254 ms to 20 ms. The fair policy took 1,927 ms to finish the pre-restore backlog versus 1,729 ms with fixed FIFO. Overall successful delivery p95 rose from 3,574 ms to 4,052 ms.
- Under deadline pressure, the fair policy passed all three runs and reduced quiet fresh p95 from 882 ms to 12 ms. Across the 12 runs of that scenario the workers recorded 1,508 client timeouts.
- In all 12 crash trials, the runner killed and replaced one real worker process, expired the abandoned leases, and confirmed that the exact job whose response had been held was replayed without another effect. Those trials recorded 26 expired leases in total.
- The fair policy passed 15/15 example gates. Each existing shared-FIFO policy passed 6/15 and the policy that separates fresh jobs from retries without rotating tenants passed 9/15.

## Results by scenario

Numbers are medians of three runs. Latency columns are in milliseconds. The pre-restore column covers jobs scheduled before the configured recovery point and can include healthy traffic from before the fault began. Drain measures terminal outcomes, so a drain of zero in the exhaustion scenario means that the pre-restore jobs reached completion or the dead-letter ledger before the measurement point.

| Scenario | Policy | Quiet pre-restore p95 | Quiet fresh p95 | Backlog drain | Delivery p95 | Client timeouts | Gate passes |
|---|---|---:|---:|---:|---:|---:|---:|
| deadline-pressure | fixed | 1,372 | 882 | 1,302 | 2,308 | 128 | 0/3 |
| deadline-pressure | budgeted-fifo | 1,345 | 862 | 1,361 | 2,306 | 127 | 0/3 |
| deadline-pressure | budgeted | 1,384 | 911 | 1,192 | 2,231 | 127 | 0/3 |
| deadline-pressure | fair | 88 | 12 | 992 | 2,165 | 120 | 3/3 |
| noisy-tenant | fixed | 2,124 | 2,207 | 3,004 | 3,456 | 0 | 0/3 |
| noisy-tenant | budgeted-fifo | 2,130 | 2,197 | 3,030 | 3,578 | 0 | 0/3 |
| noisy-tenant | budgeted | 2,264 | 2,277 | 2,410 | 3,081 | 0 | 0/3 |
| noisy-tenant | fair | 34 | 17 | 2,505 | 2,779 | 0 | 3/3 |
| retry-exhaustion | fixed | 3 | 3 | 0 | 20 | 0 | 3/3 |
| retry-exhaustion | budgeted-fifo | 3 | 3 | 0 | 20 | 0 | 3/3 |
| retry-exhaustion | budgeted | 3 | 3 | 0 | 20 | 0 | 3/3 |
| retry-exhaustion | fair | 3 | 3 | 0 | 20 | 0 | 3/3 |
| slow-receiver | fixed | 1,716 | 1,254 | 1,729 | 3,574 | 0 | 0/3 |
| slow-receiver | budgeted-fifo | 1,672 | 1,219 | 2,068 | 3,736 | 0 | 0/3 |
| slow-receiver | budgeted | 1,420 | 809 | 2,227 | 4,063 | 0 | 3/3 |
| slow-receiver | fair | 37 | 20 | 1,927 | 4,052 | 0 | 3/3 |
| worker-crash | fixed | 3 | 3 | 42 | 25 | 0 | 3/3 |
| worker-crash | budgeted-fifo | 3 | 4 | 102 | 25 | 0 | 3/3 |
| worker-crash | budgeted | 3 | 4 | 103 | 25 | 0 | 3/3 |
| worker-crash | fair | 4 | 3 | 103 | 25 | 0 | 3/3 |

## Reproduce

Test machine was an Apple M4 with 16 GB RAM, macOS arm64, Go 1.25.4, and Redis 8.2.3. Redis ran with persistence disabled on a local Unix socket and the webhook receiver used loopback HTTP. The runner rotates policy order and pairs seeds 42–44 across policies. The highest trial-level p95 submission slip was 2 ms.

```sh
./scripts/run-local.sh -suite -trials 3 \
  -json benchmarks/suite-arm64.json -html benchmarks/suite-arm64.html
```

The wrapper was edited while the 60-trial run was active and returned a shell error after the final reports had been written. All 60 output rows and the raw ledger totals were verified. The corrected wrapper then passed a fresh enforced run of all five scenarios using the fair policy and Go’s race detector.

The limits are gates for these fixtures. The slow-receiver quiet threshold comes from the [original three-policy benchmark](FIRST-BENCHMARK.md). That report used the first version of the harness and should be read separately from this suite.

These are local workload comparisons. The scheduling policy rotates **fresh** work by tenant and uses a common retry lane. It does not reserve capacity or preempt a slow in-flight request. The suite demonstrates retry handling, worker recovery, and effect reconciliation. It does not test Redis failover or production capacity.
