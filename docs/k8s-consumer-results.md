# Kafka consumers on Kubernetes under failure: results

The [study plan](k8s-consumer-plan.md) was registered at `1901ce8`, before implementation. This is a
standalone Java fixture with synthetic records and side effects, not a Streamjack runner or agent test.

## Windows results

All 30 registered trials ran, ten per case with no replacements. All 30 sets of SQL and Kafka snapshots matched
the predictions, but only 15 trials had all required shutdown evidence. No row met the registered 10/10
confirmation threshold, and the opt-in Maven run was non-green as designed.

Target tuples are **(starts, finishes, effect rows, committed next offset)**.

| Case | Expected barrier → exit → recovery | Observed tuples | Pass | Fail | Inconclusive |
|---|---|---|---:|---:|---:|
| A: graceful rollout, early | `(1, 0, 0, 1)` → `(1, 1, 1, 2)` → `(1, 1, 1, 3)` | Exact in 10/10 | 6 | 0 | 4 |
| B: forced rollout, early | `(1, 0, 0, 1)` → `(1, 0, 0, 1)` → `(2, 1, 1, 3)` | Exact in 10/10 | 5 | 0 | 5 |
| B: forced rollout, late | `(1, 0, 1, 1)` → `(1, 0, 1, 1)` → `(2, 1, 2, 3)` | Exact in 10/10 | 4 | 0 | 6 |

With complete evidence, the early comparison observed target redelivery in **0/6 graceful** versus **5/5 forced**
trials. The forced comparison observed duplicate target effects in **0/5 early** versus **4/4 late** trials. Neither
contrast was null in this subset, but the missing evidence prevents registered confirmation. Every trial's
independent source read found exactly three records; no record met the definition of lost to the group.

Snapshot and timing evidence was available for all 30 trials. Observer-clock ranges in seconds:

| Case | Trigger → replacement assignment | Gate release → assignment | Gate release → first recovery start |
|---|---:|---:|---:|
| Graceful early | 16.976–17.539 | 0.645–0.938 | 0.696–1.012 |
| Forced early | 9.314–9.695 | 5.785–6.370 | 5.844–6.433 |
| Forced late | 10.371–10.729 | 6.322–7.118 | 6.395–7.170 |

The 6 December 2026 run used fixture revision `27edb2a`, Windows 11 amd64 with Docker Desktop 4.75.0 / Engine
29.5.2 running Linux containers, Temurin `21.0.13+9-LTS`, and Maven `3.9.11`. It used kind `v0.33.0`,
Kubernetes/kubectl `v1.37.0`, Strimzi `1.3.1`, broker and Kafka client `4.3.2`, PostgreSQL `17.12-alpine`,
and JDBC `42.7.13`. See the raw [Markdown](results/k8s-consumer/windows-standalone/report.md),
[JSON](results/k8s-consumer/windows-standalone/report.json), and [per-trial artifacts](results/k8s-consumer/windows-standalone/)
for builds, digests, pod status and events, worker journals, and consumer logs.

## Linux CI

### Linux run 1

[Run 1](https://github.com/mosTavassoli/streamjack/actions/runs/48592207063) ran all 30 registered Linux trials
on 10 December 2026 at revision `1605bc5`, ten per case with no replacements. All 30 sets of SQL and Kafka
snapshots matched the predictions. The workflow was non-green as designed because not every trial passed.

| Case | Expected barrier → exit → recovery | Observed tuples | Pass | Fail | Inconclusive |
|---|---|---|---:|---:|---:|
| A: graceful rollout, early | `(1, 0, 0, 1)` → `(1, 1, 1, 2)` → `(1, 1, 1, 3)` | Exact in 10/10 | 10 | 0 | 0 |
| B: forced rollout, early | `(1, 0, 0, 1)` → `(1, 0, 0, 1)` → `(2, 1, 1, 3)` | Exact in 10/10 | 3 | 0 | 7 |
| B: forced rollout, late | `(1, 0, 1, 1)` → `(1, 0, 1, 1)` → `(2, 1, 2, 3)` | Exact in 10/10 | 4 | 0 | 6 |

Graceful early met the registered 10/10 Linux threshold: at this checkpoint, the old consumer finished and
committed the target and the replacement did not redeliver it. This confirms only that row in this setup,
not either forced row, the shutdown-mode or checkpoint contrasts, or a general delivery guarantee.

All 13 inconclusive trials recorded missing shutdown evidence: the harness had no runtime termination
records when it checked. It read the live journal once after observing exit and checking the app markers.
In all 13, the saved journal contains the required stop, timeout and kill for the exact old container ID;
the saved app log contains SIGTERM and barrier-open markers, and pod status shows exit 137. This is
consistent with a harness check-timing deviation: the stream may have delivered the last records after
the check. The saved files do not establish when the live poll saw them. Run 1 was **not rescored**.
The prospective fix (`9453d7d`) waits up to three seconds for the same runtime evidence without changing
the verdict rules. [Linux run 2](#linux-run-2) is reported separately from the original 60 trials,
under its [follow-up registration](k8s-consumer-plan.md#linux-follow-up-registration); it neither
replaces run 1 nor pools results with it.

The workflow used Ubuntu 24.04 amd64 (kernel `7.0.0-1018-aws`), Docker Engine `28.0.4`, and Temurin
`21.0.13+9-LTS`. The fixture used kind `v0.33.0`, Kubernetes/kubectl `v1.37.0`, worker containerd `v2.3.4`,
Strimzi `1.3.1`, broker and Kafka client `4.3.2`, PostgreSQL `17.12-alpine`, and JDBC `42.7.13`.
See the raw [Markdown](results/k8s-consumer/linux-ci-run1/report.md),
[JSON](results/k8s-consumer/linux-ci-run1/report.json), and [per-trial artifacts](results/k8s-consumer/linux-ci-run1/)
for the recorded builds, pins, and evidence.

### Linux run 2

[Run 2](https://github.com/mosTavassoli/streamjack/actions/runs/48605130660) completed successfully on
10 December 2026 at revision `53a779e45dfdfb55694ce453fa381183f8f3add7`. It ran all 30 trials in the
[registered follow-up](k8s-consumer-plan.md#linux-follow-up-registration), ten per case with no replacements.
These results are separate from the original 60 trials; run 1 was not rescored.

| Case | Expected barrier → exit → recovery | Observed tuples | Pass | Fail | Inconclusive |
|---|---|---|---:|---:|---:|
| A: graceful rollout, early | `(1, 0, 0, 1)` → `(1, 1, 1, 2)` → `(1, 1, 1, 3)` | Exact in 10/10 | 10 | 0 | 0 |
| B: forced rollout, early | `(1, 0, 0, 1)` → `(1, 0, 0, 1)` → `(2, 1, 1, 3)` | Exact in 10/10 | 10 | 0 | 0 |
| B: forced rollout, late | `(1, 0, 1, 1)` → `(1, 0, 1, 1)` → `(2, 1, 2, 3)` | Exact in 10/10 | 10 | 0 | 0 |

All trials had the required application markers; all 20 forced trials recorded the runtime stop, timeout,
and kill for the exact old container ID. The early comparison observed target redelivery in **0/10 graceful**
versus **10/10 forced** trials. The forced comparison observed duplicate target effects in **0/10 early**
versus **10/10 late** trials. Every independent source read found exactly three records. No record met the
definition of lost to the group, and no primer or tail was redelivered or duplicated.

All three rows met the follow-up's 10/10 confirmation rule, supporting both predicted contrasts at the chosen
checkpoints in this kind setup with one broker, one partition, and one owning consumer. This does not estimate
how often production failures hit those checkpoints or establish a delivery guarantee. The [limits](#limits)
still apply.

Observer-clock ranges in seconds:

| Case | Trigger → replacement assignment | Gate release → assignment | Gate release → first recovery start |
|---|---:|---:|---:|
| Graceful early | 16.410–16.632 | 0.650–0.725 | 0.696–0.780 |
| Forced early | 9.577–9.731 | 6.759–7.005 | 6.803–7.052 |
| Forced late | 10.556–10.739 | 7.771–8.001 | 7.818–8.056 |

The workflow used Ubuntu 24.04 amd64 (kernel `7.0.0-1020-azure`, different from run 1), Docker Engine `28.0.4`,
and Temurin `21.0.13+9-LTS`. The fixture used kind `v0.33.0`, Kubernetes/kubectl `v1.37.0`, worker containerd
`v2.3.4`, Strimzi `1.3.1`, broker and Kafka client `4.3.2`, PostgreSQL `17.12-alpine`, and JDBC `42.7.13`.
See the raw [Markdown](results/k8s-consumer/linux-ci-run2/report.md),
[JSON](results/k8s-consumer/linux-ci-run2/report.json), and [per-trial artifacts](results/k8s-consumer/linux-ci-run2/)
for the recorded builds, pins, and evidence.

## What was measured

Each trial seeded a new group, database schema and one-partition, non-compacted topic. The observer checked
the original handler's barrier marker, independently read PostgreSQL and the group's committed Kafka offset,
then changed the Deployment template. It captured the old pod UID and runtime container ID before the
rollout. The old pod was retained by a finalizer for status collection, not delayed with a lifecycle hook.
The replacement's subscription gate stayed closed through the old container exit and the exit snapshot.

The worker journal was streamed before the rollout. For forced trials, a SIGTERM shutdown marker and exit 137
alone do not establish grace expiry: the runtime must log a stop timeout followed by a kill for the exact old
container ID. In [the pinned containerd stop path](https://github.com/containerd/containerd/blob/v2.3.4/internal/cri/server/container_stop.go),
the timeout is logged immediately before the SIGKILL branch. After a successful graceful close, the fixture maps
JVM shutdown to exit 0 instead of HotSpot's default SIGTERM exit status. The JSON includes SQL rows, producer
acknowledgements, an independent partition read, group state, and per-record processing, redelivery, duplication
and group-loss classifications.

Assignment intervals use the observer controller's monotonic clock and the receipt of the actual consumer callback
marker. They include observation delay. The driver records the gate release request time and its acknowledgement
delay; the gate's database write happens between these points. The trigger-to-assignment interval includes the closed-gate time;
the release-to-assignment interval depends on how much of the old member's session timeout had already elapsed.
Neither tells us ungated rebalance latency.

## Reproduce

On Windows, Linux or macOS with Java 21, Maven and Docker in Linux container mode:

```text
mvn -B -ntp -f k8s-consumer-fixture/pom.xml -Pk8s-study verify
```

See the [fixture README](../k8s-consumer-fixture/README.md) for executable installation, pinned versions, and
report locations.

## Deviations and run notes

- The first Windows invocation (`282af93`) stopped before any trial: Strimzi 1.3.1 rejected the placement
  and resource fields in the initial manifest. The [startup report](results/k8s-consumer/windows-startup/report.md)
  and [API error](results/k8s-consumer/windows-startup/services-apply.log) record zero started trials.
  The fix (`0459392`) uses node-pool affinity and resource fields, retaining the registered worker placement.
- The second invocation (`0459392`) also stopped before any trial: the observer started before Kafka's
  bootstrap service existed and its Admin client failed DNS resolution. See the [startup report](results/k8s-consumer/windows-observer-startup/report.md)
  and [observer log](results/k8s-consumer/windows-observer-startup/observer.log). The fix (`27edb2a`) starts
  the observer after Kafka is ready. Neither startup fix changed the registered cases or replaced a trial.
- The old pod's finalizer retained API status, not its application log. All 15 inconclusive trials failed the
  post-exit log read: 14 returned `unable to retrieve container logs`, and
  [one returned a missing CRI log path](results/k8s-consumer/windows-standalone/forced-late-09/original-shutdown.log).
  The [same trial's journal](results/k8s-consumer/windows-standalone/forced-late-09/kubelet-containerd.jsonl)
  records `RemoveContainer` for the old ID after the kill. The exact-ID runtime timeout and kill were captured
  for all 20 forced trials, but do not replace the missing application SIGTERM/barrier markers. In the graceful
  cases, exit 0 and the Admin offset likewise do not replace the missing application commit/close markers.
  This is a harness capture gap, not an observed Kafka tuple mismatch. The prospective fix (`d804e03`) streams
  the original CRI log from an open file descriptor before rollout. A file-unlink smoke check in the pinned node
  image retained the final markers. The fix changes no verdict rule and was not used to rerun or rescore the
  Windows trials. Linux run 1 used this fix.

## Limits

10/10 at deliberately chosen points does not estimate how often production crashes hit those points or establish
a delivery guarantee. One cluster per run, one broker, one partition and one owning consumer; the barriers widen
the crash windows. The experiment does not cover managed Kubernetes, node or broker failure, database failure,
eviction, liveness or memory kills, cooperative-sticky, frameworks, or exactly-once processing.
