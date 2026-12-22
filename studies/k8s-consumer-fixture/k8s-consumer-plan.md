# Kafka consumers on Kubernetes under failure

Status at registration: no implementation or runs yet. Results will be reported against this plan, even if the
predictions are wrong.

## Question and setup

How does graceful versus forced shutdown of a Kafka consumer pod affect redelivery and duplicate side effects?
We expect a graceful stop to finish and commit the record, a kill before the side effect to cause redelivery
without a duplicate effect, and a kill after the effect but before the offset commit to cause both redelivery
and a duplicate effect.

- Use a disposable kind cluster with one control plane and two workers. Pin [kind v0.33.0](https://github.com/kubernetes-sigs/kind/releases/tag/v0.33.0)
  and its default Kubernetes `kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5`
  (`kubectl` v1.37.0). Pin [Strimzi 1.3.1](https://github.com/strimzi/strimzi-kafka-operator/releases/tag/1.3.1)
  with one combined KRaft broker/controller and Kafka **4.3.2**. Checked 6 December 2026: kind and Strimzi are
  their latest stable releases; Kafka [4.4.0](https://kafka.apache.org/community/downloads/#440) is newer, but
  4.3.2 is the newest in [Strimzi's compatibility table](https://strimzi.io/downloads/#supported-versions).
- Use a one-replica Deployment and plain Java 21 with Kafka client `4.3.2`. No framework: the test needs to see
  exactly when the handler, offset commit and close run. Use the classic group protocol with `RangeAssignor`,
  dynamic membership, 10 s session timeout, 3 s heartbeat, 120 s max poll interval, one record per poll and
  auto-commit off. On SIGTERM, the JVM (PID 1) stops taking new work, lets the active handler finish, commits
  `offset + 1` synchronously and closes on the consumer thread. Bound commit and close to 5 s each.
- Use `postgres:17.12-alpine` and JDBC `42.7.13`, with PostgreSQL on a PV. Keep PostgreSQL, Kafka and the
  observer on the other worker. PostgreSQL gives both the old and new consumer the same durable ledger
  without moving a volume between them. Commit a start row before work, a synthetic effect row after 5 s
  of simulated work, and a finish row after 10 s more work, before committing to Kafka. Index effects by
  record id but allow one row per attempt so retries cannot hide duplicates. Tag each row with record id,
  Kafka offset, attempt id, pod UID and container identity.

## Checkpoints and expected results

Per trial, create a fresh group, schema and non-compacted topic (one partition, replication factor one).
Publish exactly three acknowledged records: primer, target and tail at offsets 0, 1 and 2. Never resend.
Pause the original consumer inside the target handler at one of two checkpoints: **early**, just after its
start row commits, or **late**, just after its effect row commits but before the final 10 s of work. The observer
verifies the barrier and uses Kafka Admin `listConsumerGroupOffsets` to read the committed next offset before
starting the rollout (expected **1** at either checkpoint). At the barrier, expect one start, zero finishes
and zero effects at early or one effect at late.

In all three cases, the observed SIGTERM opens the old process's barrier so it can resume work. At each forced
checkpoint, the grace period is shorter than the work left before the next write. Gate the new process's
Kafka subscription until the observer verifies the old container exit and takes a SQL and Admin snapshot.
The new process runs without fault hooks and uses the same group, with no offset reset or seek.

Target tuples are **(starts, finishes, effect rows, committed next offset)**.

| Case | Trigger and required termination evidence | After exit, before recovery | After recovery |
|---|---|---|---|
| A: graceful rollout, early | Change the Deployment template (`maxSurge: 0`, `maxUnavailable: 1`) with 45 s grace on the old pod. Witness SIGTERM, acknowledged commit, returned `close`, and exit 0. | `(1, 1, 1, 2)` | `(1, 1, 1, 3)` |
| B: forced rollout, early | Same rollout with 2 s grace on the old pod. Witness SIGTERM and grace expiry ending in SIGKILL before the effect. | `(1, 0, 0, 1)` | `(2, 1, 1, 3)` |
| B: forced rollout, late | Same short-grace rollout, but after the effect. Witness SIGTERM and grace expiry ending in SIGKILL before the handler finishes. | `(1, 0, 1, 1)` | `(2, 1, 2, 3)` |

Compare graceful-early with forced-early to test shutdown mode at the same checkpoint: expect redelivery only
after the forced stop, with one effect either way. Compare forced-early with forced-late to test where the kill
lands relative to the durable effect: expect redelivery in both, but a duplicate effect only after the late
kill. Do not use graceful-early versus forced-late to infer a shutdown-mode effect; both factors change.

## Evidence and verdict

Before each rollout, record the old pod UID and container ID and start streaming its worker's kubelet and
container-runtime logs to a CI artifact (save the same logs locally). A forced trial counts only if a log
record tied to the **old container ID** shows a kill after grace-period expiry. Otherwise it is inconclusive,
even with exit code 137. Save barrier and shutdown markers and pod events/status. Cross-check the checkpoint
and exit against the independent SQL and offset snapshots.

Save original and new consumer assignment callbacks and Admin group state. On the observer clock, report
trigger-to-new-assignment and subscription-release-to-assignment separately, plus time to first recovery start.
Release-to-assignment depends on how much of the old member's session timeout elapsed while the gate was
closed. Neither assignment interval measures ungated rebalance latency.

Read the source partition independently up to its captured end offset to confirm exactly the three input ids
and offsets. Classify each id as processed if it has a finish, redelivered if the same offset starts again,
duplicated if it has more than one effect row, and lost to the group if the final commit has passed it with
no finish or effect. These labels can overlap; loss here is not deletion from Kafka.

Pass only with the required termination evidence, the exact target tuples, a primer processed once by the
original process, and a tail untouched before recovery and processed once by the replacement (one start,
finish and effect each). Any second target start must belong to the replacement at the original offset.
No extra rows, attempts or Kafka records. A well-observed mismatch fails. Missing checkpoint, termination
or snapshot evidence, or inability to assess final recovery within 120 s of opening the subscription gate,
is inconclusive, not loss. If complete trials show no predicted difference in redelivery for the early pair
or in duplicate effects for the forced pair, report a null result for that contrast, not a pass.

## Runs and limits

Run ten trials per row on Windows with Docker Linux containers and ten on Ubuntu GitHub Actions with kind
(60 planned); each platform confirms a row only at 10/10. Publish every attempt without replacements,
including unavailable platforms as not run. Use an opt-in Maven/Java driver calling `kind`, Docker and
`kubectl` without host shell scripts, so macOS can run it too. Budget EUR 0: existing hardware and public-repo
hosted CI only, no paid services or models. Record revision, host/architecture, Docker and Java builds,
settings and image digests. This is a standalone study, not a runner change.

One partition and one owning consumer; the barriers widen specific windows and do not estimate how often
those windows occur. No managed cloud, node loss, drain eviction, liveness kills, OOMKills, broker or database
failure (including multi-broker failures), framework comparisons, `preStop`, cooperative-sticky, or
exactly-once claims. Use only synthetic records and throwaway local credentials.

## Linux follow-up registration

Added on 2026-12-10, after [Linux run 1](k8s-consumer-results.md#linux-ci) and before run 2. Run 1 had a harness
check-timing deviation: its live journal check could miss required runtime markers that arrived later.
Run 2 will use fixture revision `33253f5`, which includes the bounded-wait fix (`9453d7d`) and its
compiler-warning fix. The results will record the exact pushed commit SHA used by the workflow.

Run ten trials per case on Ubuntu with kind via the [same GitHub Actions workflow](../../.github/workflows/k8s-consumer-study.yml).
Keep the same cases, predictions, verdict rules and 10/10 confirmation threshold per row. Publish
every attempt separately from run 1, with no replacements and no pooling with the original 60
registered trials. Run 1 will not be rescored.
