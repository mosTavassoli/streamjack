# Ordered-by-key processing across a crash: plan (written before implementation)

Status at publication: no implementation or runs yet. Results will be reported against this plan, including
expectations that turn out wrong, and inconclusive runs.

Status update (1 December 2026): implemented in `28c46e7` and run; 40 of 40 scheduled attempts passed, with no lead. See
the [results](ordered-key-crash-results.md), including the deviations from this plan. The plan below is unchanged.

## Why

An AI agent that consumes Kafka events is slow: a model call takes seconds. Teams therefore want to process records
concurrently, while keeping the records of one customer or ticket in order. SmallRye Reactive Messaging offers exactly
this as an experimental feature: concurrent processing with ordering guarantees (`@Blocking(ordered = false)` with
`ordered=key`). With `commit-strategy=throttled`, records with different keys can be acknowledged out of order, and
the connector must still never commit past a record that is not yet acknowledged.

Streamjack's crash tests (D2 to D7 in [follow-up-crash-results.md](../follow-up-crash/follow-up-crash-results.md)) process records one
at a time. They do not cover a crash while a slow record of one key holds an acknowledgement gap open and a record of
another key has already finished.

## Question

With `ordered=key` and `commit-strategy=throttled`, when a record of one key is still being processed and a later
record of another key has been acknowledged, does the committed offset stop at the unacknowledged record, and does a
replacement consumer in the same group receive that record after the first JVM is killed?

## Guarantees under test

From the [SmallRye Kafka documentation](https://smallrye.io/smallrye-reactive-messaging/latest/kafka/receiving-kafka-records/):

- **G1.** `throttled` commits "the next offset after the latest acked message in sequence", the highest consecutive
  acknowledged offset; it cannot commit past an unacknowledged record.
- **G2.** With `ordered=key`, records with the same key from the same partition are processed sequentially; records
  with different keys may be processed concurrently, and `throttled` "tracks out-of-order acknowledgements and commits
  offsets correctly".

Cross-key concurrency is permitted, not promised on every schedule: a run that does not reach the intended
interleaving is inconclusive, not a failure.

## Prior art (checked 1 December 2026)

- `ordered=key` was introduced as `throttled.ordered=key` in 4.33.0
  ([#3208](https://github.com/smallrye/smallrye-reactive-messaging/pull/3208)); the general `ordered` setting
  followed in 4.34.0.
- A thread-safety bug in ordered processing ([#3525](https://github.com/smallrye/smallrye-reactive-messaging/issues/3525))
  affects 4.37.0, the version in this repository's Quarkus 3.40.1.2. It was fixed in
  [#3537](https://github.com/smallrye/smallrye-reactive-messaging/pull/3537) and backported to 4.37.1
  ([#3559](https://github.com/smallrye/smallrye-reactive-messaging/pull/3559)).
- A rebalance race in ordered processing was fixed in 4.36.0
  ([#3403](https://github.com/smallrye/smallrye-reactive-messaging/pull/3403)).
- Upstream tests cover out-of-order acknowledgements on a mock consumer (`CommitStrategiesTest.testThrottledStrategy`),
  throttled commits across a rebalance where every record is acknowledged
  (`KafkaCommitHandlerTest.testSourceWithThrottledAndRebalance`), and ordered processing across a rebalance
  (`OrderedProcessingRebalanceTest`). None of the inspected tests holds an acknowledgement gap open, witnesses a broker
  commit at the gap, and kills the process.

A pass is therefore expected to confirm documented behavior, not to produce a new finding.

## Setup

- **Versions:** Quarkus `4.0.0.CR1` with SmallRye Reactive Messaging `5.0.0-RC2` (contains the #3537 fix; the same
  stack as the [#3636 reproducer](https://github.com/mosTavassoli/smallrye-share-group-renewal-repro)), Kafka
  `apache/kafka:4.2.1`, Java 21. Select the stack before the first measured run. Only a documented pre-run build or
  augmentation incompatibility permits Quarkus `3.40.1.2` with aligned SmallRye `4.37.1`, recorded as a deviation.
  Record the resolved versions and use one stack throughout. A version mismatch is a setup stop, not a measured trial.
  4.37.0 is not used.
- **Location:** a new, unpublished module with a minimal consumer application, independent of the sample agent. This
  is a connector regression fixture: the evidence is broker offsets and delivery coordinates, not a Streamjack
  scenario verdict.
- **Consumer:** one incoming channel, `commit-strategy=throttled`, auto-commit off, `ordered=key`,
  `@Blocking(ordered = false)` on a worker pool, `failure-strategy=fail`, `auto.offset.reset=earliest`,
  `auto.commit.interval.ms` short (500 ms), `throttled.unprocessed-record-max-age.ms` long enough not to mark the channel
  unhealthy during a case. The worker pool and `ordered.max-concurrency` allow at least three active keys. Records use
  distinct, non-null string keys.
- **Barrier:** use explicit manual acknowledgment and a `CompletionStage<Void>` handler. The handler reports
  `ENTERED` with its process id for each offset over a loopback socket, and waits at a per-offset gate for the parent's
  `RELEASE <offset>`. Only a worker waits at its gate; a separate reader thread dispatches releases, and nothing waits
  on a shared lock, the poll thread, or the event loop. The handler records `WORK_COMPLETE` before calling `ack()`,
  and reports `ACKED` only after the ack stage completes successfully. Event recording is serialized within each JVM,
  so ordering checks compare the child's own event order, not parent timestamps. If the parent disconnects, the child
  halts (a failed run, not a crash).
- **Wait limits:** startup has its own limit. R1 allows 30 s from `ACKED 0`. The unprocessed-record age is set above
  the entire planned hold. The 500 ms commit interval is not a timing assumption: the evidence is observing the
  committed offset, not sleeping for a multiple of the interval.
- **Isolation:** one topic with one partition and one consumer group per case; the child inherits no Kafka, messaging,
  or Quarkus settings from the parent's environment. No model, API key, or external system.

## Cases

### R: restart with an open gap

Records on one partition: `0:P`, `1:A`, `2:B` (offset:key).

1. Start JVM A. Require `ENTERED` for offsets 0 and 1 (both in flight), and for 2.
2. Release 2; require `ACKED 2`. Release 0; require `ACKED 0`. Offset 1 stays held.
3. **R1.** Require the broker's committed next offset to be exactly **1**, observed through the admin client within
   the wait limit. This is positive evidence that a commit happened after 2's acknowledgement and stopped at the gap.
4. Kill JVM A forcibly while 1 is still held; recheck the committed offset (**R2**: still 1).
5. Start JVM B in the same group, without seeking. **R3:** JVM B reports `ENTERED` for the held topic, partition, and
   offset 1. Replacement handlers are released as they enter; 1 is not required to enter first. **R4:** after
   processing, the broker's committed next offset reaches 3. Whether 2 was redelivered is recorded.

### C: no-crash control, same-key order

Records: `0:P`, `1:A`, `2:B`, `3:A`.

1. Steps 1 to 2 of case R, with offset 1 held.
2. **C1:** offset 3 (same key as 1) has not entered while 1 is held.
3. Release 1. **C2:** in the child's event order, `ENTERED 3` comes after `WORK_COMPLETE 1`. Release 3.
4. **C3:** the committed next offset reaches **4**. Duplicate deliveries are recorded separately; their absence is not
   a pass criterion.

## Verdicts

- **Pass:** every numbered check holds.
- **Lead:** requires positive evidence: the broker's committed next offset exceeds an entered offset whose pre-ack
  gate is still closed, or the child's ordered event trace shows `ENTERED 3` before `WORK_COMPLETE 1` in the same
  assignment. Offset observation begins before the first release, so a violation observed at any point counts (for
  example a commit of 1 before 0 was released). A missing delivery, a missing report, or a deadline without such
  evidence is inconclusive, not a lead.
- **Inconclusive:** a timeout; a rebalance other than the initial assignment and the expected assignment after the
  restart; failure to reach the intended interleaving (for example 0 and 1 never both in flight); a child that halted
  itself. Inconclusive runs are reported, not hidden, and are not counted as passes. A version mismatch is a setup
  stop, not a run.

## Runs

Each case runs exactly 10 scheduled attempts on Windows and 10 on Linux (WSL or CI). Inconclusive attempts are not
replaced. Later CI runs and diagnostic reruns are reported separately from these 40 attempts. Every attempt records
its outcome, the committed offsets at each check, delivery coordinates and process ids, the child's ordered event
trace, and the resolved library versions.

## Expectations (recorded before running)

1. In each case and platform: at least 9 passes, zero leads, and at most 1 inconclusive. This is a target for the
   fixture's reliability, not a statistical guarantee about SmallRye.
2. Case R redelivers offset 2 to JVM B (allowed, recorded).

## If there is a lead

Reproduce it at least twice, then reduce it to a minimal standalone reproducer (no Streamjack code) on the same
versions, check it against the latest SmallRye release, and search upstream issues again. Only then report it upstream
as an ordinary bug, with the reproducer and the exact versions. No claim of a SmallRye bug is made in this repository
before that.

## Definition of done

- Plan committed before any implementation.
- Both cases implemented, with the version check, and passing (or reported honestly) in `mvn verify`.
- Results page with every run's outcome against these expectations, deviations from this plan, and limitations.
- Intended to work on Linux, macOS and Windows; measured on Windows and Linux. No paid calls.

## What this does not claim

- That ordered processing is correct in general: one partition, three keys, three or four records, one crash point.
- Anything about rebalances, multiple partitions, broker failures, share groups, or other SmallRye versions.
- Exactly-once processing: redelivery of acknowledged records after a crash is expected at-least-once behavior.

## Cost

No model calls. Docker, a local Kafka container, and two short-lived JVMs per run.
