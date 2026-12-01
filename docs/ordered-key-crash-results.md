# Ordered-by-key processing across a crash: results

Results for the [plan](ordered-key-crash-plan.md), registered in `9fce4a0` before any code. The fixture was committed in
`28c46e7`, and every measured attempt ran from that commit.

## Summary

**No lead: the documented guarantees held in all 40 scheduled attempts, on Windows and on Linux.** With SmallRye
Reactive Messaging's `ordered=key` concurrent processing and the `throttled` commit strategy:

- **The committed offset stopped at the unfinished record.** While a record of key `A` was still being processed and
  one later record of another key had been acknowledged, the broker showed committed next offset 1, not beyond it. It
  stayed at 1 after the first JVM was killed, and a replacement JVM in the same group received offset 1.
- **Records with the same key stayed in order.** A second record of key `A` never started before the first one had
  finished its work, while records of other keys ran concurrently.

As the plan expected, this confirms documented behavior; it is not a new finding about SmallRye. What it adds is
evidence across a forced process kill, which none of the upstream tests inspected for the plan covers.

| Platform | Case R (restart with an open gap) | Case C (no-crash control) | Registered target met |
|---|---|---|---|
| Windows | 10 pass, 0 lead, 0 inconclusive | 10 pass, 0 lead, 0 inconclusive | yes, both cases |
| Linux | 10 pass, 0 lead, 0 inconclusive | 10 pass, 0 lead, 0 inconclusive | yes, both cases |

## Expectations

| # | Expectation (plan) | Observed |
|---|---|---|
| 1 | In each case and platform: at least 9 passes, zero leads, at most 1 inconclusive | Met in all four cells: 10 passes, 0 leads, 0 inconclusive each |
| 2 | Case R redelivers offset 2 to JVM B (allowed, recorded) | Observed in 20 of 20 case R attempts |

## Checks

Every numbered check held in every attempt (20 per case).

| Check | Held |
|---|---|
| R1: a fresh broker observation of committed next offset exactly 1, started after `ACKED 0` and within 30 s | 20/20 |
| R2: committed next offset still 1, read directly after the kill | 20/20 |
| R3: JVM B, same group, no seek, entered the held topic, partition and offset 1 | 20/20 |
| R4: a fresh observation of committed next offset 3 | 20/20 |
| C1: offset 3 (key `A`) not entered while offset 1 (key `A`) was held | 20/20 |
| C2: `ENTERED 3` after `WORK_COMPLETE 1` in the child's own event order | 20/20 |
| C3: a fresh observation of committed next offset 4 | 20/20 |

Descriptive measurements (not criteria), from the parent's clock:

- In case R, the first read showing the gap commit (next offset 1) completed 0.77 to 1.08 s after `ACKED 0` arrived on Windows,
  and 0.75 to 0.89 s on Linux, with a 500 ms commit interval.
- From the completion of the post-kill R2 read to the receipt of JVM B's `ENTERED 1`: 11.4 to 11.8 s on Windows and
  11.3 to 11.7 s on Linux. This includes B's startup and the group's reassignment of the killed member's partition
  (session timeout 10 s); the trace does not apportion the time between them.
- Case C had no duplicate deliveries.
- The forced kill ended JVM A with exit code 1 on Windows and 137 (`SIGKILL`) on Linux; neither is one of the fixture's
  own halt codes.

## Setup

- **Stack:** Quarkus `4.0.0.CR1`, SmallRye Reactive Messaging Kafka `5.0.0-RC2`, Kafka clients `4.2.2` (pinned by
  Quarkus), broker `apache/kafka:4.2.1`, Testcontainers `2.0.5`. Java `21.0.13` (Windows) and `21.0.13.1` (Linux,
  Temurin). Each child reported its Quarkus, SmallRye, Kafka client and Java versions at startup. The gate enforced
  the exact Quarkus and SmallRye versions and Java major 21; the Kafka client and Java patch versions were recorded.
  The broker image and Testcontainers version come from the build and are not reported by the children.
- **Consumer:** `@Incoming` with `@Blocking(ordered = false)` on a worker pool, a `Message<String>` handler returning
  `CompletionStage<Void>` with explicit manual acknowledgment. Channel settings: `ordered=key`,
  `ordered.max-concurrency=8`, `commit-strategy=throttled`, `enable.auto.commit=false`, `failure-strategy=fail`,
  `auto.offset.reset=earliest`, `auto.commit.interval.ms=500`, `throttled.unprocessed-record-max-age.ms=600000`,
  `session.timeout.ms=10000`, `heartbeat.interval.ms=3000`; worker pool size 8.
- **Isolation:** one topic with one partition and one consumer group per attempt; each child in a new working directory
  with only operating-system environment variables plus the five fixture variables.
- **Platforms:** Windows 11 from a clean working tree at `28c46e7`; Linux (Ubuntu on WSL 2, kernel 6.6) from a fresh
  clone of `28c46e7`. Docker Desktop provided the broker in both cases.

## Evidence

The per-attempt records and per-case summaries are in [`results/ordered-key-crash/`](results/ordered-key-crash/), one
folder per platform. Each record holds the outcome, every check, the child's numbered events with parent receive
times, every committed-offset observation with its request start and end, the time each release was sent, process ids,
exit codes, and resolved versions. Times are parent-clock nanoseconds since the attempt started, so each verdict can be
recomputed. The child application logs are not published.

## Reproduce

Docker and Java 21 are required. One attempt per case runs in the ordinary build (`mvn verify`). The measured campaign:

```
mvn -f ordered-key-fixture/pom.xml clean verify -Dordered.campaign=<name> -Dordered.attempts=10
```

Records are written to `ordered-key-fixture/target/ordered-key/<name>/<platform>/`. A named campaign refuses to
overwrite an earlier one and fails only on a lead; its summaries state whether the registered target was met.

## Deviations from the plan

- **Session timeout.** The plan does not set it. The child uses `session.timeout.ms=10000` (heartbeat 3 s) so that the
  killed member's partition is reassigned well within the wait limits; the Kafka default of 45 s would have made
  restarts slow. It changes no check.
- **C1 window.** The plan does not fix how long offset 3 is given to enter wrongly. The fixture waits for a fresh
  observation of the gap commit, then 2 s. C2's event-order check is the stronger evidence and does not depend on it.
- **Harness changes before the measured runs.** Reviews during implementation tightened how the plan's rules are
  applied: R1, R4 and C3 accept only observations whose request started after the triggering event; an offset counts
  as lead evidence only if it had demonstrably entered before the observation started; leads during an unexpected
  rebalance and ordering claims on incomplete traces are not counted; evidence is finalized before classification.
  These rules are covered by synthetic-trace tests (`ClassifierTest`). Development runs during implementation (one
  attempt per case, all passing) used intermediate harness versions and are not counted.
- **Evidence published.** The per-attempt JSON records and summaries are published; the child logs are not.

## Limitations

- One partition, three keys, three or four records, and one crash point. It does not show that ordered processing is
  correct in general.
- Rebalances other than the initial and post-restart assignment, multiple partitions, broker failures, share groups,
  and other SmallRye versions were not tested. SmallRye `4.37.0`, which has a known ordered-processing bug
  ([#3525](https://github.com/smallrye/smallrye-reactive-messaging/issues/3525)), was deliberately not used.
- At-least-once, not exactly-once: offset 2 was processed again by the replacement every time, as expected.
- Measured on Windows and Linux; intended to work on macOS, which was not measured.
