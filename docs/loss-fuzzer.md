# Loss fuzzer: kill a Kafka consumer mid-flight and see what you lost

A consumer that crashes while it is processing should not lose records. Each record should end up processed,
dead-lettered, or delivered again after a restart. The loss fuzzer checks that with a real broker and a real crash.

[`LossExperimentIT`](../loss-fuzzer/src/test/java/io/github/mostavassoli/streamjack/lossfuzzer/LossExperimentIT.java)
runs the packaged consumer as a separate process, sends four records, kills the process about 4 s later, restarts
it in the same consumer group, and checks its delivery history. It runs as part of `mvn verify`:

```text
mvn -pl loss-fuzzer -am verify
```

Requires Java 21, Maven and Docker. The output in `loss-fuzzer/target/loss-fuzzer/` includes `report.md`,
`report.json`, and, for each case, a `<case>.json` [delivery history](design.md#delivery-history-contract-streamjackdevhistoryv1alpha1)
and the two processes' logs and `.jsonl` observations.

The handler records starts, finishes and successful effects, with separate coordinates for retry deliveries.
The runner adds confirmed input writes, committed next offsets and any matching dead-letter records. An `ack()`
call is not a broker commit. Events keep their source; merge order does not establish timing across processes.
The [saved histories](../loss-fuzzer/src/test/resources/histories/) replay without Docker:

```text
mvn -pl loss-fuzzer -am test
```

## What it tests

A SmallRye Reactive Messaging consumer (Quarkus 4.0.1, SmallRye Reactive Messaging 5.0.0, Kafka 4.2.1) with
`failure-strategy=delayed-retry-topic` (one retry topic, one retry, a dead-letter topic) and the default throttled
commit strategy. Four records are sent in this order:

| Record | Behavior |
|---|---|
| `fail-slow` | fails its first attempt; on the retry, succeeds after 10 s |
| `fail-fast` | fails its first attempt 500 ms later; on the retry, succeeds at once |
| `fast-ok` | succeeds at once |
| `slow-ok` | succeeds after 10 s |

Every record is expected to be processed. The two cases differ only in how the consumer processes messages:
`control-sequential` one at a time (`@Blocking`), `retry-in-flight` concurrently (`@Blocking(ordered = false)`).

## Result

| Case | PASS | FAIL (missing destination) |
|---|---|---|
| `control-sequential` | 4 | 0 |
| `retry-in-flight` | 3 | 1 (`fail-slow`) |

In `retry-in-flight`, `fail-slow` was being retried (retry-topic offset 0) when the process was killed.
Before the kill, the broker reported a retry-topic commit of 2, and the handler recorded an effect for
`fail-fast`'s retry at offset 1. After the restart, `fail-slow` was not delivered again and was not on
the dead-letter topic. The broker also reported a committed next offset of 3 on the source topic before
the kill, covering `fail-slow` at source offset 0. Reported upstream as
[smallrye-reactive-messaging#3655](https://github.com/smallrye/smallrye-reactive-messaging/issues/3655), with a
[standalone reproducer](https://github.com/mosTavassoli/smallrye-delayed-retry-commit-repro).

The test asserts these verdicts, so it passes while the problem reproduces. A fix is expected to make the
`retry-in-flight` case return `PASS`, which will fail the current test assertion.

## Black-box parity

[`BlackBoxParityIT`](../loss-fuzzer/src/test/java/io/github/mostavassoli/streamjack/lossfuzzer/BlackBoxParityIT.java)
runs the same app through the packaged [consumer CLI](test-your-consumer.md). The fixture opts in to a Kafka
output topic: it writes each successful effect with the input key before acknowledging the input. The test
compares the CLI's output count for every key with the app's `EFFECT_RECORDED` count in JSONL **from the same
trial**. The CLI never reads that file, the retry topic, or the retry group's commits. A missed window or
partial evidence is not agreement.

With the CLI sending as soon as the app owns the partition, the exploratory 4 s stop caught no source commit
before the kill in either arm. Both arms showed restart duplicates, and the concurrent `fail-slow` produced one
output: the loss window was missed. The instrumented fixture waits about 3 s after startup before sending.
The CLI trials below used 7 s to allow a roughly 5 s commit tick after fast acknowledgements while the slow
retry was still running.

Three runs on Windows with the versions above. Cells are **output appends / DLQ appends**. `Missing` means
`MISSING_DESTINATION`; unmarked cells had no per-record reasons. All six trials had `COMPLETE` evidence.

| Run | Arm | CLI exit / status | `fail-slow` | `fail-fast` | `fast-ok` | `slow-ok` | Count parity |
|---|---|---|---|---|---|---|---|
| 1 | Sequential | `0` / `CLEAN` | 1/0 | 1/0 | 1/0 | 1/0 | Match |
| 1 | Concurrent | `1` / `NOT_CLEAN` | 0/0 (Missing) | 1/0 | 1/0 | 1/0 | Match |
| 2 | Sequential | `0` / `CLEAN` | 1/0 | 1/0 | 1/0 | 1/0 | Match |
| 2 | Concurrent | `1` / `NOT_CLEAN` | 0/0 (Missing) | 1/0 | 1/0 | 1/0 | Match |
| 3 | Sequential | `0` / `CLEAN` | 1/0 | 1/0 | 1/0 | 1/0 | Match |
| 3 | Concurrent | `1` / `NOT_CLEAN` | 0/0 (Missing) | 1/0 | 1/0 | 1/0 | Match |

At 7 s the concurrent loss reproduced in **3/3** runs, with no missed windows. Each concurrent trial saw a
pre-stop source commit covering `fail-slow`. This shows the same missing destination as the instrumented
fixture, not that the CLI observed the retry commit that explains it.

```text
mvn -B -pl loss-fuzzer -am "-Dit.test=BlackBoxParityIT" "-Dtest=NoSuchTest" "-Dsurefire.failIfNoSpecifiedTests=false" "-Dfailsafe.failIfNoSpecifiedTests=false" verify
```

Each invocation saves the CLI history, summary, log and exit code alongside the app JSONL under
`loss-fuzzer/target/loss-fuzzer/black-box/`. Copy that directory between runs to retain each set.

## Checking a proposed fix

The SmallRye version is a Maven property, so the same experiment can run against any SmallRye build. Build the
fix's `smallrye-reactive-messaging-kafka` module into the local Maven repository (in the SmallRye checkout:
`mvn install -pl smallrye-reactive-messaging-kafka -am -DskipTests`), then:

```text
mvn -pl loss-fuzzer -am verify -Dsmallrye-reactive-messaging.version=999-SNAPSHOT
```

Before the switch to delivery histories, a Windows run on 2026-12-05 tested the proposed fix for #3655,
[PR #3656](https://github.com/smallrye/smallrye-reactive-messaging/pull/3656) at commit `e21037659`.
The test failed as intended and the report showed:

| Case | Processed | Lost |
|---|---|---|
| `control-sequential` | 4 of 4 | none |
| `retry-in-flight` | 4 of 4 | none |

Before the kill, the retry group had committed nothing on the retry topic, so after the restart both retried records
were delivered again. `fail-slow` finished; `fail-fast`, which had already finished before the kill, was processed a
second time. That is the at-least-once trade-off: a duplicate instead of a loss, so the handler must tolerate
repeats.

## What a result means

- `DeliveryChecks.missingExpectedDestination`, also used by the [polled DLQ fixture](scs-dlq-fixture.md), checks
  settled records. A covering commit with no effect, dead-letter record or proven recovery is `FAIL` when the
  evidence is complete. Unsettled records and inconclusive evidence are reported separately.
- A redelivered record that has not finished is unsettled if no covering commit was observed. If a commit
  covers it but the fixture cannot tell whether redelivery followed the commit, the check is `INCONCLUSIVE`,
  not proof of loss.
- The result covers the observed restart window, not all future deliveries. The report also counts effects so it
  can show duplicates even when the missing-destination verdict is `PASS`.
- One partition, four records, one kill point, forced kill only (a graceful shutdown was not tested). The consumer's
  `session.timeout.ms` is 6 s so the restarted process gets the partition soon after the kill.
