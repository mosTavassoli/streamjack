# Loss fuzzer: kill a Kafka consumer mid-flight and see what you lost

A consumer that crashes while it is processing should not lose records. Each record should end up processed,
dead-lettered, or delivered again after a restart. The loss fuzzer checks that with a real broker and a real crash.

[`LossExperimentIT`](../loss-fuzzer/src/test/java/io/github/mostavassoli/streamjack/lossfuzzer/LossExperimentIT.java)
runs the packaged consumer as a separate process, sends four records, kills the process forcibly 4 s later, restarts
it in the same consumer group, and classifies every record. It runs as part of `mvn verify` (about two minutes):

```text
mvn -f loss-fuzzer/pom.xml verify
```

Requires Java 21, Maven and Docker. The report, with the application logs from before the kill and after the
restart, is written to `loss-fuzzer/target/loss-fuzzer/` (`report.md`, `report.json`).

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

| Case | Processed | Lost |
|---|---|---|
| `control-sequential` | 4 of 4 | none |
| `retry-in-flight` | 3 of 4 | `fail-slow` |

In `retry-in-flight`, `fail-slow` was being retried (retry-topic offset 0) when the process was killed. The retry
consumer had already committed offset 2 on the retry topic, because `fail-fast`'s retry (offset 1) had finished. After
the restart, `fail-slow` was not delivered again and was not on the dead-letter topic. Its offset on the source topic
had been committed when it was forwarded to the retry topic. Reported upstream as
[smallrye-reactive-messaging#3655](https://github.com/smallrye/smallrye-reactive-messaging/issues/3655), with a
[standalone reproducer](https://github.com/mosTavassoli/smallrye-delayed-retry-commit-repro).

The test asserts this observed behavior, so it passes while the problem reproduces. A fix is expected to make the
`retry-in-flight` case fail, at which point the assertions change to "every record processed".

## What a result means

- **Processed** means a record's processing finished in one of the two runs. **LOST** means it did not finish, is not
  on the dead-letter topic, and was not delivered again after the restart. A record delivered again but not finished
  when the restarted process went quiet is reported separately, not as lost.
- A green result means every test record reached an expected destination **in this run**. It does not mean the
  configuration cannot lose records.
- One partition, four records, one kill point, forced kill only (a graceful shutdown was not tested). The consumer's
  `session.timeout.ms` is 6 s so the restarted process gets the partition soon after the kill.
