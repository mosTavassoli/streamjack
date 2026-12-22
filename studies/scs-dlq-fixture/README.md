# Spring Cloud Stream polled DLQ fixture

The fixture runs a Spring Cloud Stream `PollableMessageSource` against a real, disposable Kafka broker.
It sends one synthetic record with a unique Kafka key to a fresh topic and group on each run.
Dead-letter publication is enabled (`enableDlq=true`). The handler throws except on the first
delivery of the redelivery control.

- **Control:** the dead-letter topic (DLQ) accepts the copy. The expected verdict is `PASS`.
- **DLQ write fails:** the DLQ topic has `max.message.bytes=512`. The copy with exception headers is
  too large, and Kafka rejects it with `RecordTooLargeException`. The fixture runs this with
  `maxAttempts=1` and `maxAttempts=3`. The expected verdict in both cases is `FAIL`.
- **Redelivery control (`maxAttempts=1`):** the first handler calls `noAutoAck()` and returns
  without acknowledging the record. The test stops the app and checks that Kafka has no committed
  offset before restarting with the same group. It must observe `REDELIVERED` on restart. The
  restarted handler throws as usual, and `missingExpectedDestination` must return `PASS` because the
  record is then committed and the fixture reads its copy from the DLQ.

The test checks the actual rejection separately from the delivery verdict. It reads the group's committed
next offset after the first poll (after closing the app for the redelivery control), reopens the app with the same
group, then polls for up to 15 seconds after partition assignment. It checks assignment after each poll and at
the end of the window. If it sees assignment lost and has not seen redelivery, the history is `PARTIAL`.
It reads the offset again and scans the DLQ through its observed end offset. No redelivery in this window does not
prove that redelivery is impossible under other conditions.

## Run it

Use Java 21, Maven and Docker. From the repository root:

```shell
mvn -Pall -pl :scs-dlq-fixture -am verify
mvn -Pall -pl :scs-dlq-fixture -am verify "-DscsDlq.runs=10"
```

By default this runs each case three times. The module writes one
[`streamjack.dev/history/v1alpha1`](../../docs/design.md#delivery-history-contract-streamjackdevhistoryv1alpha1)
file per run and a `summary.txt` under `studies/scs-dlq-fixture/target/histories/`. It judges each history with
`DeliveryChecks.missingExpectedDestination` and re-reads the JSON with the strict `HistoryReader` to verify
the result. The history names the observation source for every event; it does not use a cross-source clock.
If an observation fails, the history is `PARTIAL` and lists the reasons. An incomplete or `INCONCLUSIVE` run
fails the build. The checked-in [sample histories](src/test/resources/histories/) replay
without Docker with `mvn -Pall -pl :scs-dlq-fixture -am test`.

## Versions

| Component | Version |
|---|---|
| Spring Cloud Stream and Kafka binder (Maven Central release) | 5.1.0 |
| Spring Boot | 4.2.0 |
| Spring Framework | 7.1.0 |
| Spring for Apache Kafka (`spring-kafka`) | 4.2.0 |
| Spring Integration Kafka | 7.2.0 |
| Kafka client (`kafka-clients`) | 4.4.0 |
| Jackson used by the binder and history writer | 3.1.8 |
| Jackson used by the core history reader | 2.21.8 |
| Testcontainers | 2.0.5 |
| Kafka broker image | `apache/kafka:4.2.1` |

The module uses the Spring Boot parent and Spring Cloud Stream BOM, not the reactor's Quarkus BOM.
The Kafka client and Spring versions were checked with `mvn -Pall -pl :scs-dlq-fixture -am dependency:tree`.
Because it uses the Spring Boot parent, the module declares its own streamjack version;
bump it with the other modules on release.

## Results

The local run used Windows 11, Java 21.0.13, Maven 3.9.11, and Docker Engine 29.5.2.
`mvn -q -Pall -pl :scs-dlq-fixture -am verify` took 3 minutes 58 seconds for the default 12 runs.

| Case | FAIL | PASS | INCONCLUSIVE |
|---|---:|---:|---:|
| Control, `maxAttempts=1` | 0/3 | 3/3 | 0/3 |
| Redelivery control, `maxAttempts=1` | 0/3 | 3/3 | 0/3 |
| DLQ write fails, `maxAttempts=1` | 3/3 | 0/3 | 0/3 |
| DLQ write fails, `maxAttempts=3` | 3/3 | 0/3 | 0/3 |

All three redelivery controls had no commit before restart and saw redelivery, a covering commit, and
a matching DLQ record afterward. The regular control read the matching DLQ record in all three runs.
In the six failing runs the broker rejected the DLQ copy, we found no DLQ record with the input key,
and there was no redelivery after restart within the observation window. All 12 histories gave the
same verdict on strict replay.

## What this does and does not reproduce

On 5.1.0, the DLQ failure is swallowed: polling does not throw, but the offset advances past the record.
This is the known [Spring Cloud Stream #3350](https://github.com/spring-cloud/spring-cloud-stream/issues/3350)
behavior, reported by others, not discovered by streamjack.

On `main` at `021d155`, after #3350, polled consumers still commit even though the failure is no longer swallowed:
that is [#3373](https://github.com/spring-cloud/spring-cloud-stream/issues/3373), reported by us.
The evidence for that behavior is in [PR #3374](https://github.com/spring-cloud/spring-cloud-stream/pull/3374),
not in this fixture: `main` is a snapshot, and this fixture pins a release.
