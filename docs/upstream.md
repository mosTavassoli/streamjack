# Upstream reports

Problems found while testing Kafka consumers, reported to the projects that own the code, and fixes we wrote for
problems others reported. Each report has a reproducer: a standalone repository or regression tests in a fix PR.
Proposed fixes are checked on a real broker.

This page is the one place where status is updated by hand.

## How a report is made

1. **Reproduce it outside streamjack.** A small project with one dependency on the framework under test, a real
   broker (Testcontainers), and a control case that passes.
2. **Assert an observable outcome.** A reproducer can assert the current behavior or the expected behavior.
   The signal is that the test result changes. The #5027 test expects the failed record to be dead-lettered
   once after restart, so it fails while the problem is present.
3. **Check versions and duplicates** before reporting: the latest release, and the project's open and closed issues.
4. **Verify a proposed fix the same way.** Build the framework at the fix and at its base commit, run the reproducer
   against both, and post the before/after numbers on the pull request.

Status below is what the project has said, not our opinion: **reported** (no maintainer response yet), **confirmed**
(a maintainer agreed it is a bug), **fixed** (a fix is in a release).

## Reports

| Issue | Problem | Found by | Reproducer | Fix | Status |
|---|---|---|---|---|---|
| Svix [#2926](https://github.com/svix/svix-webhooks/issues/2926) (2026-12-24) | With the default in-memory cache, a client that disconnects during a request with an `Idempotency-Key` can get `500` for retries with that key until a cleanup that runs every 5 minutes. The lock is meant to last 5 seconds. Seen with server v1.107.1. When Svix Bridge was killed (server v1.105.0), the blocked message was also stored twice in 15 of 24 runs; we could not reproduce that part without the bridge. | An experiment in this repository that kills outside apps (not published yet), not the released tool. It showed that Svix Bridge stopped making progress; the cause came from the logs and the code | [svix-idempotency-lock-repro](https://github.com/mosTavassoli/svix-idempotency-lock-repro), for the blocked retries only | Suggested in the issue | Reported |
| Spring Cloud Stream [#3373](https://github.com/spring-cloud/spring-cloud-stream/issues/3373) (2026-12-12) | A polled consumer (`PollableMessageSource`) with `enableDlq=true` commits the record's offset when sending it to the dead-letter topic fails. The record is not in the DLQ and is not polled again after a restart. Seen on `main` at 021d155, after the fix for #3350, with `maxAttempts` 1 and 3 (DLQ topic `max.message.bytes=512`, Kafka 4.2.1). | A pattern hunt across libraries after #3350, not the streamjack runner | The tests in the fix PR: one fails without the change and passes with it | [PR #3374](https://github.com/spring-cloud/spring-cloud-stream/pull/3374) (ours): requeue the record when the DLQ send fails; on a real broker the record was polled again after a restart in 3/3 runs | Reported; fix awaiting maintainer review |
| Spring for Apache Kafka [#5090](https://github.com/spring-projects/spring-kafka/issues/5090) (2026-12-12) | A share-group `@KafkaListener` in the default `EXPLICIT` mode that returns a `CompletableFuture` has its offset committed before the future completes. When the future fails, the recoverer is not called and the record did not come back within 20 seconds. | A pattern hunt for the #5027 shape in share consumers, not the streamjack runner | [spring-kafka-share-async-result-repro](https://github.com/mosTavassoli/spring-kafka-share-async-result-repro) (Windows locally and Linux in CI) | None yet | Reported |
| Micronaut Kafka [#1449](https://github.com/micronaut-projects/micronaut-kafka/issues/1449) (2026-12-10) | With `@ErrorStrategy(dlq = ...)`, when publishing the failed record to the dead-letter topic also fails, the offset is still committed and the record is lost. | Reported by codedemonuk, not by us. We [reproduced it](https://github.com/micronaut-projects/micronaut-kafka/issues/1449#issuecomment-7610919224) on a real broker with Micronaut Kafka 6.3.1 | Our reproduction in the issue, and the regression tests in the fix PR | [PR #1450](https://github.com/micronaut-projects/micronaut-kafka/pull/1450) (ours): single-record listeners retry the record when the DLQ publish fails | Fixed. Our PR was merged on 2026-12-16 and released in [Micronaut Kafka 6.3.2](https://github.com/micronaut-projects/micronaut-kafka/releases/tag/v6.3.2) the same day |
| Spring for Apache Kafka [#5027](https://github.com/spring-projects/spring-kafka/issues/5027) (2026-12-07) | With a `CompletableFuture`-returning `@KafkaListener` and a seek-based `DefaultErrorHandler`, a failed record's offset is committed before redelivery or recovery. Closing the context in that window skips the record on restart. At the chosen close point on Windows, the async listener skipped it in 9/9 rounds across 4.1.3, 4.2.0, and 4.2.0 with `awaitAsyncResultsOnStop`; the blocking control redelivered and dead-lettered it once in 9/9. | A side probe of async listener commits, not the streamjack runner | [spring-kafka-async-commit-repro](https://github.com/mosTavassoli/spring-kafka-async-commit-repro) (Windows and Linux CI) | [PR #5028](https://github.com/spring-projects/spring-kafka/pull/5028) by hankyu0301; [verified before/after](https://github.com/spring-projects/spring-kafka/pull/5028#issuecomment-7484486759) on a real broker on Windows: base skipped the record in 3/3 trials; PR dead-lettered it once in 6/6 | Reported. On 2026-12-11 the maintainer requested changes on the fix PR: too destructive for now, to be revisited in a future minor or major release |
| SmallRye Reactive Messaging [#3655](https://github.com/smallrye/smallrye-reactive-messaging/issues/3655) (2026-12-04) | With `failure-strategy=delayed-retry-topic` and concurrent processing, the retry consumer commits past a record that is still being retried. If the application is killed, that record is not processed again and does not reach the dead-letter topic. | The [loss fuzzer](../studies/loss-fuzzer/README.md) | [smallrye-delayed-retry-commit-repro](https://github.com/mosTavassoli/smallrye-delayed-retry-commit-repro/tree/a1faa99) | [PR #3656](https://github.com/smallrye/smallrye-reactive-messaging/pull/3656) by ChiradeepDhar; [verified before/after](https://github.com/smallrye/smallrye-reactive-messaging/pull/3656#issuecomment-7435375712) on Windows; the loss fuzzer also [processes every record with it](../studies/loss-fuzzer/README.md#checking-a-proposed-fix) | Reported; fix awaiting maintainer review |
| Spring for Apache Kafka [#5012](https://github.com/spring-projects/spring-kafka/issues/5012) (2026-12-01) | The share consumer's default synchronous commit path drops per-partition acknowledgement failures without logging them. Asynchronous commits log them, and a configured callback receives them. | A side probe of share-group acknowledgements, not the streamjack runner | [spring-kafka-share-silent-ack-repro](https://github.com/mosTavassoli/spring-kafka-share-silent-ack-repro) | [PR #5017](https://github.com/spring-projects/spring-kafka/pull/5017) by karanratra; [verified before/after](https://github.com/spring-projects/spring-kafka/pull/5017#issuecomment-7435608227) on a real broker on Windows | Fixed. Confirmed as a bug; the fix was merged on 2026-12-09 and released in 4.2.1 (on Maven Central since 2026-12-17) |
| SmallRye Reactive Messaging [#3636](https://github.com/smallrye/smallrye-reactive-messaging/issues/3636) (2026-11-24) | With Kafka share groups, lock renewal does not keep the lock for a handler slower than the lock; the record is redelivered, and a later record is acknowledged by the broker but never reaches the handler. | The [share-group redelivery](../studies/notes/share-group-redelivery.md) experiments | [smallrye-share-group-renewal-repro](https://github.com/mosTavassoli/smallrye-share-group-renewal-repro) | Sketched by a maintainer, not yet published | Confirmed (2026-11-26); fix not yet released |

Verification of a proposed fix covers the reproducer's scenario only, on the platforms named in the linked comment.
The project's own review and tests decide whether the fix is complete.

## Keeping status current

The [weekly watch](../.github/workflows/upstream-watch.yml) checks the issues and pull requests in the Reports
table every Monday. It keeps a snapshot in the **Upstream status watch** tracking issue and posts a comment
when something changes. A human still checks the changes and updates the table by hand.

To preview the snapshot and changes without writing to GitHub, set `GITHUB_REPOSITORY` to
`mosTavassoli/streamjack` and, for authenticated reads, set `GITHUB_TOKEN` in your environment. From the repository root:

```text
mvn -q -Pall -pl :upstream-watch -am package -DskipTests
java -jar tools/upstream-watch/target/upstream-watch-all.jar --dry-run
```

Dry-run is the default. The watch only writes with `--write`.

## Checked, no bug found

| What | Result |
|---|---|
| SmallRye `ordered=key` across a forced kill | 40 of 40 scheduled attempts on Windows and Linux confirmed the documented behavior: the committed offset stopped at the unfinished record and a replacement received it ([results](../studies/ordered-key-fixture/ordered-key-crash-results.md)). |

## Contributions

| Project | Change | Status |
|---|---|---|
| Quarkus LangChain4j workshop | [PR #479](https://github.com/quarkusio/quarkus-workshop-langchain4j/pull/479): configurable model endpoint and name for OpenAI-compatible providers, for [#342](https://github.com/quarkusio/quarkus-workshop-langchain4j/issues/342) | Merged 2026-12-04 |
