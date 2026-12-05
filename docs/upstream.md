# Upstream reports

Problems found while testing Kafka consumers, reported to the projects that own the code. Each report has a
standalone reproducer, and when someone proposes a fix, the same reproducer is run against it on a real broker.

## How a report is made

1. **Reproduce it outside streamjack.** A small project with one dependency on the framework under test, a real
   broker (Testcontainers), and a control case that passes.
2. **Assert what happens today.** The reproducer's tests describe the current behavior, so they pass while the
   problem exists and start failing when it is fixed. A test that flips is the signal.
3. **Check versions and duplicates** before reporting: the latest release, and the project's open and closed issues.
4. **Verify a proposed fix the same way.** Build the framework at the fix and at its base commit, run the reproducer
   against both, and post the before/after numbers on the pull request.

Status below is what the project has said, not our opinion: **reported** (no maintainer response yet), **confirmed**
(a maintainer agreed it is a bug), **fixed** (a fix is in a release).

## Reports

| Issue | Problem | Found by | Reproducer | Fix | Status |
|---|---|---|---|---|---|
| SmallRye Reactive Messaging [#3655](https://github.com/smallrye/smallrye-reactive-messaging/issues/3655) (2026-12-04) | With `failure-strategy=delayed-retry-topic` and concurrent processing, the retry consumer commits past a record that is still being retried. If the application is killed, that record is not processed again and does not reach the dead-letter topic. | The [loss fuzzer](loss-fuzzer.md) | [smallrye-delayed-retry-commit-repro](https://github.com/mosTavassoli/smallrye-delayed-retry-commit-repro/tree/a1faa99) | [PR #3656](https://github.com/smallrye/smallrye-reactive-messaging/pull/3656) by ChiradeepDhar; [verified before/after](https://github.com/smallrye/smallrye-reactive-messaging/pull/3656#issuecomment-7435375712) on Windows; the loss fuzzer also [processes every record with it](loss-fuzzer.md#checking-a-proposed-fix) | Reported; fix awaiting maintainer review |
| Spring for Apache Kafka [#5012](https://github.com/spring-projects/spring-kafka/issues/5012) (2026-12-01) | The share consumer's default synchronous commit path drops per-partition acknowledgement failures without logging them. Asynchronous commits log them, and a configured callback receives them. | A side probe of share-group acknowledgements, not the streamjack runner | [spring-kafka-share-silent-ack-repro](https://github.com/mosTavassoli/spring-kafka-share-silent-ack-repro) | [PR #5017](https://github.com/spring-projects/spring-kafka/pull/5017) by karanratra; [verified before/after](https://github.com/spring-projects/spring-kafka/pull/5017#issuecomment-7435608227) on Windows | Reported; fix awaiting maintainer review |
| SmallRye Reactive Messaging [#3636](https://github.com/smallrye/smallrye-reactive-messaging/issues/3636) (2026-11-24) | With Kafka share groups, lock renewal does not keep the lock for a handler slower than the lock; the record is redelivered, and a later record is acknowledged by the broker but never reaches the handler. | The [share-group redelivery](share-group-redelivery.md) experiments | [smallrye-share-group-renewal-repro](https://github.com/mosTavassoli/smallrye-share-group-renewal-repro) | Sketched by a maintainer, not yet published | Confirmed (2026-11-26); fix not yet released |

Verification of a proposed fix covers the reproducer's scenario only, on the platforms named in the linked comment.
The project's own review and tests decide whether the fix is complete.

## Checked, no bug found

| What | Result |
|---|---|
| SmallRye `ordered=key` across a forced kill | 40 of 40 scheduled attempts on Windows and Linux confirmed the documented behavior: the committed offset stopped at the unfinished record and a replacement received it ([results](ordered-key-crash-results.md)). |

## Contributions

| Project | Change | Status |
|---|---|---|
| Quarkus LangChain4j workshop | [PR #479](https://github.com/quarkusio/quarkus-workshop-langchain4j/pull/479): configurable model endpoint and name for OpenAI-compatible providers, for [#342](https://github.com/quarkusio/quarkus-workshop-langchain4j/issues/342) | Merged 2026-12-04 |
