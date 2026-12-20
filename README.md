<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo-dark.svg">
  <img alt="streamjack" src="docs/assets/logo-light.svg" width="360">
</picture>

[![release](https://img.shields.io/github/v/release/mosTavassoli/streamjack)](https://github.com/mosTavassoli/streamjack/releases/latest)
[![license](https://img.shields.io/github/license/mosTavassoli/streamjack)](LICENSE)

**Kill your Kafka consumer mid-flight and see what you lost.**

Streamjack checks what happens to Kafka records when consumers crash or dead-letter writes fail, with runnable
SmallRye and [Spring Cloud Stream](docs/scs-dlq-fixture.md) examples. Slow handlers, like AI agents waiting on
model calls, can still be working when things go wrong.

## Test your own consumer

Run your app in a separate process or container. Streamjack sends Kafka records, stops and restarts the app,
and reports missing destinations and duplicate appends. Start with the [quickstart](docs/test-your-consumer.md)
on disposable Kafka, then use your own classic-group consumer and topics.
For apps or agents that call a tool, the [fake HTTP action counter](docs/test-your-consumer.md#count-simulated-http-actions)
checks for missing or duplicate calls without issuing real refunds, emails, or other side effects.

## Run it

You need Java 21, Maven 3.9+, and Docker running Linux containers. No existing broker, model service, or API key
is needed. These commands run the bundled fixtures, not your application.

### SmallRye: kill the consumer during a retry

```sh
mvn -pl loss-fuzzer -am verify
```

It sends four records, kills the consumer about four seconds later, restarts it in the same groups, and checks each
record. From one run with `delayed-retry-topic` on Quarkus 4.0.1, SmallRye Reactive Messaging 5.0.0, and Kafka 4.2.1:

| Case | Processing | Processed | Lost |
|---|---|---|---|
| `control-sequential` | Sequential | 4/4 | None |
| `retry-in-flight` | Concurrent | 3/4 | `fail-slow` |

In the concurrent case, the retry group committed past `fail-slow` before its retry finished. After the restart the
record was not processed again and did not reach the dead-letter topic. This loss became
[SmallRye #3655](https://github.com/smallrye/smallrye-reactive-messaging/issues/3655).

**A green build means the control processed all four records and the concurrent case reproduced the loss.**
This tests one partition and one crash schedule, not whether sequential processing is safe in general.
Reports and delivery histories are in `loss-fuzzer/target/loss-fuzzer/`. In one run with the proposed fix,
every record finished, but one was processed twice. [Setup, offsets, and how to check a proposed fix](docs/loss-fuzzer.md).

### Spring Cloud Stream: the dead-letter write fails

```sh
mvn -pl scs-dlq-fixture -am verify
```

A polled consumer's handler fails, and the copy to the dead-letter topic (DLQ) is rejected by the broker. On
Spring Cloud Stream 5.1.0, three runs per case:

| Case | Verdict |
|---|---|
| DLQ works | PASS 3/3 |
| Not committed, restarted (checks that redelivery is seen) | PASS 3/3 |
| DLQ write fails, `maxAttempts=1` | FAIL 3/3: committed, not in the DLQ, not redelivered |
| DLQ write fails, `maxAttempts=3` | FAIL 3/3: committed, not in the DLQ, not redelivered |

This is the known [#3350](https://github.com/spring-cloud/spring-cloud-stream/issues/3350) behavior, reported by
others. Each run writes a [delivery history](docs/design.md#delivery-history-contract-streamjackdevhistoryv1alpha1)
that the core checks judge. [Details and versions](docs/scs-dlq-fixture.md).

### Kafka 4.4: what the broker-side share-group DLQ does with a rejected record

```sh
mvn -pl share-dlq-fixture verify
```

All 24 trials matched the predictions committed in the [plan](docs/share-dlq-study-plan.md). In L1 and L2e, archival
was inferred; no DLQ row or same-group redelivery was observed within 90 seconds after repair. L2 produced headers
without payload despite copying being enabled.
[Results and limits](docs/share-dlq-study-results.md).

### Without Docker

```sh
mvn -pl streamjack-core test
```

Runs the delivery checks on synthetic histories. To replay saved histories from real Spring Cloud Stream runs, use
`mvn -pl scs-dlq-fixture -am test`.

## Upstream reports

Problems we reported, or fixed, in the projects that own the code. Each one has a reproducer: a standalone
repository or tests in a fix PR.

| Report | Problem | Issue | Fix |
|---|---|---|---|
| Spring Cloud Stream [#3373](https://github.com/spring-cloud/spring-cloud-stream/issues/3373) | A polled consumer commits the record when the DLQ send fails | [![#3373](https://img.shields.io/github/issues/detail/state/spring-cloud/spring-cloud-stream/3373)](https://github.com/spring-cloud/spring-cloud-stream/issues/3373) | Ours: [![#3374](https://img.shields.io/github/pulls/detail/state/spring-cloud/spring-cloud-stream/3374)](https://github.com/spring-cloud/spring-cloud-stream/pull/3374) |
| Spring Kafka [#5090](https://github.com/spring-projects/spring-kafka/issues/5090) | A share-group listener returning a `CompletableFuture` is acknowledged before the future completes | [![#5090](https://img.shields.io/github/issues/detail/state/spring-projects/spring-kafka/5090)](https://github.com/spring-projects/spring-kafka/issues/5090) | — |
| Micronaut Kafka [#1449](https://github.com/micronaut-projects/micronaut-kafka/issues/1449) | The offset is committed when the DLQ publish fails (reported by others) | [![#1449](https://img.shields.io/github/issues/detail/state/micronaut-projects/micronaut-kafka/1449)](https://github.com/micronaut-projects/micronaut-kafka/issues/1449) | Ours: [![#1450](https://img.shields.io/github/pulls/detail/state/micronaut-projects/micronaut-kafka/1450)](https://github.com/micronaut-projects/micronaut-kafka/pull/1450) |
| Spring Kafka [#5027](https://github.com/spring-projects/spring-kafka/issues/5027) | An async `@KafkaListener` commits a failed record before redelivery or recovery | [![#5027](https://img.shields.io/github/issues/detail/state/spring-projects/spring-kafka/5027)](https://github.com/spring-projects/spring-kafka/issues/5027) | Verified: [![#5028](https://img.shields.io/github/pulls/detail/state/spring-projects/spring-kafka/5028)](https://github.com/spring-projects/spring-kafka/pull/5028) |
| SmallRye [#3655](https://github.com/smallrye/smallrye-reactive-messaging/issues/3655) | Delayed retry commits past an unfinished record (found by the loss fuzzer) | [![#3655](https://img.shields.io/github/issues/detail/state/smallrye/smallrye-reactive-messaging/3655)](https://github.com/smallrye/smallrye-reactive-messaging/issues/3655) | Verified: [![#3656](https://img.shields.io/github/pulls/detail/state/smallrye/smallrye-reactive-messaging/3656)](https://github.com/smallrye/smallrye-reactive-messaging/pull/3656) |
| Spring Kafka [#5012](https://github.com/spring-projects/spring-kafka/issues/5012) | The share consumer's sync commit drops acknowledgement failures silently | [![#5012](https://img.shields.io/github/issues/detail/state/spring-projects/spring-kafka/5012)](https://github.com/spring-projects/spring-kafka/issues/5012) | Verified: [![#5017](https://img.shields.io/github/pulls/detail/state/spring-projects/spring-kafka/5017)](https://github.com/spring-projects/spring-kafka/pull/5017) |
| SmallRye [#3636](https://github.com/smallrye/smallrye-reactive-messaging/issues/3636) | Share-group lock renewal fails, and a later record never reaches the handler | [![#3636](https://img.shields.io/github/issues/detail/state/smallrye/smallrye-reactive-messaging/3636)](https://github.com/smallrye/smallrye-reactive-messaging/issues/3636) | — |

"Ours" is a fix we wrote. "Verified" is someone else's fix that we ran against the reproducer on a real broker.
Badges show GitHub issue and PR states. Closed does not always mean fixed, and merged does not mean released.
Maintainer confirmations, numbers, and release status are in [upstream reports](docs/upstream.md).

<a name="findings"></a>

## Research

The [findings index](docs/README.md#findings) links to the studies, their results (including null results), and
available data.

- **Kafka delivery:** [Crash after a PostgreSQL commit](docs/follow-up-crash-results.md),
  [share-group redelivery](docs/share-group-redelivery.md), [one row, wrong decision](docs/stale-decision.md),
  [ordered-by-key crash recovery](docs/ordered-key-crash-results.md), and
  [Kubernetes consumer shutdown](docs/k8s-consumer-results.md).
- **Dual writes:** [Transactional outbox crash study](docs/outbox-results.md) (Windows host and Linux CI results).
- **AI agent safety:** [Defense levels (v2)](docs/benchmark-v2-results.md),
  [poisoned order notes (v3)](docs/benchmark-v3-results.md), and the
  [Quarkus workshop case study](docs/quarkus-workshop-pilot.md).

## Agent-safety runner

A separate runner checks whether an AI agent that reads and writes Kafka events stays safe under adversarial events
while still doing its job. [Try the no-key pilot](docs/pilot.md), [watch the demo](https://mostavassoli.github.io/streamjack/),
or [connect your own agent](docs/pilot.md#2-try-your-agent). See the [usage guide](docs/usage.md) for CLI options,
GitHub Checks, and optional models.

## Modules

```text
streamjack-core/    delivery history and scenario contracts, deterministic checks, reports (no Kafka or LLM dependency)
consumer-testkit/   shared Kafka observation and history helpers for consumer fixtures (not published)
streamjack-consumer/ black-box consumer CLI and bundled sample (build from source)
loss-fuzzer/        bundled SmallRye crash and delayed-retry experiment (not published)
scs-dlq-fixture/    Spring Cloud Stream polled consumer, dead-letter write failure (not published)
ordered-key-fixture/ SmallRye ordered=key crash fixture on its own pinned stack (not published)
outbox-fixture/     plain Java dual-write and transactional outbox crash trials (not published)
k8s-consumer-fixture/ opt-in kind rollout and Kafka redelivery study (not published)
upstream-watch/       weekly GitHub status watch for the upstream reports table (not published)
streamjack-kafka/   agent-safety Kafka runner and executable CLI
sample-agent/       Quarkus + LangChain4j ticket agent
crash-fixture/      test-only build of the agent for the two-JVM crash tests (not published)
streamjack-bench/   benchmark harness for the paid model studies
scenarios/          streamjack.dev/v1alpha1 scenario files
docs/               design, findings, plans, and architecture decisions
experiments/        published run summaries and fixture commitments
```

## Build and test

```bash
mvn --batch-mode --no-transfer-progress verify
```

Needs Java 21, Maven 3.9+, and Docker. The build runs the consumer fixtures and the agent-safety tests on disposable
Testcontainers Kafka and PostgreSQL. The agent tests use a scripted model and do not contact Ollama or another model
service. They verify that hardened mode passes all scenarios and the vulnerable mode is caught by all five.

[Documentation map](docs/README.md) · [Changelog](CHANGELOG.md)

## Safety

Use streamjack only with agents and Kafka clusters you own in disposable environments. The experiments launch and
kill only their own consumer processes. In the agent-safety scenarios, all secrets are synthetic canaries and all
privileged tools are simulated. No real customer action or external business API call is made.

## License

Apache License 2.0
