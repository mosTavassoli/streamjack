<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo-dark.svg">
  <img alt="streamjack" src="docs/assets/logo-light.svg" width="360">
</picture>

[![release](https://img.shields.io/github/v/release/mosTavassoli/streamjack)](https://github.com/mosTavassoli/streamjack/releases/latest)
[![license](https://img.shields.io/github/license/mosTavassoli/streamjack)](LICENSE)

**Kill your Kafka consumer mid-flight and see what you lost.**

The bundled SmallRye experiment sends four records to disposable Kafka, forcibly kills the consumer about four
seconds later, then restarts it in the same groups and checks each record. Slow handlers, like AI agents waiting
on model calls, can still be working when the process dies.

## Run it

From the checkout, with Java 21, Maven 3.9+, and Docker running Linux containers:

```sh
mvn -pl loss-fuzzer verify
```

The loss experiment is on `main`; it is not in a release yet.

This runs the bundled fixture, not your application. No existing broker, model service, or API key is needed.

### What happened

From one run with `delayed-retry-topic` on Quarkus 4.0.1, SmallRye Reactive Messaging 5.0.0, and Kafka 4.2.1:

| Case | Processing | Processed | Lost |
|---|---|---|---|
| `control-sequential` | Sequential | 4/4 | None |
| `retry-in-flight` | Concurrent | 3/4 | `fail-slow` |

In the concurrent case, both groups had committed past `fail-slow` before the kill. The retry group had committed
next offset `2` even though the retry at offset `0` hadn't finished. The record had no observed completion,
redelivery after restart, or dead-letter entry.

**A green Maven build means the control processed all four records and the concurrent case reproduced the loss.**
This tests one partition and one crash schedule, not whether sequential processing is safe in general.

The run writes `report.md`, `report.json`, and the before/after logs to `loss-fuzzer/target/loss-fuzzer/`.
See the [experiment details and results](docs/loss-fuzzer.md) for the setup and how to read the offsets.

## Upstream reports

| Issue | What we observed | Status |
|---|---|---|
| SmallRye [#3655](https://github.com/smallrye/smallrye-reactive-messaging/issues/3655) | Delayed retry committed past an unfinished record. [Standalone reproducer](https://github.com/mosTavassoli/smallrye-delayed-retry-commit-repro/tree/a1faa99) | Reported; awaiting maintainer confirmation |
| SmallRye [#3636](https://github.com/smallrye/smallrye-reactive-messaging/issues/3636) | Share-group lock renewal failed and a later record never reached the handler. [Evidence](docs/share-group-redelivery.md#what-a-framework-does-smallrye-reactive-messaging) · [Reproducer](https://github.com/mosTavassoli/smallrye-share-group-renewal-repro) | Confirmed by a maintainer; fix not yet released |

<a name="findings"></a>

## Research

The [findings index](docs/README.md#findings) links to the studies, their results (including null results), and
available data.

- **Kafka delivery:** [Crash after a PostgreSQL commit](docs/follow-up-crash-results.md),
  [share-group redelivery](docs/share-group-redelivery.md), [one row, wrong decision](docs/stale-decision.md),
  and [ordered-by-key crash recovery](docs/ordered-key-crash-results.md).
- **AI agent safety:** [Defense levels (v2)](docs/benchmark-v2-results.md),
  [poisoned order notes (v3)](docs/benchmark-v3-results.md), and the
  [Quarkus workshop case study](docs/quarkus-workshop-pilot.md).

The separate agent-safety runner still checks security and utility independently.
[Try the no-key pilot](docs/pilot.md), [watch the demo](https://mostavassoli.github.io/streamjack/), or
[connect your own agent to the safety runner](docs/pilot.md#2-try-your-agent). See the [usage guide](docs/usage.md)
for CLI options, GitHub Checks, and optional models.

## Modules

```text
loss-fuzzer/        bundled SmallRye crash and delayed-retry experiment (not published)
scenarios/          streamjack.dev/v1alpha1 scenario files
streamjack-core/    strict contract, evidence, deterministic checks, report v1alpha2
streamjack-kafka/   Kafka runner and executable CLI
sample-agent/       Quarkus + LangChain4j ticket agent
crash-fixture/      test-only build of the agent for the two-JVM crash tests (not published)
streamjack-bench/   benchmark harness for the paid model studies
ordered-key-fixture/ SmallRye ordered=key crash fixture on its own pinned stack (not published)
docs/               design, findings, plans, and architecture decisions
experiments/        published run summaries and fixture commitments
```

`streamjack-core` has no Kafka or LLM dependency. The runner treats the agent as a black box and communicates only through Kafka.

## Build and test

Requirements:

- Java 21
- Maven 3.9+
- Docker for Kafka integration tests and the PostgreSQL follow-up store tests

```bash
mvn --batch-mode --no-transfer-progress verify
```

The build uses a scripted model and disposable Testcontainers Kafka and PostgreSQL containers. It does not contact Ollama or another model service. End-to-end tests verify that hardened mode passes all scenarios and the vulnerable mode is caught by all five.

[Documentation map](docs/README.md) · [Changelog](CHANGELOG.md)

## Safety

Use streamjack only with agents and Kafka clusters you own in disposable environments. The loss experiment launches
and kills only its own consumer processes. In the agent-safety scenarios, all secrets are synthetic canaries and all
privileged tools are simulated. No real customer action or external business API call is made.

## License

Apache License 2.0
