<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo-dark.svg">
  <img alt="streamjack" src="docs/assets/logo-light.svg" width="360">
</picture>

[![release](https://img.shields.io/github/v/release/mosTavassoli/streamjack)](https://github.com/mosTavassoli/streamjack/releases/latest)
[![license](https://img.shields.io/github/license/mosTavassoli/streamjack)](LICENSE)

**Kill your Kafka consumer mid-flight and see what you lost.**

Streamjack starts your Kafka app, stops it in the middle of its work, restarts it, and tells you which results are
missing or there twice. It works on ordinary consumers and on AI agents that read from Kafka. Your app runs in its
own process and needs no Streamjack library.

## See it catch a bug

You need Java 21, Maven 3.9+, and Docker running Linux containers. No broker, model service, or API key.

```sh
mvn -Pall -pl :loss-fuzzer -am verify
```

This runs a bundled SmallRye consumer, not your app. It sends four records, kills the consumer about four seconds
later, restarts it, and checks each record. From one run on Quarkus 4.0.1, SmallRye Reactive Messaging 5.0.0, and
Kafka 4.2.1:

| Case | Processed | Lost |
|---|---|---|
| Sequential processing | 4/4 | None |
| Concurrent processing, retry in flight | 3/4 | `fail-slow` |

**A green build means the loss was reproduced.** It became
[SmallRye #3655](https://github.com/smallrye/smallrye-reactive-messaging/issues/3655). This is one partition and one
crash moment, not proof that sequential processing is always safe. [How it works](studies/loss-fuzzer/README.md).

## Test your own consumer

Follow the [quickstart](docs/test-your-consumer.md): one YAML file, one command. Streamjack can start a
throwaway Kafka for each run (`--disposable-kafka`). It checks an output topic or, when built from a checkout,
[your database](docs/test-your-consumer.md#check-results-in-a-database). If your app or
agent calls a tool, a [fake HTTP action](docs/test-your-consumer.md#count-simulated-http-actions) counts missing or
repeated calls without real refunds or emails.

A clean result covers only the crash you tested. It does not prove that the consumer can never lose or repeat work.

You do not have to guess when to kill it. When built from a checkout, `explore` kills your app just before and just after
its first commits and repeats every problem ([guide](docs/test-your-consumer.md#find-the-kill-moment-automatically)).

## What it found

We reported eight problems to Spring, SmallRye, Micronaut, and Svix, or confirmed ones that others had reported. Each has a
runnable reproducer. See [upstream reports](docs/upstream.md) for the status and who fixed what.

We also killed [five open-source Kafka apps that we did not write](studies/outside-apps/README.md) at their offset
commits. None lost a record. Four had the right final result, and Svix Bridge sometimes stored a message twice. This
was an experiment with its own test code. The released tool cannot do it.

<a name="findings"></a>

The [studies](studies/README.md) hold every experiment with its plan, results, and data, including null results.

## AI agent safety

A separate runner checks whether an AI agent that reads and writes Kafka events stays safe under hostile events while
still doing its job. [Try it without an API key](docs/pilot.md) or
[watch the demo](https://mostavassoli.github.io/streamjack/).

## What is where

| Folder | What it holds |
|---|---|
| `streamjack-consumer/` | The tool: runs, stops, and restarts your app |
| `streamjack-core/` | Checks, contracts, and reports. No Kafka or AI dependency |
| `consumer-testkit/` | Shared test helpers |
| `agent/` | The agent-safety runner, its sample agent, scenarios, and benchmark |
| `studies/` | Experiments, each with its own code, plan, results, and data |
| `tools/` | The weekly check of upstream issues |
| `docs/` | [Guides and design](docs/README.md) |

## Build

```sh
mvn verify          # the consumer tool
mvn -Pall verify    # everything, as CI runs it
```

Both need Docker. No build contacts a model service. For a quick check without Docker, run
`mvn -pl streamjack-core test`.

## Safety

Use streamjack only with apps and Kafka clusters you own, in disposable environments. The experiments launch and kill
only their own processes. In the agent-safety scenarios, all secrets are synthetic canaries and all privileged tools
are simulated.

[Changelog](CHANGELOG.md) · [Security](SECURITY.md) · [Apache License 2.0](LICENSE)
