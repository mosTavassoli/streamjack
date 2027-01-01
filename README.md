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

## Quickstart: no build needed

Download [`streamjack-consumer-cli.jar`](https://github.com/mosTavassoli/streamjack/releases/latest/download/streamjack-consumer-cli.jar)
and [`sample.yaml`](https://github.com/mosTavassoli/streamjack/releases/latest/download/sample.yaml) into an empty
folder. You need Java 21, Docker Engine 28.3.3 or later running Linux containers, and local port `9092` free. Run this
in that folder:

```text
java -jar streamjack-consumer-cli.jar run sample.yaml sample-run --disposable-kafka
```

The sample consumer is bundled in the JAR. Streamjack starts Kafka, runs the sample, and removes the broker afterwards.
Expect `CLEAN`: one record in the output topic and one in the dead-letter topic, each seen once. No Maven, Kafka setup, or API key needed. [Full quickstart](docs/test-your-consumer.md#quickstart).

**Want to see a loss?** The [Kafka-to-PostgreSQL example](docs/test-your-consumer.md#kafka-to-postgresql-example)
tests a consumer that's broken on purpose. See which orders go missing, then change one word in its YAML and run it
again. Build from source for now; this example is not in 0.7.0.

## Test your own consumer

Follow the [guide](docs/test-your-consumer.md#test-your-own-consumer): one YAML file with your app's start command and
test records, one command. Streamjack can start a throwaway Kafka for each run (`--disposable-kafka`).
It checks an output topic or [your database](docs/test-your-consumer.md#check-results-in-a-database). If your app or
agent calls a tool, a [fake HTTP action](docs/test-your-consumer.md#count-simulated-http-actions) counts missing or
repeated calls without real refunds or emails.

A clean result covers only the crash you tested. It does not prove that the consumer can never lose or repeat work.

You do not have to guess when to kill it. With disposable Kafka, `explore` kills your app just before and just after each
of the first five commits that move the offset (you can change the number). If a record was possibly lost or repeated, it
tries that kill three more times. It does not work with the fake HTTP action. [Guide and limits](docs/test-your-consumer.md#find-the-kill-moment-automatically).

Not in 0.7.0 yet, only on `main`: `run` can also cut your app off from its database and kill it while it waits.
[Guide and limits](docs/test-your-consumer.md#kill-your-app-during-a-database-outage).

<a name="see-it-catch-a-bug"></a>
<a name="what-it-found"></a>

## What we tested

**With `explore`, before the 0.7.0 release:** Given only test YAML and no hand-picked crash time, it reproduced the known
[SmallRye #3655](https://github.com/smallrye/smallrye-reactive-messaging/issues/3655) case on one Windows machine. In
each of two runs with concurrent processing, it flagged `fail-slow` as possibly lost in all four trials after the first
commit. One run with sequential processing showed repeats but no loss.
[Configs and results](studies/loss-fuzzer/README.md#found-without-a-chosen-time). This was a known bug, not a new
discovery.

**With a database outage, not released yet:** Given only test YAML, `run` reported a record as possibly lost in the
unchanged Jitsu Bulker in 3 of 3 runs on one Windows machine. Without the outage, no record was lost in 4 runs. We already
knew this bug ([#1737](https://github.com/jitsucom/jitsu/issues/1737)) from our own experiment.
[Configs and results](studies/jitsu-outage/README.md).

**With custom experiments:** The [original SmallRye experiment](studies/loss-fuzzer/README.md) found the bug above
using a timed crash, before `explore` existed. In a separate [five-app study](studies/outside-apps/README.md),
we saw no lost record. Telegraf and Redpanda Connect repeated some output, which their guarantees allow, and Svix Bridge
sometimes stored a message twice. These were experiments with their own test code.
See [upstream reports](docs/upstream.md) for reproducers, who found each issue, and fix status.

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

To rerun the original SmallRye experiment with Java 21, Maven 3.9+, and Docker, use
`mvn -Pall -pl :loss-fuzzer -am verify`. A passing test reproduces the loss in that fixture, not in your own app.

## Safety

Use streamjack only with apps and Kafka clusters you own, in disposable environments. The experiments launch and kill
only their own processes. In the agent-safety scenarios, all secrets are synthetic canaries and all privileged tools
are simulated.

[Changelog](CHANGELOG.md) · [Security](SECURITY.md) · [Apache License 2.0](LICENSE)
