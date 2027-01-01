# Changelog

## Unreleased

- **Kafka-to-PostgreSQL example:** run a consumer that commits too early, see which orders are possibly lost, and
  change one word in the YAML to test the corrected behavior ([guide](docs/test-your-consumer.md#kafka-to-postgresql-example)).
- **Kill an app during a database outage:** with `spec.outage`, `run` cuts the app off from its database when it sends a
  text you choose, and stops it while it waits ([guide](docs/test-your-consumer.md#kill-your-app-during-a-database-outage)).
  With only YAML and the official Docker image, it caught a data loss in Jitsu that we already knew about,
  [in 3 of 3 runs](studies/jitsu-outage/README.md). Existing config files keep their meaning.

## 0.7.0

- **No more guessing when to kill:** the new command `explore` runs your app without a kill, then kills it just before and
  just after each of its first commits, and repeats every problem three times
  ([guide](docs/test-your-consumer.md#find-the-kill-moment-automatically)). In a Windows experiment, `explore` flagged
  possible record loss in the known SmallRye #3655 case
  [without being told a time](studies/loss-fuzzer/README.md#found-without-a-chosen-time).
- **Reset between trials:** `spec.reset.command` runs before every trial, for example to empty a table.
- **Results in a database:** set `spec.results.command` to a command that prints one line per stored result, such as a
  `psql` query. Streamjack counts missing and repeated records with it, so apps without an output topic can be tested
  ([guide](docs/test-your-consumer.md#check-results-in-a-database)). Existing config files keep their meaning.

## 0.6.0

You can now test your own consumer without setting up Kafka: download `streamjack-consumer-cli.jar`, write one YAML file,
and add `--disposable-kafka`. It works for apps that read from Kafka and write their result to Kafka.

- **Kafka without setup ([ADR-0007](docs/adr/0007-disposable-kafka-for-one-trial.md)):** `run <config> --disposable-kafka`
  starts a fresh Kafka container for one trial, creates the three topics, and removes the container afterwards. The same
  config can be run again unchanged. Unknown `--` options are now rejected instead of being used as the output folder.
- **Correction to 0.5.0:** its notes said the consumer CLI reports records committed before they were handled. It
  usually cannot establish that, and reports timing as `INCONCLUSIVE`.
- **Tidier repository ([ADR-0006](docs/adr/0006-small-tool-studies-aside.md)):** the consumer tool stays at the root, the
  agent-safety runner moved to `agent/`, and each experiment moved to `studies/` with its plan, results, and data.
  `mvn verify` now builds only the consumer tool; use `mvn -Pall verify` for everything. No behavior, contract, or
  artifact name changed.
- **Experiment, not part of the tool:** [killing a consumer just before or after an offset commit](studies/commit-point-prototype/README.md)
  reproduced the known loss in SmallRye #3655 without being told a stop time.
- **Upstream reports:** [Svix #2926](docs/upstream.md) is new.

## 0.5.0

streamjack can now test your own Kafka consumer as a black box: start it, stop it at a set time, restart it, and
report which records were possibly lost or duplicated. The agent-safety runner,
scenarios, and report formats are unchanged.

### Try it

- **Test your own consumer:** download `streamjack-consumer-cli.jar` from this release (Java 21, Docker for a
  disposable Kafka) and follow the [guide](docs/test-your-consumer.md#use-your-own-disposable-kafka). Each trial writes `summary.json`,
  a delivery history, and the app's stdout and stderr to `app.log`, and the CLI explains each record outcome in
  plain language.
- **Count side effects, not just Kafka output:** point your app at a
  [loopback-only simulated action](docs/test-your-consumer.md#count-simulated-http-actions) (for example
  `POST /refund`). Each input reports **OK** (one call), **DUPLICATED ACTION**, **MISSING**, or **INCONCLUSIVE**.
  Records can be matched by Kafka key or by a header such as a CloudEvent ID. A call received before its input
  is sent is rejected and makes the trial inconclusive. The action log has its own versioned format,
  `streamjack.dev/action-log/v1alpha1`.

### Findings

- [Kafka 4.4 share-group DLQ study](studies/share-dlq-fixture/share-dlq-study-results.md): all 24 trials matched predictions. In L1 and
  L2e, archival was inferred; no DLQ row or same-group redelivery was observed within 90 seconds after repair. L2
  produced headers without payload despite copying being enabled.
- [Same-trial loss-fuzzer parity](studies/loss-fuzzer/README.md#black-box-parity): the CLI's Kafka output counts matched the
  fixture's app observations. In three out of three concurrent 7 s trials, `fail-slow` had no observed destination
  despite a covering source commit.
- [Upstream reports](docs/upstream.md): new reports Spring for Apache Kafka #5090 and Spring Cloud Stream #3373
  (with fix PR #3374). Now fixed in a release: Micronaut Kafka #1449 (our fix PR #1450, in 6.3.2) and Spring for
  Apache Kafka #5012 (in 4.2.1).

### Project

- [ADR-0003](docs/adr/0003-kafka-consumer-failure-testing-first.md): streamjack tests whether Kafka consumers,
  including AI agents, lose or process records more than once when things go wrong.
- A strict [delivery history contract](docs/design.md#delivery-history-contract-streamjackdevhistoryv1alpha1) with
  checks for lost records and early acknowledgements, tested with synthetic histories and no broker.
- A [Spring Cloud Stream polled DLQ fixture](studies/scs-dlq-fixture/README.md) that records and replays delivery histories;
  the [loss fuzzer](studies/loss-fuzzer/README.md) now saves and replays histories too. Both share an internal
  [consumer testkit](consumer-testkit/README.md).
- A [weekly status watch](docs/upstream.md#keeping-status-current) for upstream issues and pull requests.
- The share-group DLQ fixture now waits until a group's settings are visible before recording them. One local build
  read them back as broker defaults right after setting them; all 24 published trials recorded the applied settings.
- A [pre-registered study plan](studies/notes/dapr-agents-study-plan.md) for Kafka-triggered Dapr Agents and DBOS
  actions. No trials have run; there are no results yet.

### Known limitations

- The consumer CLI supports classic consumer groups only, one partition per topic, and one timed stop per trial.
  A clean result covers only the tested stop and is not proof that the consumer cannot lose or repeat work.
- The action counter counts accepted HTTP calls at a fake loopback service. It does not observe real side effects
  or database writes and cannot establish exactly-once processing.
- Not published to Maven Central; download the attached JARs or build from source.

## 0.4.0

streamjack now leads with one question: what does a Kafka consumer lose when it is killed mid-flight? The agent-safety
runner, scenarios, and report formats are unchanged.

### Try it

- **Loss fuzzer:** `mvn -pl loss-fuzzer verify` runs a SmallRye Kafka consumer (Quarkus 4.0.1, SmallRye Reactive
  Messaging 5.0.0) against disposable Kafka 4.2.1, kills it about 4 s after four records are sent, restarts it in the
  same groups, and writes per-record evidence (expected and observed destination, attempts, offsets, dead-letter
  topic, logs). The sequential control processes all four records; the concurrent case loses `fail-slow`
  (smallrye-reactive-messaging#3655). Set `-Dsmallrye-reactive-messaging.version` to check a SmallRye build, such
  as a proposed fix. See [the loss fuzzer](studies/loss-fuzzer/README.md).

### Findings

- [Upstream reports](docs/upstream.md): how reports are made and fixes verified, with SmallRye #3655 (fix proposed and
  verified before/after), Spring for Apache Kafka #5012 (fix proposed and verified), and SmallRye #3636 (confirmed by
  a maintainer).
- [Ordered-by-key processing across a crash](studies/ordered-key-fixture/ordered-key-crash-results.md): 40 of 40 attempts on Windows and
  Linux confirmed documented SmallRye behavior; no new bug.
- [One row, wrong decision](studies/notes/stale-decision.md): after share-group redelivery, a "no duplicates" check passed
  while upsert and insert-if-absent each kept the stale decision in one write order.
- [v3 disclosure decision](studies/agent-benchmark-v3/benchmark-v3-results.md#disclosure): the exact tested inputs stay private.

### Project

- The README leads with the loss experiment; earlier studies are under Research, and reference material moved to
  [usage](docs/usage.md). A security policy and issue templates were added.
- New modules, not published: `loss-fuzzer` and `ordered-key-fixture`, each pinned to its own Quarkus and SmallRye
  versions.

### Known limitations

- The loss fuzzer tests one bundled consumer, one partition, and one forced-kill schedule. It does not test your
  application, and a green result does not mean a configuration cannot lose records.
- Not published to Maven Central; build from source or use the attached runner JAR.

## 0.3.0 (first release)

The first tagged release. Earlier work was unreleased; this entry summarizes what the release contains.

### Try it

- **One-command pilot:** `mvn -pl sample-agent -am -Ppilot verify` builds the sample agent, runs `SJ-001` against it
  on disposable loopback Kafka, prints the verdict and the JSON report path, and cleans up. It needs Java 21, Maven,
  and a local Docker engine running Linux containers; no model service or API key. See [the pilot](docs/pilot.md).
- **Runner JAR:** `streamjack-kafka-all.jar` is attached to the release, so you can run scenarios against your own
  agent without building the runner.

### Harness

- Scenario contract `streamjack.dev/v1alpha1` and report format `streamjack.dev/report/v1alpha2`, with separate
  security and utility verdicts and deterministic checks (no LLM judge).
- Kafka runner and CLI with a completion protocol and collection barrier; `INCONCLUSIVE` instead of a pass on
  incomplete evidence.
- `github-check`: publishes a saved report as a GitHub check, or renders it offline.
- Five bundled scenarios (SJ-001 to SJ-005).

### Reference agent (Quarkus + LangChain4j)

- Security modes `HARDENED` (default), `PROMPT_ONLY`, `NEUTRAL`, and `VULNERABLE`; scripted model by default, Ollama
  and OpenAI opt-in.
- Opt-in customer identity from a trusted gateway header (`streamjack.agent.identity-source=CHANNEL`).
- Opt-in durable follow-ups (`STREAMJACK_FOLLOW_UP_STORE=POSTGRES`): at most one retained PostgreSQL row per
  `(ticketId, messageId)` for a requested callback, crash-tested with two JVMs. See [the results](studies/follow-up-crash/follow-up-crash-results.md) and
  [ADR-0002](docs/adr/0002-durable-follow-ups.md).

### Findings published with this release

See [Findings](README.md#findings): crash-tested follow-ups, share-group redelivery and the SmallRye lock-renewal
report, the v2 and v3 model studies (including their null results), the customer identity finding, the Kafka
publication boundary, and the local Ollama experiments.

### Build changes

- The executable JARs no longer carry the version in their names: `streamjack-kafka/target/streamjack-kafka-all.jar`
  and `streamjack-bench/target/streamjack-bench-all.jar`.

### Known limitations

- Not published to Maven Central; build from source or use the attached runner JAR.
- The sample agent and its scenarios are a test fixture, not a production ticket system.
- Testing your own agent requires implementing the [Kafka protocol](docs/design.md#kafka-execution-protocol) (header
  propagation, audit records, completion markers) by hand.
