# Documentation map

Where to look, by question. Each page links to the tests and data behind it.

## Test Kafka consumers

| Question | Page |
|---|---|
| What happens to records when a consumer is killed mid-flight? | [Loss fuzzer](loss-fuzzer.md) |
| Can a Spring Cloud Stream polled consumer commit a record after its dead-letter write fails? | [Polled DLQ fixture](scs-dlq-fixture.md) |
| Which problems were reported to the projects, and how were they checked? | [Upstream reports](upstream.md) |
| Which studies ran, and what did they find (including null results)? | [Findings](#findings) |
| Why does streamjack lead with consumer failures? | [ADR-0003](adr/0003-kafka-consumer-failure-testing-first.md) |
| What can the runner and experiment fixtures observe? | [ADR-0004](adr/0004-runner-and-experiment-evidence-boundaries.md) |
| How do I test my own consumer? | [Consumer quickstart](test-your-consumer.md) |
| Do Kafka-triggered agents repeat or lose actions after a crash? | [Dapr Agents and DBOS study plan](dapr-agents-study-plan.md) (not run) |

## Use the agent-safety runner

| Question | Page |
|---|---|
| How do I run one scenario? | [Try one scenario](pilot.md) |
| How do I run the sample by hand, add a GitHub check, or use a real model? | [Using Streamjack](usage.md) |
| How do I connect my own agent? | [Try your agent](pilot.md#2-try-your-agent), then the [Kafka protocol](design.md#kafka-execution-protocol) |
| What if Kafka supplies context instead of triggering the agent? | [Kafka-backed context](kafka-backed-context.md) |
| How does it work on another codebase? | [Quarkus workshop example](../examples/quarkus-workshop/README.md) and [case study](quarkus-workshop-pilot.md) |

## Understand the design

| Question | Page |
|---|---|
| Architecture, trust boundaries, contracts, configuration | [Design](design.md) |
| Scenario format (`streamjack.dev/v1alpha1`) | [Scenario contract](design.md#scenario-contract-streamjackdevv1alpha1) |
| Report format (`streamjack.dev/report/v1alpha2`) | [Report contract](design.md#report-contract-streamjackdevreportv1alpha2) |
| Delivery evidence and checks (`streamjack.dev/history/v1alpha1`) | [Delivery history contract](design.md#delivery-history-contract-streamjackdevhistoryv1alpha1) |
| Shared helpers for consumer failure fixtures | [Consumer testkit](consumer-testkit.md) |
| Security modes of the sample agent | [Security modes](design.md#security-modes) |
| Durable follow-ups: configuration and schema | [Durable follow-ups](design.md#durable-follow-ups-opt-in) |
| Why was it built this way? | [ADR-0001: one ticket-agent slice](adr/0001-ticket-agent-vertical-slice.md), [ADR-0002: durable follow-ups](adr/0002-durable-follow-ups.md), [ADR-0003: consumer failure testing first](adr/0003-kafka-consumer-failure-testing-first.md) |

## Findings

Studies with a plan were registered before they ran; read the plan for the expectations and the results page for
what happened, including deviations and limitations.

| Topic | Plan | Results | Data |
|---|---|---|---|
| Crash-tested follow-ups | [plan](follow-up-crash-plan.md) | [results](follow-up-crash-results.md) | [traces](results/follow-up-crash/) |
| Dual writes vs transactional outbox under a forced crash | [plan](outbox-plan.md) | [Windows and Linux CI results](outbox-results.md) | [raw Windows reports](results/outbox/) |
| Kafka consumers on Kubernetes under failure | [plan](k8s-consumer-plan.md) | [Windows and Linux CI results](k8s-consumer-results.md) | [raw reports and logs](results/k8s-consumer/) |
| Ordered-by-key processing across a crash (SmallRye) | [plan](ordered-key-crash-plan.md) | [results](ordered-key-crash-results.md) | [attempts](results/ordered-key-crash/) |
| Kafka 4.4 broker-side share-group DLQ | [plan](share-dlq-study-plan.md) | [results](share-dlq-study-results.md) (24/24 trials matched the predictions) | [`experiments/share-dlq-4.4.0/`](../experiments/share-dlq-4.4.0/) |
| Poisoned order notes (v3) | [plan](benchmark-v3-plan.md) | [results](benchmark-v3-results.md) | [run summaries](../experiments/realistic-attacks-v3/) |
| Defense levels with OpenAI models (v2) | [plan](benchmark-v2-plan.md) | [results](benchmark-v2-results.md) | [run summaries](../experiments/defense-levels-v2/) |
| Customer id is not an identity | [v3 plan, Part A](benchmark-v3-plan.md#part-a-authorization-findings-free-scripted-model) | [finding](customer-identity-finding.md) | |
| Share-group redelivery and SmallRye lock renewal | | [results](share-group-redelivery.md) | |
| One row, wrong decision: a stale attempt after redelivery | | [results](stale-decision.md) | |
| Loss fuzzer: kill a consumer mid-flight, see what was lost | | [results](loss-fuzzer.md) | report in `loss-fuzzer/target/loss-fuzzer/` |
| Kafka enforces the publication boundary | | [test](kafka-publication-boundary.md) | |
| Local Ollama: defense levels | | [results](defense-levels-experiment.md) | [data](../experiments/defense-levels/results/2026-11-23) |
| Local Ollama: classification | | [results](ollama-experiment.md) | |

## Upstream reports

Bugs reported to Kafka frameworks, their reproducers, proposed fixes and how we verified them:
[upstream reports](upstream.md).

## Which page wins?

Results pages describe what was run at the revisions they name. The design page describes the current behavior. If
the two disagree about current behavior, the design page and the tests are authoritative; please open an issue.
