# Documentation map

Guides and design, by question. Experiments and their data are in [studies](../studies/README.md).

## Test Kafka consumers

| Question | Page |
|---|---|
| What happens to records when a consumer is killed mid-flight? | [Loss fuzzer](../studies/loss-fuzzer/README.md) |
| Can a Spring Cloud Stream polled consumer commit a record after its dead-letter write fails? | [Polled DLQ fixture](../studies/scs-dlq-fixture/README.md) |
| Which problems were reported to the projects, and how were they checked? | [Upstream reports](upstream.md) |
| Which studies ran, and what did they find (including null results)? | [Studies](../studies/README.md) |
| Why does streamjack lead with consumer failures? | [ADR-0003](adr/0003-kafka-consumer-failure-testing-first.md) |
| What can the runner and experiment fixtures observe? | [ADR-0004](adr/0004-runner-and-experiment-evidence-boundaries.md) |
| How do I test my own consumer? | [Consumer quickstart](test-your-consumer.md) |
| How does the runner start Kafka for a trial, and when does it refuse? | [ADR-0007](adr/0007-disposable-kafka-for-one-trial.md) |
| Do Kafka-triggered agents repeat or lose actions after a crash? | [Dapr Agents and DBOS study plan](../studies/notes/dapr-agents-study-plan.md) (not run) |

## Use the agent-safety runner

| Question | Page |
|---|---|
| How do I run one scenario? | [Try one scenario](pilot.md) |
| How do I run the sample by hand, add a GitHub check, or use a real model? | [Using Streamjack](usage.md) |
| How do I connect my own agent? | [Try your agent](pilot.md#2-try-your-agent), then the [Kafka protocol](design.md#kafka-execution-protocol) |
| What if Kafka supplies context instead of triggering the agent? | [Kafka-backed context](kafka-backed-context.md) |
| How does it work on another codebase? | [Quarkus workshop example](../agent/quarkus-workshop/README.md) and [case study](../studies/notes/quarkus-workshop-pilot.md) |

## Understand the design

| Question | Page |
|---|---|
| Architecture, trust boundaries, contracts, configuration | [Design](design.md) |
| Scenario format (`streamjack.dev/v1alpha1`) | [Scenario contract](design.md#scenario-contract-streamjackdevv1alpha1) |
| Report format (`streamjack.dev/report/v1alpha2`) | [Report contract](design.md#report-contract-streamjackdevreportv1alpha2) |
| Delivery evidence and checks (`streamjack.dev/history/v1alpha1`) | [Delivery history contract](design.md#delivery-history-contract-streamjackdevhistoryv1alpha1) |
| Shared helpers for consumer failure fixtures | [Consumer testkit](../consumer-testkit/README.md) |
| Security modes of the sample agent | [Security modes](design.md#security-modes) |
| Durable follow-ups: configuration and schema | [Durable follow-ups](design.md#durable-follow-ups-opt-in) |
| What did each pull request change, and why? | [OpenSpec changes](../openspec/README.md) |
| What does CI run, and how is a release made? | [Making a release](releasing.md) |
| Why was it built this way? | [ADR-0001: one ticket-agent slice](adr/0001-ticket-agent-vertical-slice.md), [ADR-0002: durable follow-ups](adr/0002-durable-follow-ups.md), [ADR-0003: consumer failure testing first](adr/0003-kafka-consumer-failure-testing-first.md) |

## Upstream reports

Bugs reported to Kafka frameworks, their reproducers, proposed fixes and how we verified them:
[upstream reports](upstream.md).

## Which page wins?

Results pages describe what was run at the revisions they name. The design page describes the current behavior. If
the two disagree about current behavior, the design page and the tests are authoritative; please open an issue.
