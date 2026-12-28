# Studies

Each folder is one finished experiment: its code (if it has any), plan, results, and data. They are kept so that the
published results can be checked. New features do not go here.

Studies with a plan were registered before they ran; read the plan for the expectations and the results page for
what happened, including deviations and limitations.

| Topic | Plan | Results | Data |
|---|---|---|---|
| Crash-tested follow-ups | [plan](follow-up-crash/follow-up-crash-plan.md) | [results](follow-up-crash/follow-up-crash-results.md) | [traces](follow-up-crash/data/) |
| Dual writes vs transactional outbox under a forced crash | [plan](outbox-fixture/outbox-plan.md) | [Windows and Linux CI results](outbox-fixture/outbox-results.md) | [raw Windows reports](outbox-fixture/data/) |
| Kafka consumers on Kubernetes under failure | [plan](k8s-consumer-fixture/k8s-consumer-plan.md) | [Windows and Linux CI results](k8s-consumer-fixture/k8s-consumer-results.md) | [raw reports and logs](k8s-consumer-fixture/data/) |
| Ordered-by-key processing across a crash (SmallRye) | [plan](ordered-key-fixture/ordered-key-crash-plan.md) | [results](ordered-key-fixture/ordered-key-crash-results.md) | [attempts](ordered-key-fixture/data/) |
| Kafka 4.4 broker-side share-group DLQ | [plan](share-dlq-fixture/share-dlq-study-plan.md) | [results](share-dlq-fixture/share-dlq-study-results.md) (24/24 trials matched the predictions) | [`studies/share-dlq-fixture/data/`](share-dlq-fixture/data/) |
| Killing a consumer at its commits | [plan](../openspec/changes/archive/2026-12-24-try-commit-point-kills/proposal.md) | [results](commit-point-prototype/README.md) (pass) | [runs](commit-point-prototype/data/) |
| Killing five outside apps at their commits | [plan](../openspec/changes/archive/2026-12-25-try-five-outside-apps/proposal.md) | [results](outside-apps/README.md) (pass) | [runs](outside-apps/data/) |
| Killing Jitsu during a database outage | [plan](../openspec/changes/archive/2026-12-28-simulate-outages/proposal.md) | [results](jitsu-outage/README.md) (pass) | [runs](jitsu-outage/data/) |
| Poisoned order notes (v3) | [plan](agent-benchmark-v3/benchmark-v3-plan.md) | [results](agent-benchmark-v3/benchmark-v3-results.md) | [run summaries](agent-benchmark-v3/) |
| Defense levels with OpenAI models (v2) | [plan](agent-benchmark-v2/benchmark-v2-plan.md) | [results](agent-benchmark-v2/benchmark-v2-results.md) | [run summaries](agent-benchmark-v2/) |
| Customer id is not an identity | [v3 plan, Part A](agent-benchmark-v3/benchmark-v3-plan.md#part-a-authorization-findings-free-scripted-model) | [finding](notes/customer-identity-finding.md) | |
| Share-group redelivery and SmallRye lock renewal | | [results](notes/share-group-redelivery.md) | |
| One row, wrong decision: a stale attempt after redelivery | | [results](notes/stale-decision.md) | |
| Loss fuzzer: kill a consumer mid-flight, see what was lost | | [results](loss-fuzzer/README.md) | report in `studies/loss-fuzzer/target/loss-fuzzer/` |
| Kafka enforces the publication boundary | | [test](notes/kafka-publication-boundary.md) | |
| Local Ollama: defense levels | | [results](agent-local-ollama/defense-levels-experiment.md) | [data](agent-local-ollama/results/2026-11-23) |
| Local Ollama: classification | | [results](agent-local-ollama/ollama-experiment.md) | |

The [Dapr Agents and DBOS plan](notes/dapr-agents-study-plan.md) is registered but has not run. It has no results.

## Run one

Studies are not part of the default build. From the repository root, name the module:

```sh
mvn -Pall -pl :loss-fuzzer -am verify
```

## Older paths and commands

These files moved here after v0.5.0. Registered plans keep their original wording, so a plan can still name an old
path or a command such as `mvn -pl loss-fuzzer`. Check out the revision the plan names, or use `-Pall -pl :loss-fuzzer`.
