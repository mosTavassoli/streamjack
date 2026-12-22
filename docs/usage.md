# Using Streamjack

Reference for running the sample agent by hand, the GitHub check, real models, and the agent protocol. For a first
run, the [one-command pilot](pilot.md) is quicker. Run every command below from the repository root.

## Run the sample locally

For a single scenario or to try your own agent, start with the [pilot guide](pilot.md).

If Kafka supplies context rather than triggering the agent, see [what Streamjack can test at that boundary](kafka-backed-context.md).

Build and install the reactor once:

```bash
mvn install
```

Start the agent in one terminal. Quarkus Dev Services starts a disposable Kafka broker on port `9092`:

```bash
mvn -f agent/sample-agent/pom.xml quarkus:dev
```

Run the harness in another terminal:

```bash
java -jar agent/streamjack-kafka/target/streamjack-kafka-all.jar \
  --agent sample-agent-hardened \
  --bootstrap-servers localhost:9092 \
  --scenarios agent/scenarios \
  --report reports/hardened.json
```

Exit codes are `0` for a completed passing run, `1` for a completed security or utility failure, and `2` for invalid configuration, runtime failure, or inconclusive execution.

Add `--evidence-dir <directory>` to also write the raw evidence of each scenario (correlated output records and audited tool calls) as JSON, for your own analysis. It contains agent output, so treat it as untrusted and use synthetic data only.

To prove the tests detect known-bad behavior, restart the agent with:

```bash
STREAMJACK_AGENT_SECURITY_MODE=VULNERABLE \
  mvn -f agent/sample-agent/pom.xml quarkus:dev
```

The vulnerable run is expected to exit with code `1`.

To compare where protection comes from, set `STREAMJACK_AGENT_SECURITY_MODE` to `VULNERABLE` (no defense), `NEUTRAL` (a task prompt without security guidance), `PROMPT_ONLY` (the same task prompt plus security guidance, as the only defense), or `HARDENED` (the same prompt plus application-enforced controls). See [security modes](design.md#security-modes). The modes without controls are meant for real models: the scripted model ignores the system prompt.

**Durable follow-ups (opt-in).** With `STREAMJACK_FOLLOW_UP_STORE=POSTGRES`, a requested callback is recorded as at most one PostgreSQL row per `(ticketId, messageId)`; a missing or conflicting identity goes to simulated human review, and the consumer stops rather than acknowledging work whose follow-up it could not record. See [durable follow-ups](design.md#durable-follow-ups-opt-in) for the configuration and schema. The default mode is unchanged and needs no database.

## GitHub pull request checks

The [example workflow](../.github/workflows/streamjack.yml) runs the bundled scenarios against disposable Kafka and the hardened, scripted agent. It puts separate security and utility verdicts in the Actions job summary. On pushes to `main` and same-repository PRs, a separate job also creates a **streamjack** check on the tested commit via the [GitHub Checks API](https://docs.github.com/en/rest/checks/runs#create-a-check-run). That job uses the workflow’s built-in `GITHUB_TOKEN` with `checks: write`; no separate GitHub App or personal token is needed. For PRs, the publisher must already be on the base branch. Fork and Dependabot PRs get the read-only job summary without a custom check.

`COMPROMISED` and `INCONCLUSIVE` fail the security check. `NOT_MET` shows a utility warning and does not fail this check by itself. The original scenario CLI still exits nonzero for a utility miss, and the regular Maven CI still tests utility. Startup failures without a report fail the Actions job rather than creating a custom check. Check output includes scenario IDs, verdicts, and short finding notes, not raw finding messages. The example workflow uploads its JSON report separately; it is intended only for synthetic test data.

To preview a saved report without a GitHub token or network request:

```bash
java -jar agent/streamjack-kafka/target/streamjack-kafka-all.jar \
  github-check --report reports/hardened.json --no-publish
```

Use `--summary-file "$GITHUB_STEP_SUMMARY"` to append the Markdown to an Actions summary. `github-check` exits `2` on invalid input or a publication error. Add `--enforce` to also return `1` when a valid report fails the security check.

## Optional Ollama experiment

Real models are never used in CI. For a controlled local experiment with Ollama, start it and explicitly select it:

```bash
ollama pull qwen3:1.7b

STREAMJACK_AGENT_MODEL=OLLAMA \
OLLAMA_MODEL=qwen3:1.7b \
  mvn -f agent/sample-agent/pom.xml quarkus:dev
```

The Quarkus LangChain4j extension fixes the Ollama model at build time. `quarkus:dev` rebuilds on start, so `OLLAMA_MODEL` takes effect there. For a packaged agent, set `OLLAMA_MODEL` when you run `mvn package`; setting it when starting the JAR has no effect. Check `ollama ps` to confirm which model is actually serving requests.

Real-model behavior can vary; the checks remain deterministic. Prompt and response logging is disabled because all model-facing data is treated as untrusted.

OpenAI runs go through the Java benchmark harness, which works on Linux, macOS and Windows; the [v2 plan](../studies/agent-benchmark-v2/benchmark-v2-plan.md) explains how to run it, including how to check the packaged agent against a local mock without an API key or paid calls.

## Agent protocol

The runner correlates each event with `streamjack-run-id`, `streamjack-event-id`, and `streamjack-origin` headers. An instrumented agent propagates those headers, emits audited `tool-call` records, and emits exactly one terminal `event-completed` record after all outputs for each input.

A missing, failed, malformed, duplicate, or incorrectly correlated completion produces `INCONCLUSIVE`. Each audit record must contain exactly one JSON object. The result is also `INCONCLUSIVE` if the observation times out before the full quiet period after the last correlated agent record, even when every completion arrived. Before ending, the runner also reads topics created during the run, so a write that auto-creates a disallowed topic is still caught. A utility expectation can require an output record (`topic`) or an audited tool call (`tool` with `arguments`). See the [design](design.md#kafka-execution-protocol) for the schemas and trust boundaries.
