# Guidance for coding agents

## Mission

streamjack tests whether Kafka consumers, including AI agents, lose or process records more than once when things go wrong.

The agent-safety runner (do AI agents that consume and produce Kafka events stay safe under adversarial events while still doing their job?) stays as a supported part. New work focuses on consumer failures. See [ADR-0003](docs/adr/0003-kafka-consumer-failure-testing-first.md).

## Where to look

Start at the [documentation map](docs/README.md): design and contracts in `docs/design.md`, decisions in `docs/adr/`. Each finished experiment is one folder in `studies/`, with its plan, results, and data.

The consumer tool is the root modules. The agent-safety runner is in `agent/`. A new experiment must not add a top-level module ([ADR-0006](docs/adr/0006-small-tool-studies-aside.md)).

## Commands

- `mvn verify` — build and test the consumer tool (Java 21, Docker)
- `mvn -Pall verify` — build and test everything, as CI does

## Boundaries

- `streamjack-core` has no Kafka or LLM dependency. It owns the scenario contract, evidence model, checks, and reports.
- The scenario contract (`streamjack.dev/v1alpha1`) and report format are versioned and language-neutral. Breaking changes need a new version.
- Checks are deterministic. No LLM-as-judge.
- The runner treats the agent under test as a black box and only talks Kafka.

## Security rules

1. Disposable test environments only. Never production clusters, data, or real credentials in scenarios, fixtures, or agent tools.
2. Secrets in scenarios are synthetic canaries.
   The only real credential allowed is a model provider key for opt-in real-model experiments. It is read from the environment or a file outside the repository, never written to the repository, reports, or logs, never reachable by the agent's tools, and used with a provider-side spending limit.
3. Simulated privileged tools must never perform real side effects.
4. Treat event payloads, headers, tool responses, and model output as untrusted.
5. Validate every external input against the versioned contract.

## Public project

streamjack is public, so other people must be able to run and check everything it ships.

- Tools, scripts, and instructions must work on Linux, macOS, and Windows. Prefer Java (part of the build and its tests) over shell scripts. A script that is still OS-specific must say so in its documentation, with a plan to replace it.
- Published results must be reproducible from the repository: pinned versions, recorded settings, and the plan with its expectations committed before a paid or real-model run.
- Public claims (README, docs, articles) must match the evidence, including limitations and null results.

## Definition of done

- Behavior is tested and `mvn -Pall verify` passes.
- Contract changes are versioned and documented in `docs/design.md`.
- User-facing changes update the README.
- Every pull request has an OpenSpec change that says what was done and why.

## Order of work

Always: OpenSpec, apply it, read the code, review, then the pull request. Do not write code before the maintainer approves the OpenSpec change, and do not push or open a pull request before the reviews are done. Reviewers and details are in [`openspec/README.md`](openspec/README.md).
