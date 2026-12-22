# ADR-0006: Keep the tool small and the studies aside

- **Status:** accepted
- **Date:** 2026-12-22

## Context

Every experiment added a top-level module, a set of pages in `docs/`, and its raw data. By v0.5.0 the consumer tool was
3 of 14 modules, about 1,240 of the 1,285 files in `docs/` were raw results, and `mvn verify` took 36 minutes on the
maintainer's laptop. It was hard to see what to run and slow to change it.

## Decision

- The root holds only the consumer tool: `streamjack-core`, `consumer-testkit`, and `streamjack-consumer`.
- The agent-safety runner and everything it needs live in `agent/`. It stays supported.
- Each finished experiment lives in one folder under `studies/`, with its code, plan, results, and data together.
- `docs/` holds guides, design, and decisions.
- `mvn verify` builds the consumer tool. `mvn -Pall verify` builds everything, and CI runs that.
- A new experiment must not add a top-level module.

## Consequences

- Commands for agent and study modules need `-Pall` and select modules by name, such as `-pl :loss-fuzzer`.
- Links to moved pages on `main` break. Short notes remain for the six pages linked from published articles. Links to
  a tag or commit still work.
- Java packages, artifact names, contracts, and report formats do not change.
- Registered plans are not reworded. Only their links were updated.
