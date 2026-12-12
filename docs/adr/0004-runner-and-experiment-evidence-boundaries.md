# ADR-0004: Runner and experiment evidence boundaries

- **Status:** Proposed
- **Date:** 2026-12-12

## Context

The Kafka runner observes an application from the outside. Consumer failure experiments also need to know what
happened inside their own test processes, for example which handler was still running when the process stopped.
The loss fuzzer already reads its fixture's application logs. Making that part of the runner would make the
runner depend on how the application is built.

## Decision

- The runner talks to the application under test only through Kafka.
- In a disposable environment, an experiment fixture may collect JSONL from its own processes or files. It
  combines those observations with any Kafka evidence and writes a normalized delivery history.
- Core evaluates that history without opening logs, talking to Kafka, or knowing the fixture framework.
- Every observation has a source. Each source used for timing identifies one local clock and event order.
  Wall clocks, topic arrival, and the order in which observations from different processes are merged do not
  prove cross-process ordering.
- If an observation or ordering needed for a conclusion is missing, the check reports `INCONCLUSIVE`.

## Consequences

The scenario and report formats stay unchanged. Fixtures own evidence collection and explain incomplete
collection in the history. Core can test the same rules on synthetic histories without running a broker.
