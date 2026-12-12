# ADR-0003: Kafka consumer failure testing first

- **Status:** Accepted
- **Date:** 2026-12-12

## Context

streamjack started as a harness that tests whether AI agents that read and write Kafka events stay safe under
adversarial events ([ADR-0001](0001-ticket-agent-vertical-slice.md), the `streamjack.dev/v1alpha1` scenario contract,
the sample ticket agent).

Since then, most of the useful results came from a different question: what happens to a record when a Kafka
consumer fails at the wrong moment? The loss fuzzer found SmallRye #3655. The share-group experiments led to
SmallRye #3636, which a maintainer confirmed. Separate probes outside streamjack found Spring for Apache Kafka #5012
and #5090, and Spring Cloud Stream #3373. PR #3374 proposes a fix for #3373.

The README already opens with "Kill your Kafka consumer mid-flight and see what you lost", but AGENTS.md still
stated the agent-safety mission, and the GitHub description and topics mixed both. Visitors couldn't tell what the
project is.

## Options

**A. Kafka consumer failure testing first. AI agents are one kind of consumer.**
streamjack tests what happens to Kafka records when consumers crash, stop, retry, or fail to write to a
dead-letter topic. Slow AI agents are an important case, because a model call can outlive a lock or a shutdown
window. The agent-safety scenarios stay as a separate part.

**B. AI-agent safety first. Consumer tests are supporting research.**
Keeps the original mission and matches ADR-0001. The agent-safety work has a published Quarkus workshop case study,
but consumer testing has produced the framework bug reports.

**C. Split into two repositories.**
Clear boundaries, but adds release, CI and documentation work for one maintainer.

## Decision

Option A.

- Description: "streamjack tests whether Kafka consumers, including AI agents, lose or process records more than
  once when things go wrong."
- AI agents stay as a named use case (the ticket-agent demo and durable follow-ups), not the headline.
- New work focuses on consumer failures. Keep the existing agent-safety runner working. Expand it only when a
  consumer experiment needs it.

## Consequences

- The mission in `AGENTS.md` and the goal and roadmap in `docs/design.md` say this. The security rules and the
  Definition of done are unchanged.
- `streamjack.dev/v1alpha1` and `streamjack.dev/report/v1alpha2` are unchanged. A planned delivery-history contract
  will be documented and versioned separately when it is implemented.
- The documentation map lists consumer tests first. The README order stays: run the bundled experiment, results,
  upstream reports, research, agent safety.
- The GitHub description and topics follow the description above.
- Existing public claims stay true. Nothing is removed.
- The agent-safety part is reviewed at the end of February 2027: kept as a use case or archived with a note.
