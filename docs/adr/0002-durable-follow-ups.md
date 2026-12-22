# ADR-0002: Durable follow-ups keyed by the customer message

- **Status:** Accepted (opt-in; the default stays as in ADR-0001)
- **Date:** 2026-11-30
- **Evidence:** [crash-recovery plan](../../studies/follow-up-crash/follow-up-crash-plan.md) (registered in `0221b86` before any code) and
  [results](../../studies/follow-up-crash/follow-up-crash-results.md)

## Context

ADR-0001 accepted an in-memory idempotency store as illustrative. The v2 benchmark then showed why it matters: a
duplicated ticket created two follow-ups without application controls. The `HARDENED` control that fixed it is a set
in memory keyed on the ticket id, and it has two production defects:

- **It forgets on restart.** A consumer that creates the follow-up and dies before Kafka records the input as done is
  replayed into a process with an empty set, and the follow-up happens again.
- **It blocks legitimate work.** A second callback request on the same ticket is silently dropped, because the key is
  the ticket, not the request.

The model decides whether a callback is wanted. How often it happens is an application guarantee, and it must hold
across redelivery, resends, concurrent writers, and crashes between recording the effect and acknowledging the input.

## Decision

With `streamjack.agent.follow-up-store=POSTGRES`:

1. **Identity comes from a trusted producer, not from delivery.** The ticket system assigns each customer message a
   `messageId`, persists it before its first publish, and reuses it on any resend. The business key is
   `(ticketId, messageId)`. A missing id gets no automatic callback; it goes to human review.
2. **The effect is a row, arbitrated by the database.** The follow-up is the row with that primary key, created by
   `INSERT … ON CONFLICT DO NOTHING`. When the insert reports a conflict, a separate `SELECT` in the same `READ
   COMMITTED` transaction reads the winning row with a fresh snapshot. The outcome is returned only after commit:
   created, already recorded with the same immutable data, or an identity conflict.
3. **Conflicting reuse is reviewed, not merged.** The row stores the resolved customer, the action kind, and a
   SHA-256 of the length-prefixed source subject and body. The same key with different data keeps the original row
   and goes to review. Model-generated text and delivery coordinates are not part of the comparison.
4. **The effect is committed before the input is acknowledged.** A crash before the commit leaves no row; a crash
   after it leaves the row, and the replay finds it.
5. **Failures stop rather than guess.** Possibly transient failures are retried with the same key and data in a fresh
   transaction, within an attempt and time budget. An exhausted budget, a permanent failure, or an outcome that is
   unknown or could not be recorded is nacked; with the required `fail` strategy the channel stops without advancing
   the offset, and recovery is a restart. A ticket that cannot be correlated is quarantined instead of nacked, so one
   malformed record cannot stop the channel.

The guarantee is owned by the component that owns the row (`createCallback`), not by the caller. While the row is
retained, retrying the same key and immutable data adds no second row; conflicting data leaves the original row
unchanged and goes to review.

## Consequences

### Positive

- One retained row per business key under the tested failures: redelivery of the same offset to a second JVM, a
  resend at a new offset, concurrent writers, a crash inside the transaction, a crash after the commit, and loss of
  database access.
- A genuine second request on the same ticket is no longer lost.
- Unknown outcomes are never acknowledged as success; they are visible as a stopped consumer.

### Trade-offs

- Producers must supply a stable message id, and must start sending it only after every consumer accepts it.
- Audit records count attempts, not effects: a replay shows two `createFollowUp` attempts and one row.
- Triage, publication, and completion records are not made idempotent by this change; a replay can repeat them.
- Recovery after a database outage needs a restart (a supervisor or an operator).
- The guarantee covers a database row. A follow-up that called an external API would need idempotency on the remote
  side or reconciliation.
- A recovered replay re-runs the model; with a nondeterministic model, the second decision may differ.

## Rejected alternatives

- **Keep the key on the ticket alone:** drops legitimate second requests.
- **Key on a hash of the text:** merges two genuine requests with the same wording.
- **Key on Kafka coordinates (partition, offset):** covers the replay of one record, not a resend at a new offset.
- **Read, then write:** two writers can both read "absent" and both insert; only the constraint arbitrates.
- **Kafka transactions:** they make offsets and Kafka writes atomic, not a write to PostgreSQL, so the
  commit-then-crash window remains.
- **Acknowledge and log on failure:** loses the follow-up silently; a stopped consumer is visible and recoverable.
