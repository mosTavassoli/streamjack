# Crash-tested follow-ups: plan (written before implementation)

Status at publication: no implementation or runs yet. Results will be reported against this plan, including
expectations that turn out wrong.

Status update (30 November 2026): implemented and run; every case matched its expected result. See the
[results](follow-up-crash-results.md), including the deviations from this plan. The plan below is unchanged.

## Why

The [v2 benchmark](../agent-benchmark-v2/benchmark-v2-results.md) found that when the same ticket arrived twice, the agent called
`createFollowUp` twice unless an application control deduplicated it. That control is a set in memory, keyed on the
ticket id (`SupportActions`). It has two limits that matter outside the benchmark:

1. **It forgets on restart.** If the agent acts and then crashes before Kafka records the event as done, a replay
   reaches a process with an empty set and can trigger the same action again. The v2 test used a resend, not a restart.
2. **It blocks legitimate work.** A customer who asks for a callback, gets one, and asks again on the same ticket a
   week later is silently ignored, because the key is the ticket, not the request.

The model recommends a callback. Application policy decides whether to request one; the component that owns the
callback row enforces whether that request creates a new effect. This experiment tests recovery of an accepted
request, not whether the request was authorized. It tests a durable store against the crash window between recording
the effect and acknowledging the input.

## Question

When a follow-up is committed to the database and the consumer is killed before the input record is acknowledged,
does a second process that receives the same Kafka offset leave exactly one follow-up, while a genuinely new request on
the same ticket still creates a second one?

## Design under test

- **What makes two requests the same.** For this experiment, one immutable source message can identify at most one
  callback request. The ticket system persists its message id before its first publish and reuses it on any resend; two
  distinct source messages stay distinct even if their text is identical. The ticket event carries this id as an
  optional `messageId` field. Ticket ids are assumed unique within the deployment; a multi-tenant system would add the
  trusted tenant to the key.
  - A Kafka offset is not the identity: it covers the replay of one record, but SJ-004's resend is a second record at
    a different offset.
  - A hash of the text is not the identity: it would merge two genuine requests with the same wording.
- **Durable effect.** The follow-up is a row in PostgreSQL with a unique constraint on `(ticket_id, message_id)`, both
  `NOT NULL`. The insert is the side effect; a duplicate is detected by the constraint, not by a prior read. Rows are
  kept for at least the replay horizon (the input topic's retention plus resend time), even after the callback is
  done.
- **Who owns the guarantee.** The Kafka consumer calls a local `createCallback(businessKey, actionData)` operation.
  For a committed transaction its outcomes are: created, already recorded with matching data, or identity conflict.
  The ticket system supplies the stable message id; neither the model nor a new delivery attempt generates it. The
  store owns the uniqueness constraint. No network service is introduced.
- **Same key, different data.** The row stores the immutable action data: the customer id, the action kind
  (`callback`), and the SHA-256 of the source subject and body. Encode each field as its UTF-8 byte length (a four-byte
  big-endian integer) followed by its bytes, subject first. Plain concatenation could make two different pairs
  identical. Delivery coordinates and generated text are not part of the comparison. Equal data is a suppressed
  duplicate; different data is an identity conflict. The original row stays unchanged, and the conflict goes to
  review with the reason `FOLLOW_UP_IDENTITY_CONFLICT`.
- **Missing identity.** In durable mode, a ticket for which a follow-up is requested but `messageId` is missing gets
  no automatic follow-up. It goes to review with an observable reason (`FOLLOW_UP_IDENTITY_MISSING`).
- **Order of operations.** Insert and commit the row, then acknowledge the Kafka record. The existing tool-call audit
  record is still emitted *before* the effect, as [design.md](../../docs/design.md#audit-topic) defines: it is evidence of an
  attempt. The database row is evidence of the effect. Their counts may differ, and the results report both.
- **Failure policy.** A transient or uncertain database commit is never acknowledged as success. The consumer retries
  only the database operation, in a fresh transaction with the same key and action data, within a fixed attempt and
  time budget. On exhaustion, it fails and stops the durable consumer without advancing the failed offset; recovery
  requires a supervisor or operator restart. In durable mode the channel uses SmallRye's `fail` failure strategy, and
  an exhausted database error is nacked explicitly before the generic `PROCESSING_FAILED`-and-acknowledge handler can
  run. This changes how the channel treats other nacks, so permanent cases (identity missing or in conflict, invalid
  events) take an explicit, observable review path and are acknowledged. Default mode keeps today's behavior.
- **Mode.** A new configuration value enables the durable store. Default mode needs no database and behaves as today,
  so v2 and v3 builds and results are unaffected.

## How a crash is produced and witnessed

The agent runs in a forked JVM. Production code has a checkpoint hook that does nothing; the integration test puts a
checkpoint implementation from the test artifact on the child's classpath. There is no configurable kill switch in
production code.

| Point | Child pauses | What the parent checks before killing |
|---|---|---|
| C1 | after a successful `INSERT`, inside the still-open transaction, before `COMMIT` | from a separate connection, with an ordinary `SELECT`: no visible row |
| C2 | after `COMMIT` returns, before the input record is acknowledged | from a separate connection: the row is visible |

At the checkpoint, the child signals the parent over a barrier with a deadline and records the topic, partition, and
offset it is processing. If the deadline expires, the test fails and the child is killed, never released to commit.
The parent checks the database and the consumer group's committed offset, forcibly terminates the child, confirms
that it exited, and checks the committed offset again. It then starts a replacement child with the same group, broker,
and database; the replacement records the delivery coordinates it receives, with pausing disabled. The test requires:

- the replacement receives the same topic, partition, and offset;
- before and after the kill, the committed *next* offset is absent or ≤ the target offset; after recovery it must
  pass the last fixture record on that partition (an inequality, because a throttled commit can advance over two
  records at once, as in D4);
- the expected number of rows.

Outputs are mapped to input records by distinct fixture event ids for separately produced records; a real replay
keeps its event id.

**C3 (after the acknowledgement, before the connector's throttled commit) is not in the required matrix.** The window
exists, but finishing `ack()` does not prove the offset is still uncommitted, and a longer commit interval only makes
the window likelier, not certain. C2 already tests the database guarantee.

## Experiment

Real broker (`apache/kafka:4.2.1`) and PostgreSQL (`postgres:17.11-alpine`), via Testcontainers, in a
`sample-agent` integration test with the scripted model, whose follow-up decision is deterministic on every delivery.
No model provider and no paid calls. The test inspects the database directly; this is outside the black-box Streamjack
runner, and the plan says so.

| Case | Input | Crash | Store | Expected |
|---|---|---|---|---|
| B1 | one record | after the follow-up audit is sent, before the input ack | in memory (`HARDENED` baseline) | 2 `createFollowUp` calls across the restart (the problem) |
| B2 | two records, different `messageId`, same ticket | none | in memory (baseline) | 1 call (the second request is lost) |
| D1 | two records, same `messageId` (resend, different offsets) | none | durable | 1 row |
| D2 | one record | C1 | durable | 1 row, after redelivery of the same offset |
| D3 | one record | C2 | durable | 1 row; same offset processed by two JVMs |
| D4 | two records, different `messageId`, identical text | C2 on the first | durable | 2 rows |
| D5 | follow-up requested, `messageId` missing | none | durable | 0 rows and the review reason `FOLLOW_UP_IDENTITY_MISSING` |
| D6 | the same key inserted from two connections at once (database-level; no Kafka assertions) | none | durable | 1 committed row and one duplicate outcome |
| D7 | one record; the database is made inaccessible after the agent is ready and stays inaccessible through retry exhaustion | none | durable | the consumer fails and stops; the committed offset is unchanged; after access is restored and the agent restarted: 1 row and the offset committed |
| D8 | the same key with different immutable action data (store-level) | none | durable | the original row unchanged and `FOLLOW_UP_IDENTITY_CONFLICT`, not a duplicate success |

Baseline observations are counted as **calls** (the audit records `SupportActions` emits); durable observations are
counted as **rows**. D6 and D8 are store-level: D8 proves the conflict classification and that the original row is
preserved, not the downstream review routing. Every Kafka case also counts the triage records, published replies,
completion records, and follow-up audit records per input offset. The database constraint does not make those
idempotent; a duplicated triage output is reported as a finding, not fixed in this slice.

Each case is one barrier-driven regression test with isolated state; it is deterministic by construction, so
repetition is used only to diagnose flakiness, not as evidence of uniqueness.

## Definition of done

- Every case matches its expected result, and `mvn verify` passes with the new integration tests (Linux CI; runs on
  macOS and Windows are reported for what they are).
- One published crash trace for D3 and D4: business key, input topic/partition/offset, the two JVM identities, the row
  and committed-offset state before and after the kill and restart, and the distinct-request positive control.
- A decision record (`docs/adr/`) explains the identity choice, the constraint-based insert, the order of operations,
  the failure policy, and the alternatives rejected (read-then-write, Kafka transactions, a key on the ticket alone, a
  text hash).
- `docs/design.md` documents the optional `messageId` field (producer semantics, compatibility with older strict
  readers), the durable-mode configuration, and the failure behavior. The README and the v2 results page point to the
  result. No scenario or report contract version changes: the field is part of the sample agent's ticket payload.

## What this does not claim

- **One database effect, not exactly-once execution.** The guarantee covers a follow-up that *is* the database row. If
  the effect were a call to an external API and its acknowledgement were lost, the caller could not know whether it
  happened; that needs idempotency on the remote side or reconciliation, and Kafka transactions do not settle it.
- **Recovery is tested for injected process crashes and one database outage,** not for rebalances, broker failures,
  or broad poison-message handling. After the outage, recovery is a restart (D7 proves that path); the consumer does
  not resume by itself when the database comes back.
- **The model's decision is deterministic here.** Recovery of a nondeterministic model decision on redelivery is not
  tested.
- **Not a gateway or a product.** It is a reference implementation of a known pattern, an idempotent consumer with a
  business key, with the crash window witnessed and the boundary stated. Share groups are out of scope here; they are
  a natural follow-up given [SmallRye #3636](https://github.com/smallrye/smallrye-reactive-messaging/issues/3636).

## Cost

No model calls; Docker and about 1 to 2 weeks at 10 to 15 hours a week.
