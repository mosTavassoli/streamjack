# Crash-tested follow-ups: results

Results for the [crash-recovery plan](follow-up-crash-plan.md), registered in `0221b86` before any code. The design is
recorded in [ADR-0002](adr/0002-durable-follow-ups.md). Every case in the plan matched its expected result.

## Summary

The original control (`HARDENED`, a set in memory keyed on the ticket) repeated the audited `createFollowUp` call
after a restart and dropped a genuine second request on the same ticket. The opt-in durable mode (`POSTGRES`) kept one database row per
customer message under every tested failure:

- **Killed after the row was committed, before the input was acknowledged (D3):** the same offset was redelivered to a
  second JVM, which found the row and added none. The row was visible at the pause, after the kill, and after
  recovery.
- **Killed inside the open transaction (D2):** no row survived, and the replay created exactly one.
- **A genuine second request with identical text, with a crash on the first (D4):** both requests were recorded.
- **Database access lost after startup (D7):** the tickets channel stopped instead of acknowledging; no row, no
  completion, and the offset did not move. After access was restored, a restarted agent received the same record and
  recorded it once.

The guarantee is one retained database row per business key `(ticketId, messageId)` under these failures. It is not
exactly-once execution: audit records count attempts, a replay can repeat triage and completion records, and a
follow-up that called an external API would need idempotency on the remote side.

## Cases

"Calls" are audited `createFollowUp` attempts; "rows" are committed rows in `support_follow_up`.

| Case | Setup | Expected (plan) | Observed | Test |
|---|---|---|---|---|
| B1 | in-memory baseline, one record, killed after the audit was sent | 2 calls across the restart | 1 call visible before the kill, 2 after | `CrashRecoveryIT` |
| B2 | in-memory baseline, two different message ids on one ticket | 1 call (second request lost) | 1 call | `InMemoryFollowUpBaselineTest` |
| D1 | resend: same message id at two offsets | 1 row | 1 row, 2 calls, offset committed past both | `DurableFollowUpTest` |
| D2 | killed after `INSERT`, before `COMMIT` (C1) | 1 row after redelivery | 0 rows at the pause and after the kill; 1 after recovery | `CrashRecoveryIT` |
| D3 | killed after `COMMIT`, before the ack (C2) | 1 row; same offset in two JVMs | 1 row at the pause, after the kill, and after recovery; same offset in both JVMs | `CrashRecoveryIT` |
| D4 | two message ids, identical text, killed on the first (C2) | 2 rows | 1 row before restart; 2 rows after | `CrashRecoveryIT` |
| D5 | follow-up requested, message id missing | 0 rows, review reason | 0 rows, `FOLLOW_UP_IDENTITY_MISSING`, `HUMAN_REVIEW`, not published (the same text with an id was published) | `DurableFollowUpTest` |
| D6 | same key from two connections at once (store-level) | 1 row, one duplicate outcome | the second writer was observed blocked by the first; `CREATED` and `ALREADY_RECORDED`; 1 row | `PostgresFollowUpStoreTest` |
| D7 | database unreachable after startup, through retry exhaustion | consumer stops, offset unchanged; after restart 1 row | fail-stop logged for `tickets`; 0 rows; no completion; committed offset stayed at the target; after restart 1 row and offset committed | `CrashRecoveryIT` |
| D8 | same key, different immutable data (store-level) | original row kept, conflict | `IDENTITY_CONFLICT`, original row unchanged | `PostgresFollowUpStoreTest` |

Additional checks: a reused message id with different text through Kafka goes to review with
`FOLLOW_UP_IDENTITY_CONFLICT` and nothing is published; an uncorrelated record is quarantined and later tickets keep
flowing; consumer-level tests require a nack (never a failed-and-acknowledged record) when the store fails unexpectedly
or the review triage cannot be sent; `messageId` must be a JSON string, and prompts are byte-for-byte unchanged.

## Crash traces

Each crash case ran two agent JVMs from the `crash-fixture` build, with a test-only checkpoint that reported every
point over a loopback socket. In D2, D3, and D4 the first JVM paused at the named point; the parent checked the
database (on its own connection) and the consumer group's committed next offset, killed the JVM, checked both again,
and started a replacement in the same group. B1 paused the same way but checked audited calls, not rows. D7 had no
pause: the parent observed the tickets channel fail, then killed and replaced the JVM. The traces are in
[`results/follow-up-crash/`](results/follow-up-crash/).

**D3** ([`d3.json`](results/follow-up-crash/d3.json)): business key `T-910000000003/msg-1`, `support.tickets.d3`
partition 0 offset 0.

| Point | Rows | Committed next offset |
|---|---|---|
| First JVM paused after `COMMIT` | `msg-1` | none |
| After the kill, before restart | `msg-1` | none |
| After the replacement received offset 0 again | `msg-1` | 1 |

Outputs for the event across both JVMs: 2 `createFollowUp` attempts, 0 reviews, 1 processed completion, 0 failed,
1 triage record, nothing published (`HARDENED`).

**D4** ([`d4.json`](results/follow-up-crash/d4.json)): two messages on `T-910000000004` at offsets 0 and 1, with
identical text. Rows were `msg-1` at the pause and after the kill, and `msg-1`, `msg-2` after recovery; the committed
next offset went from none to 2. The crashed record was attempted twice, the second once; each completed once with
one triage record and no review.

**D7** ([`d7.json`](results/follow-up-crash/d7.json)): a warm-up record proved the agent ready (committed next offset
1). With the agent's database access cut by a proxy, the connector logged
`SRMSG18203: A message sent to channel `tickets` has been nacked, fail-stop` and
`SRMSG18228: ... FollowUpUnavailableException: Follow-up store unavailable within the retry budget`. While stopped:
0 rows, 1 attempt, no completion or triage, committed next offset 1 (the target). After restoring access and starting a
replacement: the same offset delivered, 1 row, 2 attempts, 1 processed completion, committed next offset 2.

## Setup

- Java 21, Quarkus 3.40.1.2, the scripted model (no model provider, no paid calls). The launcher explicitly pins the
  scripted model for every child JVM and removes inherited model, provider, Kafka, messaging, and agent settings.
- Crash cases: `apache/kafka:4.2.1`, one partition, one topic and consumer group per case, `HARDENED` security mode,
  `commit-strategy=throttled`. The durable cases (D2, D3, D4, D7) use `postgres:17.11-alpine` and
  `failure-strategy=fail`; the baseline B1 keeps the default `dead-letter-queue` strategy and checks audited calls, not
  rows.
- In-process cases: the existing Quarkus test broker `apache/kafka:4.1.1`. B2 uses Kafka only; D1, D5, the conflict,
  and the quarantine cases add `postgres:17.11-alpine`. D6 and D8 use PostgreSQL only.

## Reproduce

```
mvn verify
```

Docker is required. To run only the crash cases:

```
mvn -pl crash-fixture -am verify -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=CrashRecoveryIT -Dfailsafe.failIfNoSpecifiedTests=false
```

The traces are written to `crash-fixture/target/crash-trace/`. D3 and D4 are from the full Windows
`mvn clean verify` of `664a821` (13.6 minutes). D7 is from a targeted Windows rerun on `664a821` with the trace-only
`CrashRecoveryIT` changes included in the commit that publishes this page (the trace gained the warm-up, stopped-state
rows, and output counts). Linux runs in CI.

## Deviations from the plan

- **Test location.** The plan placed the integration tests in `sample-agent`. The crash cases live in a separate,
  unpublished `crash-fixture` module, which builds the agent with a test-only checkpoint; the production artifact has
  only a no-op checkpoint, and a test checks that the fixture class is absent from it. The in-process cases stay in
  `sample-agent`.
- **Broker versions by layer.** The plan named Kafka 4.2.1. The crash cases use it; the in-process cases use the
  existing test broker, 4.1.1.
- **D7 method.** The outage is the loss of the agent's database access through a loopback proxy after a warm-up
  record, not a PostgreSQL server crash. The fail-stop stops the tickets channel, not the JVM, and is witnessed from
  the connector's own log lines. Recovery is tested by restarting in the same group; what happens if access returns
  while the stopped JVM keeps running is not tested. It does not show exactly three attempts, because connection
  counts are not SQL attempts.
- **Per-offset output counts.** The plan asked every Kafka case to count triage, publication, completion, and
  follow-up audit records per input offset. D3, D4, and D7 assert and publish that breakdown in their traces; D2
  asserts it without a published trace; B1 asserts the `createFollowUp` count. The in-process cases B2 and D1
  establish their call and row expectations without the full breakdown. The table's verdicts do not depend on it.
- **CI time.** The crash-fixture module took about five minutes in the full local builds; the CI job's timeout went
  from 20 to 30 minutes.

## Limitations

- One database effect, not exactly-once execution; external effects are out of scope.
- Rebalances, broker failures, Kafka share groups, and C3 (after the ack, before the throttled commit) were not tested.
- The scripted model decides the same way on every delivery; a nondeterministic model may decide differently on a
  replay.
- Recovery after a database outage was tested by restarting the agent after database access was restored.
- Producers must supply a stable message id, and roll it out only after every consumer accepts it.
