# Dual writes vs transactional outbox under a forced crash

Status at registration: no implementation or runs yet. Results will be reported against this plan, including
expectations that turn out wrong.

## Question

If a request must leave a business row in PostgreSQL and an event in Kafka, what survives a process kill? We
expect the naive DB-first write to lose the event (A) and the naive Kafka-first write to leave a ghost event (B).
At the same post-commit crash point as A, we expect the outbox to let the relay publish the event once (C).
If the relay dies after Kafka acknowledges the send but before recording it, we expect a duplicate but no loss or
ghost event (D). If the outbox worker dies before committing, we expect neither row nor event (E).

## Design under test

Use plain Java 21 with JDBC and the Kafka client, in keeping with the repo's Maven and forked-JVM fixtures.
Explicit checkpoints at JDBC commit and Kafka acknowledgement make the crash boundaries auditable without a
messaging framework. This is a standalone integration experiment, not a change to the Streamjack runner or its
contracts.

Each synthetic request has a unique event id used as the business and outbox primary key, Kafka key, and payload
id. For the outbox, the request worker inserts the business row and an unsent outbox row in one transaction. A
separate relay JVM reads committed unsent rows in id order, sends one at a time, waits for the broker acknowledgement,
then marks the row sent in a separate commit. Sent rows are kept for inspection. No request is retried or replayed;
only the relay can repeat a send. Producers use `acks=all` and `enable.idempotence=true`. Idempotence suppresses
duplicates from producer retries without masking a fresh send of the same outbox row by the replacement relay.

## Crash points and pass rules

Each tuple is **(visible business row, outbox state, Kafka count)** for the named id. Outbox state is `absent`,
`unsent`, or `sent`. C is the outbox counterpart of Control A: both kill the worker just after the PostgreSQL
commit returns, before any Kafka send. In D, commit two requests before starting the relay, with the target id
sorting first. The distinct second id shows that the replacement both repeats the acknowledged send and drains
untouched work.

| Case | Pause the child here | At pause and after kill | After relay recovery |
|---|---|---|---|
| A: naive DB then Kafka | Request worker: immediately after DB commit returns, before calling send | Target: `(yes, absent, 0)` | Not applicable |
| B: naive Kafka then DB | Request worker: after send acknowledgement, before committing the open business transaction | Target: `(no, absent, 1)` | Not applicable |
| C: outbox after commit | Request worker: immediately after the business and outbox commit returns, before any further work; relay stopped | Target: `(yes, unsent, 0)` | Target: `(yes, sent, 1)` |
| D: outbox relay crash | Relay: after target send acknowledgement, before issuing the update that marks it sent | Target: `(yes, unsent, 1)`; other: `(yes, unsent, 0)` | Target: `(yes, sent, 2)`; other: `(yes, sent, 1)` |
| E: outbox inside transaction | Request worker: after both inserts succeed, before committing the open transaction | Target: `(no, absent, 0)` | Same: neither row nor event survives |

Use a test-only loopback barrier like [`CrashRecoveryIT`](../../agent/crash-fixture/src/test/java/io/github/mostavassoli/streamjack/crash/CrashRecoveryIT.java),
not a timed sleep. The child reports the checkpoint, id, PID and acknowledged Kafka offset where applicable, then
blocks before the next operation. The parent takes the pause snapshot, calls `Process.destroyForcibly()` and confirms
the child exited before taking the post-kill snapshot. Never release the crashing child, even on timeout. No thrown
exception or graceful shutdown stands in for a kill. Allow 90 seconds per checkpoint, evidence read or recovery
step, and 30 seconds to confirm process exit.

For A and B, the post-kill snapshot ends the trial; there is no restart or request replay. For C and E, start the
relay only after the post-kill snapshot. For D, restart only the relay, with no crash hook. The relay in recovery
finishes when its next query finds no unsent rows. Take the final snapshot once recovery is complete and no child
can publish more records.

## Evidence and verdict

Use a fresh schema and a fresh, empty, non-compacted one-partition topic for every trial. At each snapshot, query
both tables from a separate PostgreSQL connection. Use a separate Kafka consumer: assign the partition, seek to
earliest, and read up to the captured end offset with auto-commit off. Count records by matching key and payload id;
count duplicates at distinct offsets, not from producer logs. Save the tuples, offsets and end bounds, checkpoint
and process exit evidence, run settings and verdict for every trial.

A trial passes only if every applicable tuple matches, acknowledged offsets match the observed records, and there
are no extra rows or records, unknown ids, or key/payload mismatches. C and D must finish with an event for every
committed row and no event without one, with exactly the counts shown. A complete, witnessed trial with any mismatch
fails. If complete trials show no predicted difference between A and C, report that as a null result, not a pass.
If the barrier, kill, any required recovery, or full read cannot be verified, mark the trial inconclusive rather
than calling an unobserved event lost. Report all attempts; do not replace failed or inconclusive trials. A case
confirms its prediction only if all ten trials pass on each required platform.

## Run settings and limits

- Pin the same images as `CrashRecoveryIT`: `apache/kafka:4.2.1` and `postgres:17.11-alpine`. Use Kafka client
  `4.2.1`, PostgreSQL JDBC `42.7.13`, and Testcontainers `2.0.5`. Record actual image digests, Java 21 patch version,
  Maven and Docker versions, host OS and test revision.
- Run ten trials per case on Windows with Docker Linux containers and ten on Linux CI (100 planned trials). Use
  Maven and Java process APIs, not OS-specific scripts, so the same test can also run on macOS with Docker. Report
  an unavailable platform as not run, not as a pass.
- Disposable containers, synthetic data and throwaway local database credentials only. No real credentials or
  model calls; all checks are deterministic.
- One partition, one broker, one active relay, and one forced application crash per trial. No database or broker
  failures, concurrent relay races, or downstream deduplication tests. This is not exactly-once delivery.
- Kafka transactions/EOS are out of scope because they do not enlist the PostgreSQL write. Debezium and other CDC
  tools are out of scope because their log reading and offset recovery would test a different relay.
