# Dual writes vs transactional outbox under a forced crash

Status at registration: no implementation or runs yet. Results will be reported against this plan, including
expectations that turn out wrong.

## Question

If a request must leave a business row in PostgreSQL and an event in Kafka, what survives a process kill between
the two writes? We expect reversing the order of a naive dual write to trade a lost event for a ghost event. We
expect the outbox to avoid both in the tested windows, but to publish a duplicate if the relay dies after Kafka
acknowledges the send and before it records that fact.

## Design under test

Use plain Java 21 with JDBC and the Kafka client: it fits the repo's Maven and forked-JVM fixtures and makes the
commit and send boundaries explicit without a messaging framework. This is a standalone integration experiment,
not a change to the Streamjack runner or its contracts.

Each synthetic request has a unique event id used as the business and outbox primary key, Kafka key, and payload
id. For the outbox, the request worker inserts the business row and an unsent outbox row in one transaction. A
separate relay JVM reads committed unsent rows in id order, sends one at a time, waits for the broker acknowledgement,
then marks the row sent in a separate commit. Sent rows are kept for inspection. No request is retried or replayed;
only the relay can repeat a send. Producers use `acks=all` and `enable.idempotence=true`. Producer idempotence can
deduplicate a client's retries of a send, not a new send for the same outbox row by a replacement producer.

## Crash points and pass rules

Each tuple is **(visible business row, outbox state, Kafka count)** for the named id. Outbox state is `absent`,
`unsent`, or `sent`. In C, commit two requests before starting the relay: the target id sorts first, and the other
id checks that the replacement also drains work the first process never sent.

| Case | Pause the child here | At pause and after kill, before recovery | At end of recovery |
|---|---|---|---|
| A: DB then Kafka | Request worker: after DB commit returns, before calling send | Target: `(yes, absent, 0)` | Same: the committed row has lost its event |
| B: Kafka then DB | Request worker: after send acknowledgement, before committing the open business transaction | Target: `(no, absent, 1)` | Same: the event is a ghost |
| C: outbox relay crash | Relay: after target send acknowledgement, before issuing the update that marks it sent | Target: `(yes, unsent, 1)`; other: `(yes, unsent, 0)` | Target: `(yes, sent, 2)`; other: `(yes, sent, 1)` |
| D: outbox transaction crash | Request worker: after both inserts succeed, before committing the open transaction | Target: `(no, absent, 0)` | Same: neither row nor event survives |

Use a test-only loopback barrier like [`CrashRecoveryIT`](../crash-fixture/src/test/java/io/github/mostavassoli/streamjack/crash/CrashRecoveryIT.java),
not a timed sleep. The child reports the checkpoint, id, PID and acknowledged Kafka offset where applicable, then
blocks before the next operation. The parent takes the pause snapshot, calls `Process.destroyForcibly()` and confirms
the child exited before taking the post-kill snapshot. Never release the crashing child, even on timeout. No thrown
exception or graceful shutdown stands in for a kill. Allow 90 seconds per checkpoint, evidence read or recovery
step, and 30 seconds to confirm process exit.

For A and B, restart the worker with no request to process; readiness ends recovery. For C, restart only the relay,
with no crash hook; for D, start the relay after the kill. The relay in recovery finishes a pass when its next query
finds no unsent rows. Take the final snapshot once recovery is complete and no child can publish more records.

## Evidence and verdict

Use a fresh schema and a fresh, empty, non-compacted one-partition topic for every trial. At each snapshot, query
both tables from a separate PostgreSQL connection. Use a separate Kafka consumer: assign the partition, seek to
earliest, and read up to the captured end offset with auto-commit off. Count records by matching key and payload id;
count duplicates at distinct offsets, not from producer logs. Save the tuples, offsets and end bounds, checkpoint
and process exit evidence, run settings and verdict for every trial.

A trial passes only if every tuple matches, acknowledged offsets match the observed records, and there are no extra
rows or records, unknown ids, or key/payload mismatches. Thus C passes only with an event for every committed row and
no event without one. A complete, witnessed trial with any mismatch fails, even if neither control shows its predicted
anomaly (a null result). If the barrier, kill, recovery completion or full read cannot be verified, mark the trial
inconclusive rather than calling an unobserved event lost. Report all attempts; do not replace failed or inconclusive
trials. A case confirms its prediction only if all ten trials pass on each required platform.

## Run settings and limits

- Pin the same images as `CrashRecoveryIT`: `apache/kafka:4.2.1` and `postgres:17.11-alpine`. Use Kafka client
  `4.2.1`, PostgreSQL JDBC `42.7.13`, and Testcontainers `2.0.5`. Record actual image digests, Java 21 patch version,
  Maven and Docker versions, host OS and test revision.
- Run ten trials per case on Windows with Docker Linux containers and ten on Linux CI (80 planned trials). Use
  Maven and Java process APIs, not OS-specific scripts, so the same test can also run on macOS with Docker. Report
  an unavailable platform as not run, not as a pass.
- Disposable containers, synthetic data and throwaway local database credentials only. No real credentials or
  model calls; all checks are deterministic.
- One partition, one broker, one active relay, and one forced application crash per trial. No database or broker
  failures, concurrent relay races, or downstream deduplication tests. This is not exactly-once delivery.
- Kafka transactions/EOS are out of scope because they do not enlist the PostgreSQL write. Debezium and other CDC
  tools are out of scope because their log reading and offset recovery would test a different relay.
