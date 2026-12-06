# Dual writes vs transactional outbox under a forced crash: results

The [study plan](outbox-plan.md) was registered in `0aff4fd` before implementation. This experiment runs a plain
Java request worker and a separate relay against PostgreSQL and Kafka in disposable containers. It does not use a
model or a production service.

The standalone and full reactor runs below were on a Windows host. The separate Linux CI run checked the same
five crash cases.

## Windows results

All 50 standalone trials matched the plan: ten per case, no failures or inconclusive trials. At the same
post-commit crash point, the naive write left ten committed rows without events (A), while all ten outbox rows
led to exactly one event after the relay started (C).

Each tuple is **(visible business row, outbox state, Kafka count)** for one id. The pause and post-kill snapshots
matched in every trial.

| Case | Expected at pause and after kill → after relay | Observed in the standalone run | Pass |
|---|---|---|---|
| A: naive DB then Kafka | `(yes, absent, 0)`; no relay | Committed row, zero events | 10/10 |
| B: naive Kafka then DB | `(no, absent, 1)`; no relay | No row, one ghost event | 10/10 |
| C: outbox after commit (matched to A) | `(yes, unsent, 0)` → `(yes, sent, 1)` | One event after the relay; outbox marked sent | 10/10 |
| D: relay dies after acknowledgement | Target `(yes, unsent, 1)` → `(yes, sent, 2)`; other `(yes, unsent, 0)` → `(yes, sent, 1)` | Two events for the target; one for the untouched request; both marked sent, no loss or ghost | 10/10 |
| E: outbox inside transaction | `(no, absent, 0)` → `(no, absent, 0)` | Neither row nor event, even after the relay ran | 10/10 |

For example, the first D trial recorded `D-01-01` at offset 0 both before and after the kill. The replacement
published `D-01-01` again at offset 1 and the untouched `D-01-02` at offset 2. The duplicate is a second Kafka
record, not a second read of offset 0.

The standalone run on 6 December 2026 used fixture revision `3a98c72`, Windows 11 amd64 with Docker 29.5.2 running
Linux containers, Temurin `21.0.13+9-LTS`, Maven `3.9.11`, and Testcontainers `2.0.5`. Images:
`apache/kafka:4.2.1` and `postgres:17.11-alpine`. Clients: Kafka `4.2.1` and PostgreSQL JDBC `42.7.13`.
Image digests and per-trial evidence are in the raw [JSON](results/outbox/windows-standalone/report.json) and
[Markdown](results/outbox/windows-standalone/report.md) reports.

The subsequent full Windows `mvn -B -ntp verify` passed all nine reactor entries in 20m 44s. The 50 reactor trials
(`78e6ce1`, unchanged fixture code) matched every tuple and verdict from the 50 standalone trials, with no failures
or inconclusive trials. See the reactor [JSON](results/outbox/windows-reactor/report.json) and
[Markdown](results/outbox/windows-reactor/report.md) reports.

## Linux CI

[GitHub Actions](https://github.com/mosTavassoli/streamjack/actions/runs/47625796878) passed for `6c0c667`.
The Ubuntu build log confirms `OutboxCrashIT` passed all 50 trials (10 per case, no failures or inconclusive trials).

## What was measured

The parent waited on a loopback barrier, read PostgreSQL and Kafka while the child was paused, forcibly killed the
child JVM, confirmed its exit, and read both stores again. For A and B the post-kill snapshot was final; there was
no worker restart or request replay. For C, D and E the parent took a third snapshot once the relay had drained all
unsent work and exited.

Every trial used a fresh schema and a fresh, non-compacted, one-partition topic. The parent read both tables on its
own connection and used a separate Kafka consumer to count records from the earliest to the captured end offset.
It matched the event id in both the key and payload and checked acknowledged offsets against that independent read.

## Reproduce

With Java 21, Maven and Docker running Linux containers:

```text
mvn -B -ntp -f outbox-fixture/pom.xml verify
```

The fixture runs ten trials per case and writes `report.json`, `report.md` and child logs under
`outbox-fixture/target/outbox-fixture/`. A green build means the expected control anomalies reproduced and the
outbox matched its predictions; it does not mean all writes were lossless.

## Deviations and run notes

- The first Windows invocation (`e2e68e3`) stopped before the first trial: the harness passed a locale as a
  formatting argument while constructing the trial id. The [startup report and stack trace](results/outbox/windows-startup/)
  show zero started trials. The formatting fix in `3a98c72` did not change any crash point or assertion.

## Limits

10/10 means the specified outcome recurred every time at that deliberately chosen crash point. It does not estimate
how often production crashes hit that point or establish a delivery guarantee.

One Kafka broker and partition, one active polling relay, and one forced application crash per trial. No database or
broker failures, concurrent relay races, request retries, or downstream deduplication tests. Both the naive writers
and relay used `acks=all` and producer idempotence; that setting does not deduplicate the replacement relay's fresh
send. This is not exactly-once delivery. Kafka transactions and Debezium/other CDC tools were not tested.
