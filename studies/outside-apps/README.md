# Killing five Kafka consumers at their commits

The [plan](/openspec/changes/archive/2026-12-25-try-five-outside-apps/proposal.md) was approved before the apps were chosen. The
[five-app list, exact versions and exclusions](apps.md) were committed at `950a75d`. No app was replaced.

## Results

A disposable Kafka broker ran with and without a proxy. The proxy could stop a consumer just before an offset
commit went to Kafka or just after Kafka accepted it. We restarted the same container and checked its actual
output. Both sides of the first five advancing commit requests were tried; when the baseline made fewer
requests, we used all it made. The trigger was the first request at or past the planned offset, not necessarily
the identical request from the baseline.

| App | Kind | Counted primary kills | Final result |
|---|---|---:|---|
| [Telegraf](apps/telegraf/check.md) | Product | 10/10 | No loss. Repeated metrics in 5 runs; Telegraf does not promise exactly-once |
| [Redpanda Connect](apps/redpanda-connect/check.md) | Product | 10/10 | No loss. Repeated outputs in 5 runs, allowed by its at-least-once guarantee |
| [go-zero-looklook](apps/go-zero-looklook/check.md) | Demo | 10/10 | Every order reached the expected state and changed exactly once |
| [Svix Bridge](apps/svix-bridge/check.md) | Product | 10/10 after one correction | No loss. One stored duplicate in each of 15/24 counted primary and repeat runs |
| [OLake Go](apps/olake-go/check.md) | Product | 4/4 | No loss and no duplicate: all 40 rows stored once in every run. It makes only two commits, so there were four kill points |

All five apps ran without code changes and produced the same correct output in both baselines.
The [data](data/) include the baselines, all scheduled primary kills and repeats, and the sample runs used to
check the harness. Redpanda Connect's ten targets hit only three different partition-offset pairs; go-zero-looklook's
hit four. The [OLake setup record](data/olake-go-setup.md) includes the stops before the first sync.

### Against the rules

The [three rules](/openspec/changes/archive/2026-12-25-try-five-outside-apps/proposal.md#pass-or-drop) were fixed before the apps were
chosen. **Result: pass**, with the reading of rule 2 explained in the Svix section.

| Rule | Result |
|---|---|
| 1. It works on ordinary apps: at least 3 of 5 | Met by all 5. Svix Bridge needed the one allowed correction of our test |
| 2. It finds something that matters: at least 1 app | Met by Svix Bridge only |
| 3. No false alarm: the code explains every reported problem | Met for that one finding, with the gaps in the trace named below |

### OLake Go: recovery worked

In three of the four kills, OLake's own log says `crash-recovery detected`: the rows were already in the table but
Kafka did not know, so it corrected the Kafka position and did not write the rows again. In the fourth, both
partitions were already committed and there was nothing left to do.

### Svix Bridge: a stored duplicate, not just another delivery

The bridge used the same idempotency key when it retried. The Svix server nevertheless stored two rows with
distinct message IDs for one input. This happened in 5 of the 10 primary kills. Each of those five points was
repeated three times:

| Kill point (partition 1) | Counted repeats with a stored duplicate |
|---|---|
| Before offset 2 | 2 of 3 |
| After offset 2 | **3 of 3** |
| Before offset 3 | 1 of 2 (one more did not count) |
| After offset 4 | **3 of 3** |
| After offset 5 | 1 of 3 |

What repeated is the kind of result, one message stored twice. It was usually a different message each time. We
count that as the same wrong result under the 3-of-3 rule. The rule did not say which was meant, and we decided this
after seeing the results. If it had to be the same message every time, rule 2 would not be met and the result would
be a drop. The 15 of 24 in the table above is not a rate, because
only points that had already shown a duplicate were repeated. Every counted duplicate was for a record on
partition 0, not the partition that triggered the kill.

The first attempt only counted 3/10 primary kills: there were five wrong moments and two unfinished runs.
Our one [test correction](apps/svix-bridge/check.md#the-one-correction-after-the-first-try) serialized commits and
allowed more time for retry. The corrected run had 24/25 counted primary and repeat runs. The other repeat was
recorded as "app exited" before its commit. Most likely our driver saw its own kill and took it for an exit, but
the exit code was not saved, so we cannot prove it. The [first attempt](data/svix-bridge-first-try.json) and [corrected runs](data/svix-bridge.json)
are both retained.

In the separate [traced run](data/svix-twice/README.md), PostgreSQL committed both copies. The trace and code point
to cancellation while the first `COMMIT` was outstanding, leaving a stored message without a cached response.
The server [runs the request first and caches its response only afterwards](https://github.com/svix/svix-webhooks/blob/v2.11.2/server/svix-server/src/core/idempotency.rs#L318-L325),
so a request that is dropped in between leaves nothing that a retry could recognize.
Neither the disconnect nor the cache transition was directly logged. The retry lock can block
requests for about five minutes, but that delay is not itself a loss. The [upstream report and follow-up](https://github.com/svix/svix-webhooks/issues/2926#issuecomment-8042943697)
distinguish the blocked retries in the standalone reproducer from the stored duplicate with the real bridge.

## Limits

- The kill is not instantaneous. The offset read from Kafka checks the chosen side of the commit; it does not
  prove the exact time at which other work was interrupted. In particular, we did not compare commit-triggered
  kills with killing a busy app at other times. This does not show that precise commit timing caused the Svix
  duplicate or that this trigger works better than a plain kill under load.
- A kill took 0.20 to 0.90 seconds. The proxy holds only Kafka traffic in that
  time, so an app can still finish a database write or an HTTP call.
- Telegraf, Redpanda Connect and go-zero-looklook ran before the Svix correction, with a proxy that did not yet let
  commits through one at a time. They were not run again. None of their 30 kills had another commit on its way.
- Three of the apps mostly move data; the only business-logic app was a demo. This is not a representative sample,
  and it says nothing about the frequency of these problems. Several timer-driven targets hit the same commits.
- Only supported plaintext Kafka and nontransactional consumer traffic were eligible. The [search record](apps.md)
  accounts for projects skipped up to the fifth choice.
- Runs used disposable Linux containers on Windows, with no host files or Docker socket mounted into the apps.
  Probes could not reach the tested host endpoints or the internet from the inner network. That is not a general
  isolation guarantee. The memory eligibility estimates are not measurements of peak use.
- We never planted a duplicate row in an Iceberg table to see our OLake check report it. The check counts every row
  it reads, but that is from reading the code.
- A null result applies only to the checked records, destinations, and wait windows. This experiment is not
  part of the released CLI.

## Run it

From the repository root, with Java 21 and Docker, substitute a name from `apps/`:

```text
mvn -Pall -pl :outside-apps verify "-Dit.test=OutsideAppIT" "-Doutside.app=telegraf"
mvn -Pall -pl :outside-apps verify "-Dit.test=OutsideAppIT" "-Doutside.app=telegraf" "-Doutside.kill=true"
```

The first command only runs the two baselines. Both write to `studies/outside-apps/target/outside/`; the second
command also kills the app at the planned points. Save the previous JSON first if you need both copies.
