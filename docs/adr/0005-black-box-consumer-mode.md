# ADR-0005: Black-box consumer mode

- **Status:** Accepted
- **Date:** 2026-12-13

## What counts as work

Run the app outside Streamjack, in any language, with its normal test configuration. Streamjack talks only to
Kafka and controls the app's lifecycle. Following [ADR-0004](0004-runner-and-experiment-evidence-boundaries.md),
it does not read app logs, inject a handler, or query the app.
M6 measures observable delivery, not handler execution.

- One committed record on the configured output topic is one observed effect. The app must normally write one
  such record per successful input. Count distinct output log positions for each input: a second append is a
  duplicate effect; rereading the same offset isn't. Count DLQ appends separately. A destination `PASS` does
  not rule out duplicates. An output is not proof of one handler invocation, correct output contents, or any
  side effect outside Kafka.
- Require an output topic. A DB-only app is out of scope unless it already publishes a faithful Kafka outcome.
  Reject SQL and custom check hooks: they widen the trust boundary and make results depend on app-specific code.
  A commit alone is not a successful effect.
- Give each input a unique UTF-8 key within the trial and save its broker-confirmed topic, partition and offset.
  Match output and classic DLQ by exact key bytes. No injected correlation header: many unchanged consumers
  drop headers. A consumer that rekeys, drops keys, needs repeated input keys, or fans out several intended
  effects per input is not supported by this first version. On dedicated evidence topics, unknown keys make
  the evidence partial rather than silently counting as missing outputs.
- For Kafka 4.4 broker-side share DLQ, join by group and original topic/partition/offset in the
  `__dlq.errors.*` context headers, not by key. Copy can be off and the original key, value and headers absent.
  Require single valid coordinate headers; accept an omitted group only on a DLQ dedicated to that one group.
  If a copied key is present it must agree. Keep the output/DLQ positions alongside history sequence numbers
  in the run artifacts; the history positions still refer to the original input.

## Stop and restart

Use argv arrays from a trusted local file with Java `ProcessBuilder`, not a shell string. For a directly
launched single foreground process, `destroyForcibly()` and a bounded wait give an abrupt stop on Linux, macOS
and Windows; do not promise a POSIX `SIGKILL` on Windows. Do not guess PIDs, kill process trees, or assume
`destroy()` is graceful. For graceful stop, containers, and apps with child processes, require a user command
that returns success only once the intended target is down. The user chooses force (e.g. `docker kill`) or
graceful (e.g. `docker stop`, which may escalate). No Docker API. Reuse the start command, with the same topics
and group. Check Kafka assignment before sending and wait for a new owner after restart. Bound every wait,
clean up in `finally`, and mark an unconfirmed action or unexpected exit partial.

First trigger: a monotonic delay from the last confirmed input append. Schedule the stop independently of Admin
calls. Keep the latest snapshot completed before stop starts, record its age and the actual stop delay, and
classify unmet fault conditions as missed windows. Timing is repeatable as a schedule, not as a handler checkpoint. A later
`afterDistinctOutputs` trigger can target observable progress, but would miss crashes before the first output
and still would not pin an internal ack/commit boundary. No sleeps as proof of that boundary. One trial per
CLI call; use fresh topics/groups per trial and predeclare repeats (three for the fixture comparison).
Report each outcome as `k/N` over **all** scheduled trials, including partial runs and missed fault windows;
do not rerun only until a failure appears.

## Evidence and verdicts

| Observation | Existing history event |
|---|---|
| Confirmed input append | `PRODUCED` with original coordinates |
| Classic Admin `listConsumerGroupOffsets` snapshots before stop and after recovery | `OFFSET_COMMITTED` with group and committed **next** offset, never an app ack or its timestamp |
| Correlated committed output or DLQ append | `EFFECT_RECORDED` or `DLQ_OBSERVED`, once per observed log position |
| Stop confirmed; restarted app owns the partition | `STOPPED` / `RESTARTED` for inputs in the trial, with no attempt claim. These describe exposure to the action, not which records were in flight. |

Use separate sources for commit snapshots, topic observations and lifecycle. A poll order is not commit versus
completion order. Do not infer handler events, `REDELIVERED`, or `SHARE_ACK` from a restart, retry append, duplicate
effect or DLQ row. Run both existing delivery checks and `effectCounts`; expect timing to be inconclusive where
there is settlement but no comparable completion. No change to `streamjack.dev/history/v1alpha1` or the agent
scenario/report formats.

A clean trial requires every input settled, exactly one output or one DLQ append per input, and complete
evidence. Duplicate outputs, duplicate DLQ rows and inputs with both destinations are reported separately
from the core verdicts. In [`DeliveryChecks`](../../streamjack-core/src/main/java/io/github/mostavassoli/streamjack/core/check/delivery/DeliveryChecks.java),
`missingExpectedDestination` passes on either destination and `effectCounts` ignores DLQ rows. The runner
summary therefore adds its own counts without changing core.

Use pre-created, single-partition, non-compacted test topics, an empty input, and a group with no members or
commits. Preflight rejects compaction on output/DLQ: it can hide earlier duplicate appends. The first cut
assumes no hidden retry topics or intentional discards. Before launch, save topic IDs and output/DLQ broker ends
so older records are not counted. After reassignment, observe commits for the full recovery window, even
if a covering commit is already visible. A longer window gives apps that finish output later time to write.
Then require quiet and drain `read_committed` observers through the broker ends
queried with `READ_UNCOMMITTED`, including offsets behind open transactions. New appends during the drain
restart quiet within the hard deadline.
On failed collection, unreadable topics, topic identity/partition changes, ambiguous correlation, missed assignment
or an unfinished drain, save `PARTIAL` with reasons. Quiet by itself is not evidence that a slow app finished.
A covering commit with no destination after a complete, configured window is a **bounded** missing-destination
finding, not proof nothing can arrive later. A record without settlement is unsettled, not lost. Show raw core
results alongside trial status; don't call zero evaluated records, unsettled records, or partial evidence a
successful trial. Keep any observed duplicates or positive destinations even on partial runs.

Share groups have no classic committed next offset. Kafka 4.4
[Admin](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/admin/Admin.html) can describe members and
assignments and list partition start offsets and optional lag/leader epoch. These are progress diagnostics, not
per-record ack types, attempts, or proof of DLQ success; keep them out of settlement events. A missing effect
and DLQ row without terminal evidence is **not observed within the window**, not a loss verdict. Do not join the
share group to observe it: that would change delivery.

## Where it goes and what ships first

Add `streamjack-consumer` with a separate Java CLI entry (`java -jar streamjack-consumer-cli.jar run <file>`).
It owns the strict YAML
`streamjack.dev/v1alpha1` / `ConsumerTest` schema, commands, scheduling, correlation, collection policy and
artifacts. Each ordered record supplies a string key and a UTF-8 value template, with optional string headers.
Optional `count` expands `{i}` in the key and value, and `${key}` expands in the value. Keys are limited to
letters, digits, `_`, `-` and `.`. See the [config example](../test-your-consumer.md).
Validate before starting commands or contacting
Kafka: reject unknown/duplicate fields, bad types/versions, overlapping topics, duplicate keys, invalid argv and
nonpositive or inconsistent limits. The file is local executable configuration; don't run files from untrusted
PRs or derive commands from records. Only disposable clusters and synthetic data; no real credentials in config,
arguments, or artifacts. Don't collect command output as evidence.

Reuse `KafkaObservations` for commits and `Histories` for completeness and replay. The runner owns the
multi-topic drain, which tracks bounded positions independently of the consumer group.
Keep only framework-neutral Kafka/history helpers in `consumer-testkit`; core stays Kafka-free. Do not extend
the agent-safety CLI or turn fixture log readers into runner features.
The public CLI supports one classic group. Keep lifecycle and topic observation independent of classic
settlement so share-group studies can reuse them. Framework-specific decoding, including SmallRye retry
coordinates, belongs in fixtures, never in the CLI.

**~6-hour first cut:** one classic group, one partition per pre-created topic, a small ordered UTF-8 batch,
one timed stop/restart, fixed evidence bounds, one history and a text summary per call. Native hard kill or a
user stop command use the same path for local and container apps. Reserve `group.type: share` in the design,
but reject it as unsupported in the first CLI. No provisioning, transaction orchestration, reports service,
or framework adapters. Do the retry parity check below as the next M6 validation increment rather than fitting
it into the first six hours. Later: share observation, timed study controls, more trigger and correlation modes,
JUnit extension, GitHub Action and UI.

Implementation order:

1. Walking skeleton with a bundled Kafka client and one Docker integration test.
2. Strict config and evidence semantics, including the clean-trial summary.
3. Reliable lifecycle and independent timed stop.
4. Evidence completeness and bounded collection.
5. Quickstart: runnable bundled example, exact build and launch commands, expected output and exit
   codes. Explain that the runner's assignment timeout is its wait budget; the group's session timeout
   determines when Kafka can evict a dead member.
6. Done: [loss-fuzzer parity](../loss-fuzzer.md#black-box-parity) compares same-trial output counts at 7 s; retry-offset analysis stays in the instrumented fixture.

## How to verify it

- **Offline:** test strict config parsing, exact key joins, rereads versus distinct append positions, commit
  coverage, separate timing sources, missed deadlines/actions and partial or unsettled data. Use a fake clock
  and process controller for the schedule. Write and strictly replay the histories; compare core results.
- **Docker:** use pinned Kafka and a child JVM launched through the CLI. Cover output and DLQ success, commit
  without destination, duplicate effects across restart, and a slow or unreadable case that is inconclusive.
  Check real stop/reassignment and cleanup; exercise a container through argv commands, not a Docker adapter.
- **Loss-fuzzer parity:** the stock app is not a valid test target: its file-only effects cannot be judged
  under the Kafka output requirement. For parity, add an opt-in Kafka effect sink **to the
  test fixture only**, writing a keyed effect before ack with the actual delivery coordinates. Observe its one
  configured retry topic and retry group too: use `PRODUCED` with `retryCoordinates` for a keyed retry append,
  not `REDELIVERED`; map effects to the correct group and position using the fixture's delivery coordinates.
  This uses existing fields. The runner must not read the fixture's JSONL; the fixture can still use it for an
  independent comparison on the same trials. Pin the [original workload and versions](../loss-fuzzer.md), use
  its four inputs and approximately four-second schedule, and compare per-record **missing-destination**
  verdicts: four passes for sequential, three passes and only `fail-slow` failing for concurrent. Verify the
  covering retry commit before the kill for the concurrent arm; report missed windows and verdict differences,
  including any timing shift from the sink. Do not claim parity from a source commit alone.

**First follow-on study (not M6):** Kafka 4.4, `share.version=2`, plain `kafka-clients` app: L1 (missing DLQ)
and L2 (single oversized copied record), with healthy controls. Provision and repair destinations outside the
runner; L1 intentionally violates the first CLI's pre-created-topic rule. Separate confirmed absence from denied
or failed reads. Use a same-group replacement through repair and the retry/lock window, progress sentinels, and
study-only client/broker evidence for per-partition ack outcomes and terminal archival. A successful ack does not
prove the DLQ append. For L2, distinguish a missing row from a row missing its copied payload. These are tests of
documented archive-on-error behavior, not new bug reports.
