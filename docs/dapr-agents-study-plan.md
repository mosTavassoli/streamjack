# Pre-registered plan: Do Kafka-triggered Dapr agents repeat or lose actions?

Registered 2026-12-20, before any Dapr Agents or DBOS run. This is a plan, not a result.

**Clarified before qualification (2026-12-20):** separated sidecar retry, subscription-handler entry,
dedup marking and Kafka redelivery in D2; defined checkpointed and uncheckpointed kills in D1a/D1b;
specified that B2 tests durable step recovery, not pre-commit redelivery; fixed qualification criteria,
timing tolerances, denominators, and when a durable-dedup follow-up may run. No qualification or measured
trials have been run.

## What is being tested

For one synthetic Kafka record, count accepted calls to a fake `/refund` tool. Track Kafka delivery and
settlement separately from workflow identity and action count. A redelivery, repeated model call, or duplicate
Kafka output is not by itself a finding. Repeating an action is a finding against a project only if the pinned
docs promise not to repeat it in that situation; otherwise report the duplicate as a measured application risk.
A required action never observed after a documented recovery path is a potential loss, subject to the evidence
rules below.

[Dapr pub/sub](https://docs.dapr.io/developing-applications/building-blocks/pubsub/pubsub-overview/) promises
at-least-once delivery. In the [Dapr Agents 1.3.0 source](https://github.com/dapr/dapr-agents/blob/v1.3.0/dapr_agents/workflow/utils/subscription.py),
the default deduper is best-effort, in memory, and has a 60-second TTL. The handler appears to mark successful
or dropped deliveries, not every in-flight delivery, and schedules without passing an explicit instance ID.
Whether retries actually start distinct runs on the pinned stack is unverified.

[DBOS Kafka integration](https://docs.dbos.dev/python/tutorials/kafka-integration) promises one workflow per
Kafka message. The [3.9.0 Kafka implementation](https://github.com/dbos-inc/dbos-transact-py/blob/3.9.0/dbos/_kafka.py)
constructs the workflow ID from topic, partition, group and offset; offsets are stored after durable enqueue.
One workflow identity is not a promise that an unsaved HTTP step result prevents a second POST.

## Pins and offline setup

| Layer | Pin |
|---|---|
| Streamjack | Java 21.0.13, Maven 3.9.11; record the exact Streamjack and fixture commits |
| Kafka | `apache/kafka:4.2.1`, one partition, fresh classic group and fresh input/output/DLQ per trial |
| Dapr runtime | `daprio/daprd:1.19.1`, `daprio/placement:1.19.1`, `daprio/scheduler:1.19.1`; runtime [go.mod](https://github.com/dapr/dapr/blob/v1.19.1/go.mod) pins components-contrib `1.19.0` |
| Dapr Python | CPython `3.12.12`, `dapr-agents==1.3.0`, `dapr==1.19.1` |
| Workflow state | `redis:7.4.2` via `state.redis` with actor state enabled; scheduler/workflow state survives the target crash |
| DBOS control | CPython `3.12.12`, `dbos==3.9.0`, `confluent-kafka==2.16.2`, `postgres:17.5` |
| Model | Repository-owned scripted OpenAI-compatible stub at the fixture commit; no downloaded model |

Before any qualification run, commit fixture code, resolved package hashes, image digests/platform,
effective component settings, and upstream guarantee snapshots. Stage public images and wheels once;
offline runs use the wheelhouse (`--no-index` with a hash lock) and cached images with public egress disabled.
Run the app, Streamjack and model stub in a shared loopback environment, with the Dapr sidecar, placement,
scheduler and Redis on disposable local endpoints and random mapped ports. Do not bind the host Kafka
default port. Keep dependencies up when killing the app or sidecar. Reset state, endpoints, and groups
between trials, not between attempts in a trial. Disable telemetry and external tools. Budget: **$0**.

The [pinned `conversation.echo` component](https://github.com/dapr/components-contrib/blob/v1.19.0/conversation/echo/echo.go)
is an offline smoke-test candidate, but it does not provide the needed scripted structured tool responses.
Use the local stub for the measured arm: return exactly one `refund` tool call on the first turn, then
one final response after receiving the tool result. Use no provider key or API; if the selected client
requires a key-shaped setting, use a synthetic placeholder that cannot leave the fixture.

Use the native `DurableAgent` subscription over `pubsub.kafka`, sync delivery with `await_result=true` and
the default deduper. Publish one structured CloudEvent with a stable `id` copied into Kafka `ce_id`;
use a different Kafka key. Qualify how the pinned Kafka component delivers the envelope and verify the
subscriber received the same CloudEvent ID on retry. The tool wrapper uses that validated event ID, not
an arbitrary model argument, and POSTs `{"cloudEventId":"<id>"}` to `STREAMJACK_ACTION_URL` with
`Idempotency-Key: <id>`. The counter intentionally does not deduplicate. DBOS uses the same tool request.

## Schedule and predictions

Five scheduled attempts per row (40 total), one message per trial. Run the rows in the order below, once
per round, for five rounds. The primary denominator stays **five per row**, including inconclusive
attempts; no replacement attempts. Use a 120-second recovery observation window after the final resume
or final fault gate release, then require 10 seconds of quiet within an additional 20-second budget.
Record subscription handler entry/outcome, sidecar attempts, Kafka delivery and commit observations,
workflow ID and terminal status, durable step state and counter rows. Retain broker topic/partition/offset,
not just the CloudEvent ID.

| Row | Injected condition | Prediction |
|---|---|---|
| D0 | Healthy; no fault, immediate model reply | One settled input, one workflow and one action; otherwise investigate the fixture before fault trials. |
| D1a | Kill the **app** after the tool receives `204` but before subscriber success reaches the sidecar or a covering commit, then restart | Same-offset redelivery can start a second workflow (cache is lost); predict two actions if the original result was checkpointed and both workflows finish. Classify any replay of the original activity separately. |
| D1b | Kill **only the sidecar** in the same window, keeping the app alive, then restart the sidecar | Predict a second workflow if same-offset redelivery enters before the first dedup mark. An already-marked delivery with the same live cache and within the TTL is expected to be suppressed. Classify activity replay separately. |
| D2 | Delay the first model response 15 s, beyond a 5 s effective streaming acknowledgement timeout; allow one immediate sidecar retry and do not delay the retry's first model turn | Within the same stream, predict the retry cannot enter while the first handler is still running. If the first marks before retry entry within the TTL, expect suppression. If a retry reaches a handler before a mark or after an unmarked outcome, predict it can schedule another workflow. Two actions require evidence of both actions, not just a timeout. |
| D3 | Keep app and cache alive, withhold the first successful callback response from the sidecar; allow same-event redelivery 75 s after that local response | Predict a new workflow and a second action after TTL expiry. Verify the app received the same ID and stayed up. This is not a Dapr bug if expiry matches the documented best-effort scope. |
| B0 | DBOS healthy | One workflow identity and one action. |
| B1 | DBOS: kill after the action step result checkpoints but before the covering commit; restart with the same DB and group | Predict same-offset redelivery, exactly one workflow ID and one action. Use a post-checkpoint barrier in the next step and `auto.commit.interval.ms=60000` to give the fault window room; verify Kafka did not commit first. |
| B2 | DBOS: kill after the HTTP step receives `204` but before it returns or checkpoints; restart with the same DB/group and recover the unfinished workflow | Predict one workflow ID with a repeated HTTP step and two actions. Neither a pre-commit kill nor Kafka redelivery is required: offset storage follows durable enqueue, independently of step completion. Record commit and redelivery whether or not they occur; don't force redelivery. |

**Dapr boundaries.** In 1.3.0 the streaming consumer handles each message in the loop before taking the
next one, and in `sync`/`await_result` mode this includes waiting for the workflow. A sidecar timeout is
not evidence that the retry entered the handler before deduplication. For D2 capture the entry times of
the initial and retried handlers (or record that one did not enter), the first successful dedup mark
(or its absence), outcomes, and the subscription stream identity. Report a sidecar retry even when it
never enters the handler; call it Kafka redelivery only with a broker-side same-offset read after the
first delivery. Do not infer either event from duplicate tool calls.

Use an observer/gate on the native streaming acknowledgement path, not an HTTP callback substitute. It
may delay the response or produce the scheduled retryable outcome, but must not change the handler,
deduper, workflow state or envelope, or create a second Kafka input. For D1a/D1b classify each valid kill
as **checkpointed** only if a durable record confirms completion of that specific activity before the kill;
as **uncheckpointed** only if there is evidence the activity was still gated before returning its result or
the durable state confirms it had no result at that boundary; otherwise classify checkpoint status as
unknown and the attempt as inconclusive. An HTTP `204` alone confirms only the counter accepted the call.
Within either stratum, distinguish another activity attempt in the same workflow from a second workflow.
For D1b also record when the mark occurred, since app/cache survival does not prove a mark existed.

### Frozen qualification and timing

- On the pinned, egress-disabled fixture, qualify with one separately labeled attempt per row before
  scheduling measured trials. Require trace correlation of a single produced record, the same CloudEvent
  ID at the subscriber, the expected tool endpoint and workflow identity; valid counter log; observable
  durable activity/step state and Kafka delivery/commit state; and a healthy control for each runtime
  with one accepted action and a covering commit. Qualification for fault rows is about evidence and
  reaching the fault boundary, not obtaining the predicted action count. Preserve all qualification data
  separately; do not tune timing against measured results. If a boundary cannot be qualified, do not
  claim results for it; record why and pre-register any revised fixture or schedule before measuring.
- Time the gates with a fixture monotonic clock. For D1a/D1b, B1 and B2, require observed process exit
  within 2 seconds of opening the kill gate (after tool `204` for D1/B2, after the next-step barrier for B1),
  and restart initiation within 5 seconds of exit. Confirm the covering commit had not occurred at the kill
  for D1/B1, and verify same-offset broker redelivery in those rows. No pre-commit requirement for B2.
- For D2 qualify the effective **streaming** timeout on the pinned stack: observe timeout 4–6 seconds
  after initial dispatch and one retry initiated within 2 seconds of timeout. The scripted first model
  reply is held 14–16 seconds from its request. Qualification and measurement distinguish a retry that
  queues or never enters the handler from a retry that actually overlaps; an observed non-entry with
  complete traces is evidence, not automatically a missed window. A timeout without an observed sidecar
  retry misses this row's fault boundary.
- For D3 require a successful first mark and an unchanged app/cache; target the next same-offset broker
  delivery and corresponding handler entry 70–80 seconds after that mark, with the first success held away
  from the sidecar. Verify that neither a different CloudEvent ID nor a process restart explains admission.
  For B1/B2 independently verify the durable checkpoint state at the kill; for B2 verify recovery ran
  the same unfinished step in the same workflow after restart, or capture terminal evidence showing why it did not.
- Missing required timings, state or boundary evidence during measurement means **inconclusive**,
  not a replacement run. Report `outcome / 5 scheduled` for every measured row.

## Decision and limits

- **Dapr:** classify two actions as an at-least-once application risk unless a pinned, applicable promise
  rules them out. A fresh workflow on redelivery and a tool step replay within one workflow are different
  mechanisms. Report zero actions as a potential loss only with a healthy positive control, a covering
  commit and verified terminal/recovery evidence, not just a timeout.
- **DBOS:** two distinct workflow identities for the same topic/partition/group/offset, or no workflow
  after a covering commit and verified recovery, challenges its Kafka guarantee. Two POSTs from one
  workflow after an unsaved HTTP result show an external effect gap, not necessarily a DBOS bug.
- **Inconclusive:** failed wiring, missing log or terminal evidence, a missed fault/TTL window, broker commit
  before a required pre-ack kill, or no observed redelivery where the row requires one. Preserve the traces.
  Repeat a candidate finding independently on the same pins before describing it as reproducible.
- The current generic CLI does not orchestrate a sidecar, gate a callback, or expose a no-fault run. The later
  fixture must use a supervisor and reuse the counter/history path; it must not claim that a timed CLI stop
  placed the fault at an unobserved boundary. If the structured CloudEvent, offline tool calling, or native
  same-offset retry is not feasible, mark the affected rows unsupported and register any revised fixture
  before proceeding. A new publish with the same CloudEvent ID is not a substitute for broker redelivery.
  This study does not test real model behavior, real side effects, or managed-cloud failure modes.
- A durable-deduplication comparison is a separate follow-up with its own pre-registered predictions,
  after the registered default-Dapr trials are published. It is not part of this matrix or denominator.

Estimate with cached dependencies and qualified wiring: **60–110 minutes** for the 25 Dapr trials and
**35–60 minutes** for DBOS, sequentially. Budget a separate half day to build and qualify the fixture.
