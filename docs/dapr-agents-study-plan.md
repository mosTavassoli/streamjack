# Pre-registered plan: Do Kafka-triggered Dapr agents repeat or lose actions?

Registered 2026-12-20, before any Dapr Agents or DBOS run. This is a plan, not a result.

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

Five independent trials per row (40 total), one message per trial. Run the rows in the order below,
once per round, for five rounds. Record every attempt, including missed windows; no replacing attempts
in the primary denominator. Use a two-minute recovery observation window after the final resume and a
10-second quiet window before shutting down the counter. Record callback start/response, sidecar or
process exit, broker commit snapshots, original and retried delivery identity, workflow ID and terminal
status, and counter rows. Retain the broker partition and offset, not just the CloudEvent ID.

| Row | Injected condition | Prediction |
|---|---|---|
| D0 | Healthy; no fault, immediate model reply | One settled input, one workflow and one action; otherwise investigate the fixture before fault trials. |
| D1a | Kill the **app** immediately after the tool receives `204` but before the subscriber success reaches Dapr, then restart | Same-offset retry can start a second workflow (cache is lost); predict two actions if the first workflow's tool result was durable. If the activity itself is replayed, distinguish that from a second workflow. |
| D1b | Kill **only the sidecar** in the same window, keeping the app alive, then restart the sidecar | With the callback still unmarked, predict a second workflow on retry; if the terminal result was already marked and the retry was within the TTL, predict one action instead. Report which boundary was hit. |
| D2 | Delay the first model response 15 s, beyond a 5 s effective callback timeout, with one immediate retry; don't delay the retry's first model turn | Predict a retry while the original is not marked. Predict two workflow IDs and two actions if both durable workflows finish; a timed-out wrapper with no retried delivery is not evidence for the hypothesis. |
| D3 | Keep app and cache alive, withhold the first successful callback response from the sidecar; allow same-event redelivery 75 s after that local response | Predict a new workflow and a second action after TTL expiry. Verify the app received the same ID and stayed up. This is not a Dapr bug if expiry matches the documented best-effort scope. |
| B0 | DBOS healthy | One workflow identity and one action. |
| B1 | DBOS: kill after the action step result checkpoints but before the covering commit; restart with the same DB and group | Predict same-offset redelivery, exactly one workflow ID and one action. Use a post-checkpoint barrier in the next step and `auto.commit.interval.ms=60000` to give the fault window room; verify Kafka did not commit first. |
| B2 | DBOS: kill after the HTTP step receives `204` but before returning and checkpointing; restart with the same DB/group | Predict one workflow ID with a repeated HTTP step and two actions. This calibrates the distinction between unique workflow identity and external effect atomicity, not a violation of the Kafka workflow-ID claim. |

Use a fixture-owned gate around the Dapr callback to observe the real handler's status and delay forwarding
or return a retryable failure to the sidecar when specified. It must not replace subscription handling,
modify the event ID, or create a second Kafka input. For D2, qualify that the callback deadline really
triggers a retry on the pinned Kafka component (a long model response alone is not proof). For D3, set
the verified retry/backoff path so redelivery is 75 s after the local success without restarting the app;
measure both times. For B1/B2, check DBOS step state and the broker offset independently.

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

Estimate with cached dependencies and qualified wiring: **60–110 minutes** for the 25 Dapr trials and
**35–60 minutes** for DBOS, sequentially. Budget a separate half day to build and qualify the fixture.
