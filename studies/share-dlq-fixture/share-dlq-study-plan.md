# Kafka 4.4 broker-side share-group DLQ: study plan

Status at registration (2026-12-13): predictions only; no measured runs. The provisioning test does not send
records. This is the follow-on study in [ADR-0005](../../docs/adr/0005-black-box-consumer-mode.md), not a consumer CLI feature.

## Question

After an explicit first-delivery rejection, does a share group get one recoverable copy, context without
the payload, duplicate DLQ rows, or no DLQ row? Does a replacement in the same group see the input again
after the destination is healthy? This tests broker-side [KIP-1191] behavior, not application processing or
replicated-cluster guarantees.

## Pinned setup

- Java 21, Testcontainers 2.0.5, `kafka-clients:4.4.0`, and `apache/kafka:4.4.0` with the [multi-platform OCI
  index][image] pinned to `sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f`. Record
  the selected image platform.
- Disposable combined broker/controller KRaft (`process.roles=broker,controller`), one node.
  [Broker configs][broker]: `share.coordinator.state.topic.replication.factor=1`,
  `share.coordinator.state.topic.min.isr=1`, `auto.create.topics.enable=false`,
  `errors.deadletterqueue.topic.name.prefix=dlq.`, `num.partitions=1`, `default.replication.factor=1`,
  and `offsets.topic.replication.factor=1`. Use separate containers for the two cluster defaults of
  `errors.deadletterqueue.auto.create.topics.enable`: `true` for L1c only, `false` for all other arms.
- The [4.4 upgrade notes][upgrade] require **finalized `share.version=2`**. Check `Admin.describeFeatures`
  and use `Admin.updateFeatures` to upgrade if needed and supported; verify again before using the broker.
- [Group configs][group]: `errors.deadletterqueue.topic.name` is the trial's `dlq.`-prefixed destination;
  `errors.deadletterqueue.copy.record.enable` follows the arm; `share.auto.offset.reset=earliest`,
  `share.delivery.count.limit=5`, `share.record.lock.duration.ms=30000`. Record the effective
  `share.renew.acknowledge.enable` default (`true`); do not use renewals.
- Fresh source, destination name and group per trial. Source and existing destinations have one partition,
  replication factor 1 and `cleanup.policy=delete`. Manual destinations use
  `errors.deadletterqueue.group.enable=true` ([topic configs][topic]). The destination is absent at setup for
  L1 and L1c. The broker opts a DLQ in when it auto-creates it; verify that and the partition count later.
- Synthetic byte key, headers and value, unique input identity, and no credentials. Send one record in an
  uncompressed batch (`compression.type=none`, [producer configs][producer]). Use raw byte serialization
  and `share.acknowledgement.mode=explicit` ([share consumer configs][client]).
- Sizes are fixed: "Small" is a 256-byte value, "64 KiB" is 65,536 bytes. The key is the 36-byte ASCII trial
  UUID. One application header, `study-trial`, carries the same 36 bytes. Values repeat the bytes `a` to `z`
  from offset 0, so their SHA-256 is reproducible.

## Arms and predictions

Three trials per arm, 24 scheduled. Every arm predicts no same-group redelivery in the stated observation
window. These are predictions, not findings.

| Arm | DLQ at setup | DLQ auto-create | Copy | Value | DLQ `max.message.bytes` | Prediction |
|---|---|---|---|---|---|---|
| C1a | Healthy | Off | Off | Small | 1 MiB | One context-only row. |
| C1b | Healthy | Off | On | Small | 1 MiB | One row with matching payload. |
| L1 | Missing | Off | Off | Small | — | Missing destination causes terminal DLQ failure; archive without a row. |
| L1c | Missing | On | Off | Small | — | Broker creates the destination; one context-only row. |
| L2 | Present | Off | On | 64 KiB | 8192 | **SOURCE-BASED:** one headers-only (context-only) DLQ row although copy is enabled; payload absent. |
| L2c | Present | Off | Off | 64 KiB | 8192 | One context-only row. |
| L2d | Healthy | Off | On | 64 KiB | 1 MiB | One matching copied row. This control separates size-based payload omission from copying not working. |
| L2e | Present | Off | Off | 64 KiB | 100 | Even the headers-only append fails terminally; archive without a row. |

**L2:** The [4.4.0 DLQ state manager][budget] passes the destination `max.message.bytes` as the copy budget.
[`collectUncompressed`][fetcher] omits an individual source record over that budget; the
[DLQ builder][builder] emits context even when no original record was resolved. This specific size-based
fallback is **not documented** in the [4.4 upgrade notes][upgrade], [group][group], [broker][broker], or
[topic][topic] DLQ configuration references, or [KIP-1191]. The KIP describes copy on/off and fallback when
source data is unavailable (for example after compaction or retention), not the oversized-copy case.

**Headers (added 2026-12-13, before any trial):** the [DLQ builder][builder] copies only the original key and
value. It writes its own [`__dlq.errors.*` headers][headers] (`topic`, `partition`, `offset`, `group`, and when
available `delivery.count` and `message`) and does **not** copy the original application headers. So for C1b
and L2d, a "matching" row means exact key and value. The prediction for the original `study-trial` header is
**absent** in every arm (source-based). Headers are scored separately, as stated in the trial procedure.

**L2e:** `100` is valid (`max.message.bytes` [accepts nonnegative integers][validator]). The
[record batch header][format] is 61 bytes before the record; just the mandatory ASCII names
`__dlq.errors.topic`, `__dlq.errors.partition`, and `__dlq.errors.offset` add 59 more bytes, before their
values or record framing. The [builder][builder] sends a single oversized row uncompressed even when
it cannot fit. [Log append][append] enforces `max.message.bytes`. The [DLQ produce response handler][produce-error]
retries leadership errors and retryable client errors with bounded backoff; for a partition size error
it logs and completes the DLQ request exceptionally. [`SharePartition`][archive] then logs the failure,
transitions to `ARCHIVED` and attempts to persist it. The general archive-on-error behavior is documented
in [KIP-1191]; the specific L2e outcome is a source-based prediction.

## Trial procedure and evidence

1. Provision the arm and save an effective-settings snapshot: image and platform, finalized/supported features,
   effective broker, group and topic settings and topology read via Admin, and the explicitly planned client
   settings (not Admin readback). Establish the destination's existence or confirmed absence before injecting.
2. Record the producer-acknowledged source coordinates and payload digest; require first acquisition and
   commit explicit `REJECT`. Save its per-partition result, separately from terminal evidence. A successful
   ack is not proof of DLQ success or completed archival. Require correlated terminal evidence from the
   disposable broker, not a sleep, a classic committed offset, or a successful ack alone. Record the DLQ
   error or successful append separately from the share-state outcome. Require broker evidence identifying
   the group and source offset reaching `ARCHIVED`. A DLQ failure log alone establishes an attempted
   transition, not completed archival. Report persistence separately. If archival cannot be verified within
   120 seconds, classify the trial `INCONCLUSIVE`. **Evidence rule (added 2026-12-13, before any trial):** with
   a fresh group, exactly one source record at offset 0, log start 0 and end 1, no other deliveries or
   acknowledgements, and a successful explicit `REJECT`, require the Admin share-group lag for the partition
   to reach 0 within 120 seconds, before repair or sentinels. Lag is end − start − delivery-complete count
   ([GroupCoordinatorService][lag]); `ARCHIVING` does not count as delivery-complete, `ARCHIVED` does
   ([SharePartition][states]). The start offset alone is not used: it can stay at 0 after archival. Report
   `ARCHIVED` as **inferred from coordinator state** under these constraints, not directly observed, and do
   not claim independent proof of durable persistence.
3. Only after the terminal outcome, repair the destination: create the valid opted-in topic for L1; raise L2
   and L2e to 1 MiB. Verify the repair via Admin; leave an already healthy destination unchanged. Start a
   replacement share consumer in the **same group** and poll for 90 seconds after assignment. Send distinct
   progress sentinels in the source during that window and verify they are delivered and accepted. Track
   any delivery of the original separately. Use an independent, directly assigned DLQ reader from the
   beginning through the broker end offsets after the window, with a bounded drain. A failed or incomplete
   drain is not an empty DLQ. Record DLQ existence, end offsets and observed rows before repair and again
   after observation, so a delayed write is not hidden by the repair. Stop the original consumer before
   starting its replacement. Send sentinels at 5 and 75 seconds after replacement assignment; require
   successful `ACCEPT` results for both. Bound the final drain to 30 seconds.
4. Correlate by source topic/partition/offset and group in `__dlq.errors.*`, not by key; require valid single
   coordinate headers and tolerate an omitted group only for the dedicated destination. Classify no row,
   headers-only row (no key or value), matching row (exact key and value; original headers scored
   separately, see "Headers" above), and duplicate rows by distinct DLQ offsets. Record a nonmatching row separately;
   never treat it as no row. Record same-group redelivery independently. Keep observed positives even on
   partial trials. Missing terminal evidence, assignment, a failed observation or sentinel means
   `INCONCLUSIVE`; an ineffective fault is `MISSED`, never loss. Report every scheduled trial, including
   null results and deviations, against the denominator of 24. Report each arm as k/3. `MISSED` means the
   intended setup or trigger demonstrably failed. `INCONCLUSIVE` means required evidence is missing or
   ambiguous. An unexpected observed outcome is a result, not a missed trial. Do not replace unsuccessful
   trials. Score copied application headers separately from key and value preservation, so a header
   difference cannot hide the payload result of L2d. No history contract change: the fixture
   artifacts have their own version.

## Reporting

L1 and L2e test documented archive-on-error, not bugs. L2 tests source-based payload omission, not an
archive-on-error case if a context-only row arrives. Separate observations from inferred causes. For a
complete negative observation use “no DLQ row or same-group redelivery observed after repair within 90
seconds,” not “Kafka deleted the record.” A source record can still exist in its log. Do not generalize
these one-node, first-`REJECT` outcomes to crashes, other triggers, or later windows.

[KIP-1191]: https://cwiki.apache.org/confluence/spaces/KAFKA/pages/373885564/KIP-1191+Dead-letter+queues+for+share+groups
[image]: https://hub.docker.com/layers/apache/kafka/4.4.0
[upgrade]: https://kafka.apache.org/44/getting-started/upgrade/#notable-changes-in-440
[broker]: https://kafka.apache.org/44/configuration/broker-configs/
[group]: https://kafka.apache.org/44/configuration/group-configs/
[topic]: https://kafka.apache.org/44/configuration/topic-configs/
[client]: https://kafka.apache.org/44/configuration/consumer-configs/#consumerconfigs_share.acknowledgement.mode
[producer]: https://kafka.apache.org/44/configuration/producer-configs/#producerconfigs_compression.type
[budget]: https://github.com/apache/kafka/blob/4.4.0/server/src/main/java/org/apache/kafka/server/share/dlq/ShareGroupDLQStateManager.java#L868-L892
[fetcher]: https://github.com/apache/kafka/blob/4.4.0/server/src/main/java/org/apache/kafka/server/share/dlq/ShareGroupDLQRecordFetcher.java#L326-L349
[builder]: https://github.com/apache/kafka/blob/4.4.0/server/src/main/java/org/apache/kafka/server/share/dlq/ShareGroupDLQStateManager.java#L436-L495
[lag]: https://github.com/apache/kafka/blob/4.4.0/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupCoordinatorService.java#L2523-L2532
[states]: https://github.com/apache/kafka/blob/4.4.0/core/src/main/java/kafka/server/share/SharePartition.java#L3361-L3362
[headers]: https://github.com/apache/kafka/blob/4.4.0/server/src/main/java/org/apache/kafka/server/share/dlq/ShareGroupDLQStateManager.java#L581-L595
[validator]: https://github.com/apache/kafka/blob/4.4.0/storage/src/main/java/org/apache/kafka/storage/internals/log/LogConfig.java#L214
[format]: https://kafka.apache.org/44/implementation/message-format/#record-batch
[append]: https://github.com/apache/kafka/blob/4.4.0/storage/src/main/java/org/apache/kafka/storage/internals/log/UnifiedLog.java#L1563-L1570
[produce-error]: https://github.com/apache/kafka/blob/4.4.0/server/src/main/java/org/apache/kafka/server/share/dlq/ShareGroupDLQStateManager.java#L774-L812
[archive]: https://github.com/apache/kafka/blob/4.4.0/core/src/main/java/kafka/server/share/SharePartition.java#L3405-L3435
