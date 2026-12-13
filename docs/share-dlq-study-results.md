# Kafka 4.4 share-group DLQ: results

What happens to a record that a share consumer rejects, when Kafka 4.4's broker-side dead-letter queue
([KIP-1191](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/373885564/KIP-1191+Dead-letter+queues+for+share+groups))
is healthy, missing, or too small. The [plan](share-dlq-study-plan.md), with every prediction, was committed before
the first trial. This page reports all 24 scheduled trials.

## Setup

`apache/kafka:4.4.0` (pinned digest in the plan), `kafka-clients` 4.4.0, one broker, one partition, a fresh topic
and share group per trial. Each trial sends one record, rejects it explicitly on its first delivery, waits for the
coordinator lag to reach zero, from which we infer archival, repairs the destination, runs a same-group replacement consumer for 90 s
with two progress records, and reads the DLQ topic from the start to its end. Run on Windows (Docker Desktop) on
2026-12-13 with runner commit `1d9bf22`. The header and archival evidence clarifications in the plan were committed
before the measured trials. The C1a/C1b self-checks run while building the fixture are not counted. No deviations
or replacement trials occurred.

## Results

24 of 24 trials completed with all required evidence. None were inconclusive or missed. Every arm matched its
prediction in 3 of 3 trials.

| Arm | Setup | DLQ row after repair and 90 s | DLQ failure found in captured logs | Matched prediction |
|---|---|---|---|---|
| C1a | Healthy DLQ, copy off | Headers only | No | 3/3 |
| C1b | Healthy DLQ, copy on | Key and value match | No | 3/3 |
| L1 | DLQ topic missing, auto-create off | **No row** | Yes | 3/3 |
| L1c | DLQ topic missing, auto-create on | Headers only (topic created) | No | 3/3 |
| L2 | 64 KiB record, DLQ limit 8192 bytes, copy on | **Headers only, payload absent** | **No** | 3/3 |
| L2c | Same record, copy off | Headers only | No | 3/3 |
| L2d | Same record, DLQ limit 1 MiB, copy on | Key and value match | No | 3/3 |
| L2e | DLQ limit 100 bytes, copy off | **No row** | Yes | 3/3 |

In all 24 trials, the original record was not delivered again to the same group within 90 s, and both progress
records were delivered and accepted.

## What this means

1. **Missing or too-small DLQ: no row, no redelivery.** In L1 and L2e the broker logged
   `Failed to write to DLQ, proceeding to ARCHIVED regardless.` and coordinator lag indicated archival. After repairing the
   destination, no DLQ row and no same-group redelivery were observed within 90 seconds. This is the
   archive-on-error behavior that KIP-1191 documents. It is not a bug, but the record leaves the consumer's view
   without a DLQ copy.
2. **Copy enabled, but no payload.** In L2, the DLQ row contained context headers but no key or value. We found no
   DLQ failure in the captured broker logs. L2d copied both. The 4.4.0 source explains this size-based fallback (the
   copy budget is the DLQ topic's `max.message.bytes`); we did not find it in the documentation listed in the plan
   or KIP-1191.
3. **Original application header absent.** None of the 18 observed DLQ rows contained `study-trial`, including all
   six matching-copy rows, as the 4.4.0 source predicts.

## Limits

- One broker, one partition, one record per trial, a rejection on the first delivery. No crash, restart, or
  delivery-limit case was tested.
- "Archived" is inferred from the share coordinator's lag reaching 0, not observed directly, and is not proof of
  durable persistence. See the plan's evidence rule.
- "No row" means no DLQ row and no same-group redelivery after repair within 90 seconds. The source record can
  still exist in its topic.
- Kafka 4.4.0 only. Later versions may behave differently.

## Data and reproduction

All 24 trial records (settings read back from the broker, the rejection result, the lag readings, DLQ rows before
and after repair, the replacement consumer's deliveries, and the broker log lines) are in
[`experiments/share-dlq-4.4.0/2026-12-13/`](../experiments/share-dlq-4.4.0/2026-12-13/). To run the study (about one
hour, Java 21 and Docker):

```text
mvn -pl share-dlq-fixture -am verify "-Dit.test=ShareDlqStudyIT" "-Dshare.dlq.study=true"
```
