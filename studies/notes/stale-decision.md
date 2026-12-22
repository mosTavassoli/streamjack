# One row, wrong decision

The [crash-tested follow-ups](../follow-up-crash/follow-up-crash-results.md) showed one database row per customer message after a
crash and a redelivery. One of their limitations was that the scripted model decided the same way on every delivery.
A real model may not. This page looks at what happens when a redelivered record is decided **differently** by the
second attempt, and both attempts write the same **mutable** decision.

Prompted by a reader's question on the
[share-group article](https://dev.to/mostavassoli/what-happens-when-a-40-second-llm-call-outlives-kafkas-30-second-lock-2ain):
what if the original worker finishes after its lock has expired and another worker has already taken over?

## Setup

[`StaleDecisionIT`](../../agent/streamjack-kafka/src/test/java/io/github/mostavassoli/streamjack/kafka/StaleDecisionIT.java)
runs on Kafka 4.2.1 and PostgreSQL 17.11 in Testcontainers as part of `mvn verify`. No model or credentials are used.

1. Two worker instances join one share group with a 3 s record lock. One refund ticket is produced.
2. The first delivery decides `APPROVE`, then holds its consumer thread, standing in for a slow model call. Its lock
   expires.
3. Kafka delivers the same partition and offset to the **other** worker (delivery count 2), which decides `REVIEW`.
   A scripted model stands in for a nondeterministic one: the decision depends only on the attempt.
4. The test releases the two writes in a chosen order. After both have written, the second attempt acknowledges the
   record, then the first.

The decision is one PostgreSQL row per ticket, written in one of three ways:

| Store | Write |
|---|---|
| Last write wins | `INSERT … ON CONFLICT (ticket_id) DO UPDATE SET decision = EXCLUDED.decision`, a common "idempotent upsert" |
| First commit wins | `INSERT … ON CONFLICT (ticket_id) DO NOTHING` |
| Epoch-checked | On receiving the record, each attempt claims the next owner epoch in the database (`… DO UPDATE SET owner_epoch = owner_epoch + 1 RETURNING owner_epoch`); its write is `UPDATE … WHERE ticket_id = ? AND owner_epoch = ?` |

## Result

Every case ended with **exactly one row**, so a "no duplicates" check passes in all six. The decision in that row:

| Store | Stale attempt writes last | Stale attempt writes first |
|---|---|---|
| Last write wins | **`APPROVE` (stale)** | `REVIEW` |
| First commit wins | `REVIEW` | **`APPROVE` (stale)** |
| Epoch-checked | `REVIEW` | `REVIEW` |

Each case also checks that the redelivery happened: the same offset, delivery count 1 then 2, on two different
workers, and no further delivery in the 4 s after both attempts finished.

Of the three policies tested, only the epoch-checked write preserved `REVIEW` in both write orders, with the second
delivery holding the newer database claim (epoch 2 against 1; the test checks this). The test also records every
write: in both orders, the stale attempt's write with epoch 1 updated no row and the newer write with epoch 2 updated
one, so the stale attempt was fenced out rather than merely losing the timing race. That fence is the database
claim, not Kafka ownership: an attempt that paused *before* claiming and claimed after the other one would hold the
newer epoch. Claiming as the first step after receiving the record keeps that window small, not closed.

Which answer is right is a business rule, not a Kafka one:

- If **the latest delivery decides**, the epoch-checked write gave the same answer in both orders. The other two
  stores kept the stale decision in one order each.
- If **the first committed decision is final**, first-commit-wins is correct by definition, and the stale attempt's
  `APPROVE` is the intended result when it commits first.
- Last write wins matches neither rule: the result is whichever attempt happened to write last.

## Kafka's acknowledgement is not the fence

After both writes, the second attempt acknowledged the record (`ACCEPT`), and then the stale first attempt did. The
stale `ACCEPT` returned no partition error from `commitSync()`. That is consistent with the Kafka 4.2.1 broker
treating an acknowledgement below the share partition's start offset as a no-op
([`SharePartition.acknowledge`](https://github.com/apache/kafka/blob/4.2.1/core/src/main/java/kafka/server/share/SharePartition.java#L1004-L1008)
skips such a batch before checking who holds it). It is not proof of ownership: by then the stale attempt's write had
already been attempted, and Kafka reported no error afterwards. The test records this result but does not assert it.
I found no statement about this case in KIP-932.

Kafka's delivery count is evidence of the redelivery here, not a fencing token.

## What this doesn't show

- **Timing is forced.** The test holds attempts at chosen points to produce each order. It shows that each order is
  possible and what each store does with it, not how often it happens in production.
- **One record, one partition.** With other unacknowledged records before it, the share partition's start offset
  may not move past the record, and the stale acknowledgement may be answered differently. Not tested.
- **A scripted model.** The attempts decide differently by construction. Whether a given model does so on a
  redelivery is a separate question.
- **The epoch protects this row only.** A side effect outside the database (an email, a payment API call) made by
  the stale attempt is not stopped by it; checking the epoch and then calling out still races. The receiving system
  has to enforce the fence or an idempotency policy.
- **Plain Kafka client.** Frameworks were not tested here.

## Run it

With Java 21, Maven and Docker:

```text
mvn -Pall -pl :streamjack-kafka -am verify -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=StaleDecisionIT -Dfailsafe.failIfNoSpecifiedTests=false
```

Each case prints a `DECISION RESULT` line with the deliveries, claims, writes and acknowledgement results.
