# Ordered-by-key processing across a partition handover: plan (written before implementation)

Status at publication: no implementation or runs yet. Results will be reported against this plan, including
expectations that turn out wrong, and inconclusive runs.

Status update (1 December 2026): paused before implementation, in favor of exploratory probes of newer code. Not run;
no results. The plan below is unchanged.

## Why

The [ordered-key crash study](ordered-key-crash-results.md) showed SmallRye Reactive Messaging's `ordered=key`
processing with the `throttled` commit strategy holding its guarantees across a forced kill (40 of 40 attempts). It
excluded rebalances. Rebalances are what slow AI-agent consumers trigger in practice: a team scales out while model
calls are slow, and a partition moves to another instance while a record is still being processed. They are also
where this feature has had bugs before ([#3403](https://github.com/smallrye/smallrye-reactive-messaging/pull/3403)).

## Question

With `ordered=key` and `commit-strategy=throttled`, when a partition moves from consumer A to a new consumer B while A
is still processing a record of that partition, and a later record with the same key is waiting behind it in A:

1. When A finishes the record after losing the partition, can its acknowledgement move the group's committed offset
   past a record that B, the new owner, is still processing?
2. Does A still start the waiting same-key record of the partition it no longer owns?

## What is known

- The SmallRye maintainer explained in [#2274](https://github.com/smallrye/smallrye-reactive-messaging/issues/2274)
  (open; "Missing documentation on rebalance handler behavior with throttled strategy") that records already being
  processed when a partition is revoked are not waited for: "that record will be re-processed after the rebalance".
  **A and B both processing the held record is therefore known behavior.** It is recorded, not counted as a lead.
- [#816](https://github.com/smallrye/smallrye-reactive-messaging/issues/816) (merged 2020) fixed a crash when a record
  of a revoked partition was acknowledged late, because the partition's offset store no longer exists after
  revocation. The intended behavior is that such a late acknowledgement does not commit.
- [#1404](https://github.com/smallrye/smallrye-reactive-messaging/issues/1404) ("Clear queue of kafka records from
  revoked partitions", merged) intends that records of a revoked partition that have not started are dropped.
- Both fixes predate `ordered=key` (4.33.0, [#3208](https://github.com/smallrye/smallrye-reactive-messaging/pull/3208)),
  which buffers records per key. The upstream `OrderedProcessingRebalanceTest` uses a mock consumer with a simulated
  revocation and checks that the retained partition keeps processing and the revoked one mostly stops; it does not
  check committed offsets after a late acknowledgement, a handover to a second process, or whether a queued same-key
  record starts after revocation.

Questions 1 and 2 test intended behavior shown in merged fixes, not a documented guarantee. A violation is therefore a
lead to investigate and report as a question, not a claim of a bug.

## Setup

Unchanged from the [crash study](ordered-key-crash-plan.md#setup) unless stated: the `ordered-key-fixture` module,
Quarkus `4.0.0.CR1`, SmallRye Reactive Messaging `5.0.0-RC2`, Kafka `apache/kafka:4.2.1`, Java 21, the version gate,
child JVMs with per-offset gates and numbered events, the environment allowlist, and the committed-offset monitor.

Additions, all fixed before the first measured run:

- **Group protocol and assignor pinned:** `group.protocol=classic` and
  `partition.assignment.strategy=org.apache.kafka.clients.consumer.RangeAssignor`. With the classic protocol the
  broker does not check which member owns a partition when it accepts an offset commit, so protecting against a late
  commit is the client's job, which is what question 1 tests.
- **Deterministic handover:** one partition. The range assignor gives it to the member whose id sorts first; member
  ids start with the client id, so A uses a client id that sorts after B's. Whether the handover happened is never
  assumed: it is read from A's `REVOKED` and B's `ASSIGNED` reports.
- **Per-owner gates:** each child keeps its own gates, and the parent records each child's release times separately.
- **Group state from the broker:** the parent reads the group's members, their client ids, and their assignments with
  the admin client, to confirm a stable group in which B owns the partition and A is still a live member with no
  partition. A's exit and B's start must not masquerade as a handover.
- **Fetch evidence:** a consumer interceptor in the child reports each fetched record's offset (`FETCHED`), so the
  parent can tell whether offset 3 reached A at all.
- **Acknowledgement marker:** the child reports `ACK_INVOKED` when it calls `ack()`, then `ACKED` or `ACK_FAILED` when
  the ack stage completes.

## Cases

### H: handover with an unfinished record

Records on one partition: `0:P`, `1:A`, `2:B`, `3:A` (offset:key).

1. Start JVM A. Require `ENTERED` 0, 1 and 2, and `FETCHED 3` (offset 3 reached A). Release 2; require `ACKED 2`.
   Release 0; require `ACKED 0`. Offset 1 stays held, and 3 (key `A`) is behind it. Without `FETCHED 3`, H5 is
   inconclusive.
2. **H1:** a fresh observation of committed next offset exactly 1.
3. Start JVM B in the same group, with all of B's gates closed. **H2:** A reports `REVOKED` for the partition, B
   reports `ASSIGNED` for it, A reports no later `ASSIGNED` for it, and the broker's group description shows a stable
   group in which B owns the partition and A is a live member without it.
4. **H3:** B reports `ENTERED` for offset 1. This is a prerequisite for the next step, not a separate result: A is
   still processing offset 1 too, which is known behavior (#2274) and is recorded.
5. With all of B's gates still closed, take a fresh baseline read. If it already shows a committed next offset beyond
   1, record a pre-release lead (the first lead rule), not a late-acknowledgement effect. Otherwise it must show 1.
   Release offset 1 in A only, and require A's `ACK_INVOKED 1`; record whether the ack stage completed or failed.
   Then observe for 10 s after `ACK_INVOKED 1`, with successful fresh reads throughout and a closing read before
   anything in B is released. Ten seconds is a bounded observation, not proof that a late commit could never occur.
   - **H4:** no fresh observation in that window shows a committed next offset beyond 1. An observed value beyond 1
     is a lead; it does not identify which member issued the commit.
   - **H5:** in A's own contiguous event order, no `ENTERED 3` follows A's `REVOKED` (before any reassignment to A).
6. Release B's already-entered records and every later entry. **H6:** in B's own event order, `ENTERED 3` comes after
   `WORK_COMPLETE 1`. **H7:** a fresh observation of committed next offset 4.

### P: positive control for the commit check

The same four records, one JVM, and `commit-strategy=latest`, which the SmallRye documentation describes as
at-least-once only without asynchronous processing: it schedules an asynchronous commit of the acknowledged record's
offset plus one if that is higher than before, without waiting for gaps. Require `ENTERED` 0, 1 and 2. Hold 0 and 1;
release only 2 and require `ACKED 2`. **Detected** means a fresh read, started after `ACKED 2` arrived and completed
within 30 s, shows committed next offset 3 while neither held gate has been released. This case shows that the fixture
detects a committed offset beyond a held record on a real broker; a detection is the expected result, not a finding.

## Verdicts

The rules of the crash study, generalized to a partition with more than one owner over time:

- **Lead (H)**, positive evidence only:
  - a fresh observation of a committed next offset beyond offset `o`, counted only in a witnessed stable phase: A
    before B starts, or B after H2 and H3. The owner's `ENTERED o` must precede the admin request, and the owner's
    gate for `o` must remain closed through the response. Reads spanning the handover are descriptive only (H4, and
    the crash study's rule before the handover);
  - in A's own contiguous event order, `ENTERED 3` after A's `REVOKED` and before any reassignment to A, given
    `FETCHED 3` in A (H5). This is a post-revocation handler entry: it does not show where the record was buffered,
    and it is not a violation of a documented guarantee;
  - in one JVM's contiguous event order within one assignment, a same-key record entering before the earlier
    same-key record's `WORK_COMPLETE` (H6, and the crash study's rule).
- **Detected (P):** as defined in case P. A valid observation window without detection is a **fixture miss**,
  reported as such. Neither a detection nor a miss is a connector lead.
- **Inconclusive:** a timeout; an assignment pattern other than the expected one (A: one `ASSIGNED` then one
  `REVOKED`; B: one `ASSIGNED`; P: one `ASSIGNED`), or a group description that does not show the expected stable
  owner; a missing `ACK_INVOKED 1` or missing closing read in H; failure to reach the intended interleaving; a
  sequence gap in a trace that a claim depends on; a child that halted itself. Lead evidence gathered under an unexpected assignment
  pattern is reported but not counted as a lead. A version mismatch is a setup stop, not a run.
- **Pass (H):** every numbered check holds.

Both processing the same record (A and B on offset 1), and A's `ACKED 1` after revocation, are recorded and are not
criteria.

## Runs

Each case runs exactly 10 scheduled attempts on Windows and 10 on Linux (WSL or CI), from one committed revision.
Inconclusive attempts are not replaced. Diagnostic and development runs are reported separately. Every attempt
records the same evidence as the crash study, plus each JVM's release times and assignment reports.

## Expectations (recorded before running)

1. **H:** in each platform, at least 9 passes, zero leads, and at most 1 inconclusive. That is, no observed advance
   of the committed offset beyond 1 during H4 (#816), and A does not start the fetched same-key record after
   revocation (#1404). The test cannot detect a commit of the same value, or identify which member committed.
2. **P:** in each platform, at least 9 detections, zero fixture misses, and at most 1 inconclusive.
3. No expectation is registered for whether A's ack stage after revocation completes or fails; it is recorded.

## If there is a lead

As in the crash study: reproduce it at least twice, reduce it to a minimal standalone reproducer (no Streamjack code)
on the same versions, check it against the latest SmallRye release, and search upstream issues again. Then ask
upstream, with the reproducer and exact versions, whether the behavior is intended; questions 1 and 2 concern intended
behavior from merged fixes, not a documented guarantee. Nothing is reported upstream without Mostafa's agreement.

## Definition of done

- Plan committed before any implementation.
- Both cases implemented, with the version gate and synthetic-trace tests for the new verdict rules, and passing (or
  reported honestly) in `mvn verify`.
- Results page with every attempt against these expectations, deviations from this plan, and limitations.
- Intended to work on Linux, macOS and Windows; measured on Windows and Linux. No paid calls.

## What this does not claim

- That ordered processing is correct across rebalances in general: one partition, one handover from one member to
  one new member, the classic group protocol, the range assignor, and one SmallRye version.
- Anything about the newer consumer group protocol (KIP-848), cooperative rebalancing, multiple partitions, or a
  member leaving rather than joining.
- Exactly-once processing: duplicate processing around a handover is expected at-least-once behavior (#2274).

## Cost

No model calls. Docker, a local Kafka container, and two short-lived JVMs per attempt.
