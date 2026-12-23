# Proposal: Try killing a consumer at its commits

> Status: waiting for the maintainer's approval. No code has been written. This is an experiment, not a feature.

## Why

Streamjack stops an app after a number of seconds, so users have to guess the right moment. The dangerous moments are not
random: they are just before and just after the app commits an offset.

- **Killed just before a commit:** the work may be done, but Kafka does not know. The record comes again.
- **Killed just after a commit:** Kafka thinks the work is done. If it is not, the record is lost.

If Streamjack sits between the app and Kafka, it can see each commit and kill the app at exactly that moment. The app
needs no code changes. We have not tested whether this works.

This replaces the earlier plan for `sweep`, which only tried many stop times and so automated the guessing.

## What Changes

One experiment in `studies/commit-point-prototype/`. The released tool does not change.

1. Run the app once without killing it, and list its commits.
2. For each commit, run it again and kill the app just before the commit reaches Kafka.
3. For each commit, run it again and kill the app just after Kafka accepts it.
4. Restart the app each time and check every record, as Streamjack does today.

## Pass or drop

These rules are fixed before the first run. The idea **passes** only if all four are true:

1. **It is right about simple apps.** An app that commits after its work shows duplicates and no loss. An app that commits
   before its work shows loss.
2. **It finds a real bug.** It finds the loss in SmallRye #3655 without being told a time, and finds it again at the same
   point in 3 of 3 repeats.
3. **It raises no false alarm.** The sequential version of the same SmallRye app shows no loss.
4. **It hits the right moment.** In every counted run, the offset stored in Kafka proves that the kill came before or
   after the chosen commit.

If any rule fails, we **drop the idea**. We may fix a mistake in the experiment itself once, but must write down what was
wrong and run everything again. We may not change the rules. The result is published either way.

## After a pass

A pass shows that the idea works, not that anyone needs it. Two more checks come before a real feature, each with its own
OpenSpec change:

1. Try it on five open-source consumers that we did not write.
2. Ask five Kafka developers to run it on their own app.

If nobody outside the project uses it about six weeks after a version is released, we stop building it as a product.

## Out of Scope

- A CLI command, a JUnit extension, or a release.
- Checking databases, share groups, transactions, encrypted connections, or several partitions.

## Impact

- One new folder in `studies/`, built only with `-Pall`. No new top-level module and no change to published files.
