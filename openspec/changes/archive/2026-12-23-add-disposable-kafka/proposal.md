# Proposal: Disposable Kafka for one trial

> First OpenSpec change in this repository. It was written after the code, during review.

## Why

Before a trial, users had to start Kafka and create three topics. To repeat it, they needed new topic and group names in
both the YAML file and their app. That was most of the quickstart, and it blocks a later command that runs many trials
with different stop times.

## What Changes

- `run <config> [output-folder] --disposable-kafka` starts a fresh Kafka container, creates the three topics, runs the
  trial, and removes the container. The same file can be run again unchanged.
- The flag accepts only `127.0.0.1:<port>` in `spec.bootstrap` and needs Docker Engine 28.3.3 or later.
- Unknown `--` options are rejected. Before, a mistyped option was used as the output folder.
- The 0.5.0 changelog no longer claims that the CLI reports records committed before they were handled.

Without the flag, the runner still never creates topics. The `ConsumerTest` file format does not change.

## Out of Scope

- Running many trials with different stop times (`sweep`). This change prepares for it.
- Apps that run in their own container, and topics with special settings. Both still need the user's own Kafka.

## Capabilities

### New Capabilities

- `disposable-kafka`: start, check and remove a throwaway Kafka for one consumer trial.

### Modified Capabilities

None. The existing consumer CLI has no OpenSpec spec yet.

## Impact

- Code: `DisposableKafka` (new) and `ConsumerTestCli` in `streamjack-consumer`.
- Docs: README, consumer quickstart, changelog, [ADR-0007](/docs/adr/0007-disposable-kafka-for-one-trial.md).
- Dependencies: none added. The flag calls the Docker CLI.
