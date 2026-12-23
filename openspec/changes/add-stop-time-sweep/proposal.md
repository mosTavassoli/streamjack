# Proposal: Find the stop time that loses data

> Status: waiting for the maintainer's approval. No code has been written.

## Why

One trial tests one stop time, and users have to guess which one. The guess decides the result: with the same SmallRye
app, a 4 s stop showed duplicates and a 7 s stop showed a possible loss in 3 of 3 runs
([data](/studies/loss-fuzzer/README.md#black-box-parity)). Someone who tried only 4 s would have missed the loss.

## What Changes

A new command tries many stop times and shows which ones cause a problem:

```text
java -jar streamjack-consumer-cli.jar sweep orders-test.yaml orders-sweep --from 0s --to 10s --step 1s --repeat 3
```

Example of the planned output (made up):

```text
Scan: 11 stop times, one trial each
  0s-3s    CLEAN
  4s       DUPLICATED      ok-1
  5s-6s    CLEAN
  7s       POSSIBLE LOSS   bad-1
  8s-10s   CLEAN
Repeats: 3 new trials for each stop time with a problem
  4s       DUPLICATED      2 of 3
  7s       POSSIBLE LOSS   3 of 3
Trials: 17 scheduled, 17 run, 0 not verified
Replay: java -jar streamjack-consumer-cli.jar run orders-test.yaml --disposable-kafka --stop-after 7s
```

- `sweep` always uses a fresh disposable Kafka for each trial.
- It scans every stop time once, then runs new repeats only for the stop times that showed a problem.
- It reports every scheduled trial, including those it could not verify.
- `run` gets `--stop-after <time>`, so a finding can be replayed without editing the file.
- Results are saved in `sweep.json`, next to the normal files of each trial.

## Out of Scope

- Running trials in parallel, or choosing stop times automatically.
- Resetting anything other than Kafka between trials, such as the app's database.
- Several partitions or app instances, rebalances, and share groups.
- A JUnit extension or GitHub Action.

## Capabilities

### New Capabilities

- `stop-time-sweep`: run one consumer test at many stop times and report where it loses or duplicates records.

### Modified Capabilities

None.

## Impact

- Code: `streamjack-consumer` only. The `ConsumerTest` file format does not change.
- New versioned format: `streamjack.dev/sweep/v1alpha1`, documented in `docs/design.md`.
- Docs: README, quickstart and changelog.
- Review: complex, because it adds a result format and starts many processes and containers.
