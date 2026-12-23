# Tasks

## 1. Plan

- [ ] 1.1 Maintainer approves this change

## 2. Replay one stop time

- [ ] 2.1 Add `--stop-after` to `run`, with option tests and help text

## 3. Sweep

- [ ] 3.1 Work out stop times and the trial limit (unit tests, including bad input)
- [ ] 3.2 Run the scan and the repeats with a fake trial (unit tests for order, counts and early end)
- [ ] 3.3 Write `sweep.json` after every trial and document the format in `docs/design.md`
- [ ] 3.4 Print the table, totals, warnings and replay command (unit tests with fixed results)
- [ ] 3.5 Run a small real sweep of the sample app with Docker, and check that no container is left

## 4. Proof and docs

- [ ] 4.1 Sweep the SmallRye app and its sequential control, and publish the result against the predictions
- [ ] 4.2 Update the README, quickstart and changelog

## 5. Review

- [ ] 5.1 Author reads the whole diff, and `mvn -Pall verify` passes
- [ ] 5.2 Reviews by the maintainer, SOL and ASTAR
- [ ] 5.3 Open the pull request
