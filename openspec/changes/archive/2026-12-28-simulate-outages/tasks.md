# Tasks

- [x] 1.1 Maintainer approves this change
- [x] 2.1 Read and validate `spec.outage`
- [x] 2.2 The relay, with tests for split text, several connections, and dropped data
- [x] 2.3 Kill during the outage, restart, and the `outage` part of `summary.json`
- [x] 2.4 Tests with a real PostgreSQL: an app that commits too early, one that commits after the write, and every way the
  outage can fail to happen
- [x] 3.1 Jitsu with YAML only: 3 runs with the outage, 1 without. Show the maintainer the result before going on
- [x] 3.2 Guide, README, design page and changelog
- [x] 3.3 `mvn -Pall verify` passes, ASTRA review, SOL review, pull request

Jitsu, official image `2.15.0-beta.159`, 2026-12-27, one Windows computer: `event-25` was a possible loss in 3 of 3 runs, the other 39
records were stored once, and the retry topic was empty. The run without an outage was `CLEAN`. Its kill came 8 seconds after the
last record was sent, when Jitsu had probably finished, so it is a weak control.
On 2026-12-28, 3 more runs without an outage, with 1,000 records and a kill 0.5 seconds after the last one, lost nothing and
repeated 162, 147 and 133 records. Every run had a fresh Kafka and database.
After the fixes from the ASTRA review, the 3 outage runs and the run without an outage were repeated, with the same results.
The same after the last code fix from the SOL review. `mvn -Pall verify` passed on that code. Afterwards only texts changed, and the
consumer unit tests and `OutageIT` passed again.
