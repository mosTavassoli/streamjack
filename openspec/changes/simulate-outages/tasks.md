# Tasks

- [x] 1.1 Maintainer approves this change
- [ ] 2.1 Read and validate `spec.outage`
- [ ] 2.2 The relay, with tests for split text, several connections, and dropped data
- [ ] 2.3 Kill during the outage, restart, and the `outage` part of `summary.json`
- [ ] 2.4 Tests with a real PostgreSQL: an app that commits too early, one that commits after the write, and every way the
  outage can fail to happen
- [ ] 3.1 Jitsu with YAML only: 3 runs with the outage, 1 without. Show the maintainer the result before going on
- [ ] 3.2 Guide, README, design page and changelog
- [ ] 3.3 `mvn -Pall verify` passes, ASTRA review, SOL review, pull request
