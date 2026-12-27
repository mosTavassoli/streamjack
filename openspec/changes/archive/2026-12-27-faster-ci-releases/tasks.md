## Tasks

- [x] Get maintainer approval (2026-12-27).
- [x] Split `ExploreIT` without changing the default Maven build, and prove neither job loses coverage. Run locally with
  the commands of the two jobs: the build had the other six integration test classes of the consumer and not `ExploreIT`;
  the explore job had only `ExploreIT`, with all four tests.
- [x] Add and test the README-only fast path, including a mixed diff and a rename.
- [x] Add and test the exact-tree release path, including successful reuse and fallback on changed trees,
  missing proof, and a previous run that did not execute full verification. The answers from GitHub are simulated in
  these tests. The first real reuse can only happen with the next release.
- [x] Document release checks, validate OpenSpec, read the diff, and build (all 18 modules passed).
- [x] ASTRA review, address findings, then SOL review. The findings and what we accepted are in `design.md`. The last two
  small fixes (tabs in a README command, one sentence in the release guide) were tested but not reviewed again.
- [ ] Check the full path in GitHub CI and record measured wall time in the pull request.
