# Proposal: Shorten CI and release verification

For 0.7.0 the full local build took 61 minutes, the full Linux CI job took about 52 minutes, and packaging
the release assets took 27 seconds. The Linux job runs all Maven suites in sequence, including `ExploreIT`.
We can shorten the wait without dropping tests or relaxing evidence on changed code.

## What changes

- Run the four packaged Kafka tests in `ExploreIT` as their own Linux job, in parallel with the remaining
  full suite. Require both for code changes. Local `mvn -Pall verify` still runs everything.
- Give README changes a fast docs check in the main CI workflow: the root `README.md`, with or without files
  under `openspec/`. Mixed changes, anything outside that allowlist, and ambiguous diffs use full CI. Leave the separate agent-safety workflow alone.
- For a version-only release PR opened from this repository, reuse the PR's successful full CI for `main`
  only when the exact Git tree tested on the PR is the tree actually merged. If that cannot be proven, run full CI
  on `main` as before. Always package and smoke-test assets from the merged commit; publication still
  requires maintainer approval. Keep the existing macOS runner-capacity policy.

No product or scenario changes, no automatic publication, and no new requirement for contributor credentials.
Measure the two Linux jobs before making any claim about their wall time.
