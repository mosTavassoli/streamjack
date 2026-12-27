# Design

## Test split

Use an opt-in exclusion in the CI full build, scoped to `ExploreIT` in the consumer module. The parallel job
builds the packaged consumer with its upstream modules and runs that test class exclusively. Verify the
test reports show all four tests in the explore job and none in the full job. Keep Windows, macOS, and
the loopback mock checks.

## Fast paths

Use one routing check in `ci` and fail closed to full CI when the event's diff or release evidence cannot
be verified. For the README fast path, `README.md` must be modified, not renamed or deleted, and every
other changed path must be under `openspec/`. The approved plan first said `README.md` alone. That would never
apply, because every pull request here adds an OpenSpec change. No build or test reads `openspec/`. Check local links and the quickstart's release asset names without Kafka.

For a release merge, use GitHub's PR and workflow metadata to tie successful jobs to the actual checkout
tested in the approved PR. Compare the tested tree with the merged tree using Git objects; do not assume the
PR head SHA is the CI checkout SHA. Reuse only full verification from this repository for a merged release
PR, never for a fork, a docs-only run, an old attempt for a different revision, or if CI itself changed in
the release PR. Do not execute code from a previous run's artifacts or rely on text in a PR description.
If the candidate evidence is missing, stale, or ambiguous, the build runs in full.

The router is `tools/ci-route`, a Java class without dependencies, so its rules have tests on every platform. A
pull request that passed `build` and `explore` leaves an artifact named after the Git tree that both jobs checked
out. Only the name is used, together with what GitHub says about that run and its jobs. "Version-only" means: the
project version changed, and every other changed file is documentation or differs only by that version. Windows
and macOS run again on `main`, because they take about a minute. The reuse covers the two long Linux jobs only.

ASTRA's review led to two more rules. A README push to `main` gets the docs check only if `verified` passed in the
push run of the previous commit; otherwise it would turn a broken `main` green. A pull request is judged by the
router of its base, without a token, so that it cannot change the decision about itself.

SOL's review added that Windows and macOS always run on `main`, because `verified` does not cover them. The explore job
does not count its tests: removing or disabling one is a visible code change, as it was before the split.

Accepted: a pull request can still replace the workflow file, as in every GitHub repository, so workflow changes need
a careful review. And the proof of a release is tied to the last commit of the merged pull request and to the tree,
not to the pull request number, which GitHub does not reliably report for a run. If two pull requests share that commit
and tree, they tested the same files with the same workflow, so either run is good evidence.

Keep stable workflow results and make the routing decision visible. The release procedure checks the
evidence before building fresh assets from the merge and running the sample; it does not publish automatically.
