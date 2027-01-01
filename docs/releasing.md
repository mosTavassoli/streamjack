# Making a release

For maintainers. Nothing here publishes automatically.

## What CI runs

| Change | Linux checks |
|---|---|
| `README.md`, with or without files under `openspec/`. On `main` only if CI passed for the commit before | Links and download names only |
| Merge of a version-only release that its pull request already tested | None again, see below |
| Everything else, and every unclear case | Everything: `build` and `explore` run next to each other |

The `route` job decides and writes its reason into the run summary. `verified` is the one result for all Linux checks.
The rules and their tests are in `tools/ci-route`. A pull request is judged by the rules on `main`, not by its own. It
can still change the workflow file itself, so review such changes with care.

Windows runs a short check for every change except a pull request that gets the README check. The same test runs on a
Mac in the separate `macOS` workflow for pull requests that don't get the README check, or on demand via **Run
workflow** in Actions. It does not run automatically after a merge, so a runner shortage cannot turn `ci` on `main`
red. The separate `streamjack` workflow always runs. `mvn -Pall verify` on your machine still runs all Maven suites.

**When a release is not tested again.** All of this must be true, or everything runs again:

- The project version changed. Every other changed file is documentation or differs only by that version, and no workflow
  file changed.
- The pull request came from this repository, not from a fork.
- `build`, `explore`, and `verified` passed for its last commit, on exactly the Git tree that is now on `main`.

## Steps

1. Change the version in every `pom.xml`, `Streamjack.java`, `ConsumerShutdownIT.java`, the issue templates, and the
   changelog, with an [OpenSpec change](../openspec/README.md). Get it reviewed and open the pull request.
2. **Wait until `verified`, the Windows check, and the `streamjack` workflow passed, then merge.** If `verified`
   has not passed when `route` looks for it, `main` runs everything again. Wait for the separate `macOS` check on the
   PR: it must pass, unless GitHub confirms it was cancelled before it acquired a runner. A failed macOS test stops
   the release.
3. On `main`, check `verified`, the Windows check, and the `streamjack` workflow. If `route` says `reuse`, open the
   run that it names. If you also need to test macOS on the merged commit, run its workflow manually on `main`.
4. Build `streamjack-consumer-cli.jar` and `streamjack-kafka-all.jar` from the merged commit, never from the branch:

   ```text
   mvn -Pall -pl :streamjack-consumer,:streamjack-kafka -am -DskipTests clean package
   ```

5. Copy them and `streamjack-consumer/examples/sample.yaml` into an empty folder and run the
   [quickstart](test-your-consumer.md#quickstart) there. It must say `CLEAN`.
6. The maintainer approves the notes and files. Create the release with a tag on the merged commit.
7. Download the files from the release and run the quickstart again.
