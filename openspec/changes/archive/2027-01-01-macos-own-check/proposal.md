# Proposal: No red `main` because GitHub has no free Mac

> Status: approved by the maintainer on 2027-01-01, before implementation.

## Why

After each of the last two merges, GitHub showed the CI run on `main` as failed, although no test failed. It had no free
Mac, cancelled the macOS job after 15 minutes, and counts that as a failure. To a visitor the project looks broken.

GitHub [says](https://github.com/orgs/community/discussions/211885) that it is short of Macs and expects this to get better in
January and February. The usual switch, `continue-on-error`, reportedly does not help for a job that never got a machine. It
would also hide real failures.

## What Changes

- The macOS test moves from `ci.yml` to its own workflow, `macos.yml`. The test itself stays the same.
- It runs for pull requests, and by hand. It no longer runs after a merge.
- A pull request that qualifies for the existing README-only check does not run it. Both workflows use the same router.
- Linux and Windows stay as they are.

## Effect

| Case | Today | After |
|---|---|---|
| No free Mac, after a merge | `main` is red | Does not happen, macOS does not run there |
| No free Mac, on a pull request | `ci` is red | Only the macOS check is red, `ci` is not |
| A real macOS failure on a pull request | Red | Red |

## What We Lose

`main` itself is no longer tested on macOS. The pull request is, together with `main` at that time. If something else is merged
in between, a macOS problem of both together is seen only in the next pull request.

## Not Chosen

- Asking for another kind of Mac, such as `macos-15`. It helped some people, but it can run out too.
- Starting the job again automatically. That needs more rights and code, and does not help when no Mac is free for hours.
- Removing the macOS test. We say that streamjack works on macOS, so we keep testing it.

## Impact

`ci.yml`, the new `macos.yml`, a shared routing workflow, and `docs/releasing.md`. No change to the tool. The rule for releases stays: a real macOS failure
stops a release, a missing Mac does not.
