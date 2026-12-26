# Proposal: Release 0.7.0

## Why

The downloadable 0.6.0 JAR cannot check database-backed results or search for crash windows. Both features are
already merged and should be available without building from source.

## What Changes

- Set the project and CLI versions to 0.7.0, update references in the guide, README, example, and issue templates,
  and turn the unreleased changelog entries into 0.7.0 release notes.
- Ship `streamjack-consumer-cli.jar`, `streamjack-kafka-all.jar`, and `sample.yaml` as before.
- Describe what `explore` does and its limits. SmallRye #3655 was a known bug rediscovered in an experiment, not a
  new finding by the release. Outage simulation is not included.

No behavior or contract changes. No CI changes or additional experiments.

## Release Gates

Require the full Linux build and Windows portability check to pass on the release commit. Keep the macOS job
unchanged: a cancellation confirmed to be due to runner unavailability does not block this release, but a test
failure on macOS still does. Review the release-only diff before opening the PR and wait for the maintainer to merge.
Build and smoke-test the packaged artifacts, then show the release notes and assets to the maintainer before publishing.
