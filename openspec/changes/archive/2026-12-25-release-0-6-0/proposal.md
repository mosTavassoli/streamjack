# Proposal: Release 0.6.0

> Status: requested by the maintainer on 2026-12-24.

## Why

`--disposable-kafka` is on `main` but not in a release. People who download 0.5.0 still have to start Kafka and create
topics before they can test their app.

## What Changes

- Version 0.6.0 everywhere, and a changelog entry made from the unreleased notes.
- The guide and the README no longer say that the flag needs a build from a checkout.
- `sample.yaml` is part of the release and works next to the downloaded JAR. Before, it needed the source code.

No code changes, except for the version number.

## Checks before the release

- The full build passes on this version, locally and in CI.
- The released `streamjack-consumer-cli.jar`, **downloaded from GitHub**, runs the bundled sample with
  `--disposable-kafka` in an empty folder.

## Out of Scope

- The experiment that kills outside apps. It is not finished.
- Apps that write to a database or call a web service.
