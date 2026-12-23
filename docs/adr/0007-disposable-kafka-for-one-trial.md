# ADR-0007: Disposable Kafka for one trial

- **Status:** proposed
- **Date:** 2026-12-23

## Context

Each trial needs an empty input topic and an unused group. [ADR-0005](0005-black-box-consumer-mode.md) left that setup
to the user: start Kafka, create three topics, and use new names in both the YAML file and the app for every repeat.
That is most of the quickstart, and it stands in the way of running many trials with different stop times.

## Decision

- Add an opt-in `--disposable-kafka` flag to `run`. Without it nothing changes: the runner never creates topics.
- Start a new pinned `apache/kafka` container for every trial, on the port in `spec.bootstrap`. Topic and group names
  stay the same between trials, so neither the app nor the YAML file has to change.
- Use the Docker CLI. This adds no dependency to the published JAR.
- Never create topics on a broker the runner did not start. `spec.bootstrap` must be one loopback address, the port
  must be free, and the broker that answers must report the random cluster ID given to the container.
- Publish the port on `127.0.0.1` only.
- Remove the container after the trial, after a failed start, and on Ctrl+C. If removal fails, print the command that
  removes it and keep the trial's result.
- Keep it a flag, not a config field. The `ConsumerTest` contract does not change.

## Consequences

- An app in its own container cannot use this mode, because `localhost` there is not the host. Use your own Kafka.
- Topics get broker defaults. A trial that needs topic settings, such as a small `max.message.bytes` on the DLQ, still
  needs your own Kafka.
- The app may create other topics, such as retry topics. They disappear with the container.
- Killing the runner itself with force leaves the container behind.
- Starting a broker adds time to every trial.
