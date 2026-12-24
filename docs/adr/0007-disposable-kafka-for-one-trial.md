# ADR-0007: Disposable Kafka for one trial

- **Status:** accepted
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
- Do not create topics on a broker the runner did not start. `spec.bootstrap` must be `127.0.0.1:<port>`, not
  `localhost`, which the app may resolve to IPv6 and so to a different broker. The port must be
  free, and the broker that answers must report the random cluster ID given to the container.
- Publish and advertise the port on `127.0.0.1` only. Keep the controller listener inside the container.
  Require Docker Engine 28.3.3. Versions before 28.0 can expose loopback-published ports to the local network, and
  28.2.0 to 28.3.2 can after a firewalld reload
  ([CVE-2025-54388](https://github.com/moby/moby/security/advisories/GHSA-x4rx-4gw3-53p4)).
- Create the container first, then start it, and remove it by the ID Docker returned. Remove it after the trial, after
  a failed start, and on Ctrl+C. If removal cannot be confirmed, print the command that removes it and keep the trial's
  result.
- Keep it a flag, not a config field. The `ConsumerTest` contract does not change.

## Consequences

- An app in its own container cannot use this mode, because `127.0.0.1` there is not the host. Use your own Kafka.
- The cluster ID is checked once, before topics are created. The container holds the port while it runs. If it died
  and another Kafka took the same port during the trial, later writes could reach that broker. We accept this: it needs
  both events within one trial, and the tool is only for disposable environments.
- The broker has no authentication. Other containers on Docker's default bridge can reach it. Trials use
  synthetic data only.
- Switching the active Docker context during a trial can leave the container behind on the first one.
- Topics get broker defaults. A trial that needs topic settings, such as a small `max.message.bytes` on the DLQ, still
  needs your own Kafka.
- The app may create other topics, such as retry topics. They disappear with the container.
- Killing the runner itself with force leaves the container behind.
- Starting a broker adds time to every trial.
