# Design: Disposable Kafka for one trial

[ADR-0007](/docs/adr/0007-disposable-kafka-for-one-trial.md) holds the decision and the accepted risks. This page
records how it works and what we learned while building it.

## Flow

1. Check that `spec.bootstrap` is `127.0.0.1:<port>`, the port is free, and the Docker version is supported.
2. Download the pinned Kafka image if it is missing.
3. Create the container, keep the ID Docker returns, then start it.
4. Check that the broker reports the random cluster ID given to the container. Only then create the topics.
5. Wait until the broker can answer a lookup of the trial's group.
6. Run the trial, then remove the container by its ID.

## Decisions

| Decision | Why |
|---|---|
| New container per trial, same names | Neither the app nor the YAML file has to change between trials |
| Docker CLI instead of a library | No new dependency in the published JAR |
| Wait for the group lookup | On a new broker it took 3.5 to 5.6 s in six local runs, and the preflight allows 5 s. An early test run failed this way |
| Only `127.0.0.1`, not `localhost` | An app that tries IPv6 first could reach a different broker than the runner |
| Create, then start | A create that is cut short can only leave a stopped container |
| Docker Engine 28.3.3 or later | Versions before 28.0 can expose loopback ports to the local network. 28.2.0 to 28.3.2 can after a firewalld reload (CVE-2025-54388) |

## Review

GPT-6.2 Sol reviewed the code in four rounds and approved commit `05e1d72`. It read the code but did not run it. Its
findings led to the last three decisions above, to safer cleanup, and to more tests.

## Risks and gaps

- If the container dies and another Kafka takes the same port during a trial, later writes could reach that broker.
- Other containers on Docker's default network can reach the broker, which has no password.
- Force-killing the runner, or switching the Docker context during a trial, can leave the container behind.
- An image download can continue after the runner is stopped.
- No automated test covers a real Ctrl+C, or Docker answering late while it creates the container.
