# Black-box consumer CLI

[Build and run the sample](../docs/test-your-consumer.md), or run the integration tests below.

```text
mvn -pl streamjack-consumer -am test
mvn -pl streamjack-consumer -am verify
```

The second command requires Docker and saves `history.json` and `summary.json` under
`streamjack-consumer/target/consumer-demo/{force,command}/`.
The tests exercise a native force stop and a Java stop command, and require a new group owner after restart.
When the Docker CLI is on PATH, a third case runs the bundled jar in a pinned Java 21 image using `docker run`
and `docker stop` argv; no image build is needed.
The evidence tests cover read-only preflight, older records outside the baseline, a missing destination,
a duplicate after restart, and a read-committed drain blocked by an open transaction.
`ok` has one output and `fail` has one DLQ append; both pass the destination check. Neither establishes when
the handler completed. The runner's 45-second assignment wait allows for the sample's six-second session timeout.
