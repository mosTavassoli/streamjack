# Consumer mode walking skeleton

Internal, unpublished prototype for [ADR-0005](../docs/adr/0005-black-box-consumer-mode.md). It validates the
[versioned configuration](../docs/test-your-consumer.md) but still uses the fixed smoke-test lifecycle.
The integration test provisions disposable Kafka, generates a trusted YAML file with the child JVM's argv,
and runs the bundled plain Kafka consumer.

```text
mvn -pl streamjack-consumer -am test
mvn -pl streamjack-consumer -am verify
```

The second command requires Docker and saves `history.json` and `summary.json` under
`streamjack-consumer/target/consumer-demo/`.
The fixed demo waits for the commit past both inputs, then kills the child and verifies a new owner after
restart. This is a smoke test, not a timed crash experiment. `ok` has one output and `fail` has one DLQ
append; both pass the destination check. Neither establishes when the handler completed. The runner's
45-second assignment wait allows for the sample's six-second session timeout and reassignment.
