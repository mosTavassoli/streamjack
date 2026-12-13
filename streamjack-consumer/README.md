# Consumer mode walking skeleton

Internal, unpublished step 1 of [ADR-0005](../docs/adr/0005-black-box-consumer-mode.md). It is not the public
`ConsumerTest` CLI or schema. The integration test provisions disposable Kafka, generates a trusted YAML file
with the child JVM's argv, and runs the bundled plain Kafka consumer.

```text
mvn -pl streamjack-consumer -am test
mvn -pl streamjack-consumer -am verify
```

The second command requires Docker and saves `streamjack-consumer/target/consumer-demo/history.json`.
The fixed demo waits for the commit past both inputs, then kills the child and verifies a new owner after
restart. This is a smoke test, not a timed crash experiment. `ok` has one output and `fail` has one DLQ
append; both pass the destination check. Neither establishes when the handler completed. The runner's
45-second assignment wait allows for the sample's six-second session timeout and reassignment.
