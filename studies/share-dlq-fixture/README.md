# Kafka 4.4 share-group DLQ provisioning

See the [registered study plan](share-dlq-study-plan.md). From the repository root with Java 21 and
Maven, use `mvn -Pall -pl :share-dlq-fixture test` for the offline size check and
`mvn -Pall -pl :share-dlq-fixture verify` for the provisioning test (requires Docker with Linux containers).

The test starts two disposable, digest-pinned KRaft brokers, one per cluster-level DLQ auto-create setting.
It provisions each arm once and writes one `streamjack.dev/share-dlq-settings/v1alpha1` JSON file per arm in
`target/share-dlq-fixture/` under this module. The snapshot captures the requested image and actual platform,
client version, finalized and supported features, allowlisted broker/cluster/group settings with Admin
config sources, and the source and DLQ topic IDs, placement and settings (or an explicit absent destination).
Planned client values are not Admin observations. The test does not send any records or run any of the
24 measured trials.

The fixture does not inherit the reactor BOM or reuse `consumer-testkit`, which resolves Kafka clients
4.2.1 through that BOM and has no broker provisioning helpers. This module pins clients 4.4.0 directly,
has no reactor dependencies and is not published. Bump its standalone project version with the reactor's.
