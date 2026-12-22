# Outbox crash trials

## Settings

- startedUtc: `2026-12-06T06:54:33.990786600Z`
- testRevision: `e2e68e3833b262a19f0191151d93843fa8ec0daa`
- host: `Windows 11 10.0 amd64`
- java: `21.0.13+9-LTS (Eclipse Adoptium)`
- maven: `3.9.11`
- kafkaClient: `4.2.1`
- postgresqlJdbc: `42.7.13`
- testcontainers: `2.0.5`
- acks: `all`
- enable.idempotence: `true`
- partitions: `1`
- replicationFactor: `1`
- cleanup.policy: `delete`
- retention.ms: `-1`
- checkpointEvidenceRecoveryTimeoutSeconds: `90`
- killTimeoutSeconds: `30`
- trialsPerCase: `10`
- dockerServer: `29.5.2`
- dockerServerOs: `linux`
- kafkaImage: `Image[tag=apache/kafka:4.2.1, imageId=sha256:9916d60eca5d599550e2c320230808fda342124ba550bb4ac4ea8591803262a0, repositoryDigests=[apache/kafka@sha256:9916d60eca5d599550e2c320230808fda342124ba550bb4ac4ea8591803262a0]]`
- postgresImage: `Image[tag=postgres:17.11-alpine, imageId=sha256:e5d2edd28b1f8d40a0a6c0c9cdc545b19b56a0d5d88f94bc11a97d970d4700d0, repositoryDigests=[postgres@sha256:e5d2edd28b1f8d40a0a6c0c9cdc545b19b56a0d5d88f94bc11a97d970d4700d0]]`

## Verdicts

- A: PASS 0, FAIL 0, INCONCLUSIVE 0
- B: PASS 0, FAIL 0, INCONCLUSIVE 0
- C: PASS 0, FAIL 0, INCONCLUSIVE 0
- D: PASS 0, FAIL 0, INCONCLUSIVE 0
- E: PASS 0, FAIL 0, INCONCLUSIVE 0

Tuples: (business row, outbox state, number of Kafka records).
Offsets, acknowledgements and process evidence: [report.json](report.json).

| Case | Trial | At pause | After kill | After relay | Verdict |
|---|---|---|---|---|---|
