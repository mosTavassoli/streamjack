# Outbox crash trials

## Settings

- startedUtc: `2026-12-06T07:17:27.128823900Z`
- testRevision: `78e6ce1317276ef313cc2e503bf18c2a4325986d`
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

- A: PASS 10, FAIL 0, INCONCLUSIVE 0
- B: PASS 10, FAIL 0, INCONCLUSIVE 0
- C: PASS 10, FAIL 0, INCONCLUSIVE 0
- D: PASS 10, FAIL 0, INCONCLUSIVE 0
- E: PASS 10, FAIL 0, INCONCLUSIVE 0

Tuples: (business row, outbox state, number of Kafka records).
Offsets, acknowledgements and process evidence: [report.json](report.json).

| Case | Trial | At pause | After kill | After relay | Verdict |
|---|---|---|---|---|---|
| A | 1 | {A-01-01=(yes, absent, 0)} | {A-01-01=(yes, absent, 0)} | — | PASS |
| A | 2 | {A-02-01=(yes, absent, 0)} | {A-02-01=(yes, absent, 0)} | — | PASS |
| A | 3 | {A-03-01=(yes, absent, 0)} | {A-03-01=(yes, absent, 0)} | — | PASS |
| A | 4 | {A-04-01=(yes, absent, 0)} | {A-04-01=(yes, absent, 0)} | — | PASS |
| A | 5 | {A-05-01=(yes, absent, 0)} | {A-05-01=(yes, absent, 0)} | — | PASS |
| A | 6 | {A-06-01=(yes, absent, 0)} | {A-06-01=(yes, absent, 0)} | — | PASS |
| A | 7 | {A-07-01=(yes, absent, 0)} | {A-07-01=(yes, absent, 0)} | — | PASS |
| A | 8 | {A-08-01=(yes, absent, 0)} | {A-08-01=(yes, absent, 0)} | — | PASS |
| A | 9 | {A-09-01=(yes, absent, 0)} | {A-09-01=(yes, absent, 0)} | — | PASS |
| A | 10 | {A-10-01=(yes, absent, 0)} | {A-10-01=(yes, absent, 0)} | — | PASS |
| B | 1 | {B-01-01=(no, absent, 1)} | {B-01-01=(no, absent, 1)} | — | PASS |
| B | 2 | {B-02-01=(no, absent, 1)} | {B-02-01=(no, absent, 1)} | — | PASS |
| B | 3 | {B-03-01=(no, absent, 1)} | {B-03-01=(no, absent, 1)} | — | PASS |
| B | 4 | {B-04-01=(no, absent, 1)} | {B-04-01=(no, absent, 1)} | — | PASS |
| B | 5 | {B-05-01=(no, absent, 1)} | {B-05-01=(no, absent, 1)} | — | PASS |
| B | 6 | {B-06-01=(no, absent, 1)} | {B-06-01=(no, absent, 1)} | — | PASS |
| B | 7 | {B-07-01=(no, absent, 1)} | {B-07-01=(no, absent, 1)} | — | PASS |
| B | 8 | {B-08-01=(no, absent, 1)} | {B-08-01=(no, absent, 1)} | — | PASS |
| B | 9 | {B-09-01=(no, absent, 1)} | {B-09-01=(no, absent, 1)} | — | PASS |
| B | 10 | {B-10-01=(no, absent, 1)} | {B-10-01=(no, absent, 1)} | — | PASS |
| C | 1 | {C-01-01=(yes, unsent, 0)} | {C-01-01=(yes, unsent, 0)} | {C-01-01=(yes, sent, 1)} | PASS |
| C | 2 | {C-02-01=(yes, unsent, 0)} | {C-02-01=(yes, unsent, 0)} | {C-02-01=(yes, sent, 1)} | PASS |
| C | 3 | {C-03-01=(yes, unsent, 0)} | {C-03-01=(yes, unsent, 0)} | {C-03-01=(yes, sent, 1)} | PASS |
| C | 4 | {C-04-01=(yes, unsent, 0)} | {C-04-01=(yes, unsent, 0)} | {C-04-01=(yes, sent, 1)} | PASS |
| C | 5 | {C-05-01=(yes, unsent, 0)} | {C-05-01=(yes, unsent, 0)} | {C-05-01=(yes, sent, 1)} | PASS |
| C | 6 | {C-06-01=(yes, unsent, 0)} | {C-06-01=(yes, unsent, 0)} | {C-06-01=(yes, sent, 1)} | PASS |
| C | 7 | {C-07-01=(yes, unsent, 0)} | {C-07-01=(yes, unsent, 0)} | {C-07-01=(yes, sent, 1)} | PASS |
| C | 8 | {C-08-01=(yes, unsent, 0)} | {C-08-01=(yes, unsent, 0)} | {C-08-01=(yes, sent, 1)} | PASS |
| C | 9 | {C-09-01=(yes, unsent, 0)} | {C-09-01=(yes, unsent, 0)} | {C-09-01=(yes, sent, 1)} | PASS |
| C | 10 | {C-10-01=(yes, unsent, 0)} | {C-10-01=(yes, unsent, 0)} | {C-10-01=(yes, sent, 1)} | PASS |
| D | 1 | {D-01-01=(yes, unsent, 1), D-01-02=(yes, unsent, 0)} | {D-01-01=(yes, unsent, 1), D-01-02=(yes, unsent, 0)} | {D-01-01=(yes, sent, 2), D-01-02=(yes, sent, 1)} | PASS |
| D | 2 | {D-02-01=(yes, unsent, 1), D-02-02=(yes, unsent, 0)} | {D-02-01=(yes, unsent, 1), D-02-02=(yes, unsent, 0)} | {D-02-01=(yes, sent, 2), D-02-02=(yes, sent, 1)} | PASS |
| D | 3 | {D-03-01=(yes, unsent, 1), D-03-02=(yes, unsent, 0)} | {D-03-01=(yes, unsent, 1), D-03-02=(yes, unsent, 0)} | {D-03-01=(yes, sent, 2), D-03-02=(yes, sent, 1)} | PASS |
| D | 4 | {D-04-01=(yes, unsent, 1), D-04-02=(yes, unsent, 0)} | {D-04-01=(yes, unsent, 1), D-04-02=(yes, unsent, 0)} | {D-04-01=(yes, sent, 2), D-04-02=(yes, sent, 1)} | PASS |
| D | 5 | {D-05-01=(yes, unsent, 1), D-05-02=(yes, unsent, 0)} | {D-05-01=(yes, unsent, 1), D-05-02=(yes, unsent, 0)} | {D-05-01=(yes, sent, 2), D-05-02=(yes, sent, 1)} | PASS |
| D | 6 | {D-06-01=(yes, unsent, 1), D-06-02=(yes, unsent, 0)} | {D-06-01=(yes, unsent, 1), D-06-02=(yes, unsent, 0)} | {D-06-01=(yes, sent, 2), D-06-02=(yes, sent, 1)} | PASS |
| D | 7 | {D-07-01=(yes, unsent, 1), D-07-02=(yes, unsent, 0)} | {D-07-01=(yes, unsent, 1), D-07-02=(yes, unsent, 0)} | {D-07-01=(yes, sent, 2), D-07-02=(yes, sent, 1)} | PASS |
| D | 8 | {D-08-01=(yes, unsent, 1), D-08-02=(yes, unsent, 0)} | {D-08-01=(yes, unsent, 1), D-08-02=(yes, unsent, 0)} | {D-08-01=(yes, sent, 2), D-08-02=(yes, sent, 1)} | PASS |
| D | 9 | {D-09-01=(yes, unsent, 1), D-09-02=(yes, unsent, 0)} | {D-09-01=(yes, unsent, 1), D-09-02=(yes, unsent, 0)} | {D-09-01=(yes, sent, 2), D-09-02=(yes, sent, 1)} | PASS |
| D | 10 | {D-10-01=(yes, unsent, 1), D-10-02=(yes, unsent, 0)} | {D-10-01=(yes, unsent, 1), D-10-02=(yes, unsent, 0)} | {D-10-01=(yes, sent, 2), D-10-02=(yes, sent, 1)} | PASS |
| E | 1 | {E-01-01=(no, absent, 0)} | {E-01-01=(no, absent, 0)} | {E-01-01=(no, absent, 0)} | PASS |
| E | 2 | {E-02-01=(no, absent, 0)} | {E-02-01=(no, absent, 0)} | {E-02-01=(no, absent, 0)} | PASS |
| E | 3 | {E-03-01=(no, absent, 0)} | {E-03-01=(no, absent, 0)} | {E-03-01=(no, absent, 0)} | PASS |
| E | 4 | {E-04-01=(no, absent, 0)} | {E-04-01=(no, absent, 0)} | {E-04-01=(no, absent, 0)} | PASS |
| E | 5 | {E-05-01=(no, absent, 0)} | {E-05-01=(no, absent, 0)} | {E-05-01=(no, absent, 0)} | PASS |
| E | 6 | {E-06-01=(no, absent, 0)} | {E-06-01=(no, absent, 0)} | {E-06-01=(no, absent, 0)} | PASS |
| E | 7 | {E-07-01=(no, absent, 0)} | {E-07-01=(no, absent, 0)} | {E-07-01=(no, absent, 0)} | PASS |
| E | 8 | {E-08-01=(no, absent, 0)} | {E-08-01=(no, absent, 0)} | {E-08-01=(no, absent, 0)} | PASS |
| E | 9 | {E-09-01=(no, absent, 0)} | {E-09-01=(no, absent, 0)} | {E-09-01=(no, absent, 0)} | PASS |
| E | 10 | {E-10-01=(no, absent, 0)} | {E-10-01=(no, absent, 0)} | {E-10-01=(no, absent, 0)} | PASS |
