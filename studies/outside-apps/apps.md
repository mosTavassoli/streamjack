# The five apps

Chosen on 2026-12-24 by the [fixed rule](/openspec/changes/archive/2026-12-25-try-five-outside-apps/proposal.md), from documentation and
code only. **None of them had been built or run at that point.** The search result is in [`search.json`](data/search.json). The
fifth app was at rank 47, so ranks 48 to 150 were not checked.

| Rank | App | Kind | What it does with a Kafka record | Where we can read the result |
|---|---|---|---|---|
| 4 | [Telegraf](https://github.com/influxdata/telegraf) | product | Turns it into a metric and sends it on | HTTP call or a database |
| 12 | [Redpanda Connect](https://github.com/redpanda-data/connect) | product | Changes it and sends it on | Kafka topic, HTTP call or a database |
| 29 | [go-zero-looklook](https://github.com/Mikaelemmmm/go-zero-looklook) | demo | Marks a booking as paid or refunded | MySQL |
| 38 | [Svix Bridge](https://github.com/svix/svix-webhooks/tree/main/bridge) | product | Creates a webhook message | HTTP call to a Svix server that we run |
| 47 | [OLake Go](https://github.com/datazip-inc/olake-go) | product | Copies it into a data lake table, then exits | Iceberg table |

## Exact versions

The latest release of each project on the day of the choice.

| App | Release | Commit | License of the part we use |
|---|---|---|---|
| Telegraf | v1.41.0 | `15a441866befdc909843cd310cc8612504daf3c2` | MIT |
| Redpanda Connect | v4.124.0 | `1cefe1395c7118bba04315746a23f82253bd0169` | Apache-2.0. Its enterprise features have another license and are not used |
| go-zero-looklook | v1.0.7 | `fdd7dadc4f6a0ce1bed13c92255577bdd4345605` | MIT |
| Svix Bridge | v2.11.2 | `d9ec0e7861fbc98ec8b883303aca278635cd576c` | MIT |
| OLake Go | v1.3.2 | `7882aa1633bb74c8d4a21062da4e9e503099d86b` | Apache-2.0 |

## Limits of this choice

- **Three of the five move data from one place to another** (Telegraf, Redpanda Connect, OLake). We counted them as apps
  because each is a finished program that needs only configuration. Someone else could call them connectors.
- **Only go-zero-looklook contains business logic,** and it is a demo. Its release is from November 2024.
- **OLake runs once and exits.** It may make only one commit per run, which leaves few moments to test.
- **The 4 GB memory limit is an estimate** until each app is started.

## Skipped

| Rank | Project | Why |
|---|---|---|
| 1 | pathwaycom/pathway | Framework, and its license (BSL) is not open source |
| 2 | DataTalksClub/data-engineering-zoomcamp | Course, no license |
| 3 | apache/kafka | Broker |
| 5 | zhisheng17/flink-learning | Flink examples. Flink assigns partitions itself, without a consumer group |
| 6 | sogou/workflow | Library |
| 7 | debezium/debezium | Connectors |
| 8 | IBM/sarama | Library |
| 9 | AutoMQ/automq | Broker |
| 10 | ThreeDotsLabs/watermill | Library |
| 11 | risingwavelabs/risingwave | Assigns partitions itself, without a consumer group |
| 13 | segmentio/kafka-go | Library |
| 14 | HariSekhon/DevOps-Bash-tools | Scripts |
| 15 | Graylog2/graylog2-server | License (SSPL) is not open source |
| 16 | didi/KnowStreaming | Admin tool |
| 17 | dotnetcore/CAP | Library |
| 18 | flexprice/flexprice | Its Kafka event consumer is under a commercial license. Another consumer is not, but the server that runs it needs the commercial part |
| 19 | apache/flink-cdc | Framework and connectors |
| 20 | apache/camel | Framework |
| 21 | MaterializeInc/materialize | License (BSL) is not open source |
| 22 | apache/pinot | Assigns partitions itself, without a consumer group |
| 23 | obsidiandynamics/kafdrop | Admin tool |
| 24 | strimzi/strimzi-kafka-operator | Admin tool |
| 25 | opengoofy/hippo4j | Library. Its Kafka example only writes to the log, so there is no result to read |
| 26 | dpkp/kafka-python | Library |
| 27 | ag2ai/faststream | Framework |
| 28 | asyncapi/spec | Specification |
| 30 | ArroyoSystems/arroyo | Assigns partitions itself, without a consumer group |
| 31 | travisjeffery/jocko | Broker |
| 32 | memgraph/memgraph | License (BSL) is not open source |
| 33 | build-trust/ockam | Encryption and networking tools, not a consumer |
| 34 | redpanda-data/console | Admin tool |
| 35 | tchiotludo/akhq | Admin tool |
| 36 | nytimes/gizmo | Library |
| 37 | conduktor/kafka-stack-docker-compose | Configuration files for Kafka |
| 39 | PeerDB-io/peerdb | Writes to Kafka, does not consume it |
| 40 | MoRan1607/BigDataGuide | Learning material, no license |
| 41 | microsurging/surging | Framework |
| 42 | twmb/franz-go | Library |
| 43 | smartloli/EFAK | Admin tool |
| 44 | cruise-control-for-kafka/cruise-control | Admin tool |
| 45 | kafbat/kafka-ui | Admin tool |
| 46 | cosen1024/Java-Interview | Learning material |

Libraries, admin tools, brokers and learning material were mostly recognized by their description. For the others we read
the code or the license.
