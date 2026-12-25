# OLake Go: what we check

Written on 2026-12-25, after the [two runs without a kill](../../data/olake-go-without-kill.json) and before
the first kill. Configuration attempt 1 of 3 worked. [Earlier setup stops](../../data/olake-go-setup.md)
were before OLake started. Both baselines had 40 correct rows and covered all 40 offsets. The proxied run
made two advancing commit requests, one on each partition, each at offset 20.

- **Version:** v1.3.2, commit `7882aa1633bb74c8d4a21062da4e9e503099d86b`. The Kafka CLI and Iceberg writer
  are unchanged. The [Dockerfile](Dockerfile) builds both from that commit.
- **Services:** PostgreSQL 17.12 for the Iceberg JDBC catalog and MinIO for the `warehouse` bucket. They stay up
  when the OLake container is killed. OLake is limited to 3 GiB; each of those two services is limited to 512 MiB.
- **Configuration:** [`OLakeGo.java`](/studies/outside-apps/src/test/java/io/github/mostavassoli/streamjack/outside/OLakeGo.java)
  supplies `consumer_group_id`, plaintext Kafka, one reader per partition, and a topic filter for this run.
  The selected stream is append-only, without normalization, and the destination is `olake_iceberg.records`.
  The Java writer uses the upstream JDBC and MinIO settings with addresses and synthetic credentials for this run.
  No commit, batch or retry settings are changed. Telemetry is off.
- **Records:** 40 JSON records (`m1` through `m40`, each with a matching marker and Kafka key), preloaded
  round-robin on two partitions of one topic. The [launcher](sync.sh) discovers the topic before the first sync
  and reuses the same catalog and, if present, state file on restart.
- **Right result:** one Iceberg row per input, with the expected id, marker, Kafka key, partition and offset.
  The read-only PostgreSQL query selects `metadata_location` for `olake_iceberg.records` from `iceberg_tables`.
  [The reader](read.py) uses PyIceberg 0.12.0 and PyArrow 27.0.0 to scan the current snapshot at that location.
  It does not scan Parquet files that are not in the snapshot.
- **Lost:** Kafka covered the record, the sync exited cleanly and the record is missing from the readable snapshot.
  A timed-out job, unreadable snapshot or row that cannot be matched to the input is reported separately, not as
  a loss.
- **Also a problem to repeat:** two stored rows for the same Kafka partition and offset, not just two messages
  with the same business key. OLake advertises
  [exactly-once delivery](https://github.com/datazip-inc/olake-go/blob/7882aa1633bb74c8d4a21062da4e9e503099d86b/README.md#key-features),
  and the [Kafka driver](https://github.com/datazip-inc/olake-go/blob/7882aa1633bb74c8d4a21062da4e9e503099d86b/drivers/kafka/internal/cdc.go#L84-L101)
  restores offsets from the destination before reading again. A repeated row is a candidate for investigation,
  not a finding without the registered repeats and a code explanation.
- **Waiting:** four minutes for the initial sync and a new four-minute window after a kill, within which at most
  four sync starts are allowed. A short run can restore offsets from Iceberg and exit without processing rows.
  We do not wait for a group owner that already left. After a successful exit and offset coverage, wait two
  seconds and then read the table. The writer is part of the exited container and cannot retry after exit.
- **Kill points:** both sides of the first five advancing commit requests (or all that exist if fewer), chosen
  from the run without a kill through the proxy.
