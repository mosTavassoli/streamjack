# Redpanda Connect: what we check

Written on 2026-12-24, after two runs without a kill and before the first kill.

- **Version:** v4.124.0, commit `1cefe1395c7118bba04315746a23f82253bd0169`, unchanged. We build its community edition
  (Apache-2.0). This is configuration attempt 1 of 3, and it worked.
- **Configuration:** [`connect.yaml`](connect.yaml). It reads a topic, changes the text to capitals, and writes it to
  another topic. Everything that affects delivery keeps its default.
- **Changed from the plan:** the `redpanda` input and output instead of `kafka_franz`. The project calls `kafka_franz`
  deprecated and recommends `redpanda`.
- **Records:** 40 texts with their own key, one per second, over 2 partitions.
- **Right result:** the output topic holds every text in capitals, with its key.
- **Lost:** Redpanda Connect committed the record, but its text is not in the output topic.
- **Not a problem:** a text that appears more than once. The project promises at-least-once.
- **What it promises:** [at-least-once delivery, even through crashes](https://github.com/redpanda-data/connect/blob/v4.124.0/README.md#delivery-guarantees).
  So any lost record would be against its documentation.
- **Waiting:** it commits every 5 seconds. We wait until nothing changed for 12 seconds, and at least 60 seconds for a
  missing record.
- **Kill points:** both sides of the first five commits, chosen by the test in its own run without a kill.
