# Telegraf: what we check

Written on 2026-12-24, after two runs without a kill and before the first kill.

- **Version:** v1.41.0, commit `15a441866befdc909843cd310cc8612504daf3c2`. The code is unchanged. We build only the four
  plugins we use, with Telegraf's own build tags. This is configuration attempt 1 of 3, and it worked.
- **Configuration:** [`telegraf.conf`](telegraf.conf). `kafka_version` is raised because the default is too old for our
  Kafka. The host name is left out of the output. Everything else that affects delivery keeps its default.
- **Records:** 32 metrics with their own id, one every 2 seconds, over 2 partitions.
- **Right result:** our HTTP receiver gets every metric, exactly as sent. It stores a request before it answers.
- **Lost:** Telegraf committed the record, but the receiver never got it.
- **Not a problem:** a metric that arrives more than once. Telegraf does not promise exactly-once.
- **What Telegraf promises:** after a crash, records that were not delivered are
  [read again](https://github.com/influxdata/telegraf/blob/v1.41.0/docs/METRICS.md#tracking-metrics). So any lost record
  would be against its documentation.
- **Waiting:** Telegraf sends every 10 seconds, and tries again at the next send. We wait until nothing changed for 15
  seconds, and at least 60 seconds for a missing record.
- **Kill points:** both sides of the first five commits, chosen by the test in its own run without a kill.
