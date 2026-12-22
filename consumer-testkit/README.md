# Consumer testkit

`consumer-testkit` is an internal, unpublished Java module for consumer failure
fixtures. It shares Kafka observations and delivery history helpers without
changing the history contract or adding Kafka to core.

| Piece | Polled DLQ fixture | Loss fuzzer | Decision |
|---|---|---|---|
| Committed offset lookup | `Trial.readCommit` | `LossExperimentIT.committedOffset` | Share the Admin lookup; callers choose the group, partition, and timeout. |
| DLQ scan | `Trial.scanDlq` | `LossExperimentIT.deadLetterKeys` | Share the bounded scan loop; keep scan setup, record filtering, and event mapping local. |
| History completion and replay | `Trial.collect`, `HistoryReplayTest` | `LossHistory.history`, `HistoryReplayTest` | Share completeness and strict replay. Keep event assembly, JSON writers, and assertions local. |
| Input publication | `Trial.produce` | `LossExperimentIT.run` | Keep local: the fixtures publish different workloads with different settings. |
| Restart assignment | `Trial.restart` polls an in-process source | `LossExperimentIT.awaitReassigned` checks Admin member IDs | Keep local: these observe different signals. |
| Process, file logs, and JSONL | In-process context, log appender, and direct events | `LossExperimentIT` launches a child and waits on files; `LossHistory` reads JSONL | Keep local: only the loss fuzzer uses these process and file helpers. |

The [black-box consumer CLI](../docs/test-your-consumer.md) uses these helpers to observe Kafka and write history.
The process controller and CLI live in `streamjack-consumer`, not in this module.
