# Svix Bridge: what we check

Written on 2026-12-24, after two runs without a kill and before the first kill.

- **Version:** release v2.11.2, commit `d9ec0e7861fbc98ec8b883303aca278635cd576c`, unchanged. This is configuration
  attempt 1 of 3, and it worked. (An earlier start failed because of a mistake in our own test code, before the bridge
  was started.)
- **What runs:** the bridge reads Kafka and creates a webhook message through the API of a Svix server. The server is the
  official image v1.105.0, with PostgreSQL. Only the bridge is killed.
- **Configuration:** [`bridge.yaml`](bridge.yaml). `kafka_auto_offset_reset` is `earliest`, because the default skips
  records that arrived before the first commit. The server keeps its default cache, which it needs to recognize repeated
  requests.
- **Records:** 300 messages with their own id, sent quickly over 2 partitions, so that the bridge is busy when it is
  killed.
- **Right result:** the server's database holds every message exactly once.
- **Lost:** the bridge committed the record, but the server has no message for it.
- **Also a problem:** a message that is stored twice. The bridge sends a key with each request that is
  [meant to prevent this after a crash](https://github.com/svix/svix-webhooks/blob/v2.11.2/bridge/svix-bridge-plugin-kafka/src/input.rs#L134-L144).
- **Known before the kills:** from reading the code, the server stores a message first and remembers the key after that.
  A connection that breaks in between could lead to a double message. We have not seen this happen.
- **Waiting:** it commits after every record. We wait until nothing changed for 10 seconds, and at least 60 seconds for a
  missing message.
- **Kill points:** both sides of the first five commits, chosen by the test in its own run without a kill.

## The one correction, after the first try

In the first try only 3 of 10 kill runs counted ([data](../../data/svix-bridge-first-try.json)). Two mistakes in our own test:

1. **Commits on their way.** The bridge sends a commit after each record without waiting for the answer. When we stopped
   one commit, up to 17 later ones were already on their way, so Kafka stored a later offset. The proxy now lets one
   commit through at a time, for all apps. The sample apps must still give the known answers with this.
2. **Waiting too short.** In two runs the bridge got error 500 for the same message again and again, and we stopped after
   60 seconds. The server's code explains it: a request that breaks off leaves a mark for its key. The mark should end
   after 5 seconds, but
   [`set_raw_if_not_exists`](https://github.com/svix/svix-webhooks/blob/v2.11.2/server/svix-server/src/core/cache/memory.rs#L82-L94)
   does not look at the time, so only the cleanup every 5 minutes removes it. We now wait 400 seconds.

A partition that stands still for up to 5 minutes is not a lost record or a wrong final result, so by our rules it does
not count as a finding. We report it separately. What is right, lost or wrong did not change.
