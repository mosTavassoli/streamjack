# One message that Svix stored twice

A separate run on 2026-12-24, stopped as soon as a message was in the database twice. Times are UTC.

- [`database-rows.txt`](database-rows.txt): every stored message, as payload id, Svix message id and `created_at`. `m7` is
  there twice. The file holds 301 rows, 301 different Svix ids and 300 different payload ids.
- [`bridge.log`](bridge.log): the bridge's own log, with Docker's timestamps, across the kill and the restart.

`docker inspect` of the bridge container, read during the run:

| Field | Value |
|---|---|
| `State.FinishedAt` (the kill) | `2026-12-24T17:19:04.144936531Z` |
| `State.StartedAt` (the restart) | `2026-12-24T17:19:07.019810846Z` |

These files show when the two copies were stored. They do not show what happened inside the server. The second run does.

## Second run, with every step written down

The same test with `-Doutside.trace=true`. PostgreSQL logged every statement and the server logged at trace level. It
stopped when `m26` (partition 1, offset 12) was stored twice.

- [`trace-postgres.txt`](trace-postgres.txt): the seconds around the kill, the first retries and the second copy.
- [`trace-server.txt`](trace-server.txt): the second of the kill. The request for `..._1_12` starts and never finishes.
- [`trace-bridge.txt`](trace-bridge.txt): the whole log of the bridge.

PostgreSQL got `COMMIT` at 18:28:57.539 and `ROLLBACK` at 18:28:57.543, and warned that there was no transaction in
progress. `docker inspect` gave 18:28:57.544175525 as the end of the bridge and 18:29:00.135180683 as its restart.

This strongly suggests that the server dropped the request while it waited for the answer to `COMMIT`: the message was
stored, but the response never reached the idempotency cache. The logs do not show the disconnect or the cache directly.
