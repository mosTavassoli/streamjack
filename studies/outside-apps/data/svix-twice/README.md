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

These files show when the two copies were stored. They do not show what happened inside the server.
