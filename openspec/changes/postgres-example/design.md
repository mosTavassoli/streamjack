# Design

## The example app

`OrdersApp` is one class next to `SampleConsumer`, with the arguments mode, Kafka address, topic, group, and JDBC URL. It stores
each order ID in the table `orders` in a dedicated `streamjack_orders_demo` database. In `commit-first` mode the
app pauses for ten seconds after marking a batch done, before starting its writes. This gives even a one-record
batch a long crash window. Each write in either mode pauses for half a second.

| Mode | Order of steps | Killed in between |
|---|---|---|
| `commit-first` | Reads several orders, commits all, then stores one after the other | The orders not stored yet are gone |
| `store-first` | Stores one order, then commits it. An order that is already there is skipped | The order is read again, and nothing is lost or there twice |

## The test file

- 10 orders and a kill 4 seconds after the last one, when some orders are committed but not stored. Give the app 30 seconds
  for recovery after reassignment. The exact number of lost orders can differ, so no text promises one.
- The database listens only on `127.0.0.1`, on port 5433, so that it does not collide with a PostgreSQL on the usual port. The
  password is made up.
- The reset command drops and creates the table. It uses the container's local socket and the dedicated demo database,
  not PostgreSQL's default database. A container that only happens to have the demo's name cannot match both by default.

## Risks

- On a very slow computer the kill could miss the moment. Repeat with a fresh output folder if the run is `NOT VERIFIED`.
- If the user starts the test before the database is ready, the reset fails and the trial is rejected. The steps say to run it
  again.
- Someone could copy the broken mode. The app, the file and the README say that it is wrong on purpose.
