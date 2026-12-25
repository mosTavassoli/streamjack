# Proposal: Check results in a database

> Status: approved on 2026-12-25, before any code was written.

## Why

The released tool can only see results in Kafka topics or calls to its fake HTTP service. Many apps write to a database.

Our own list shows it. Of the five apps we tested and the three we picked next, only one writes its result to Kafka
(Redpanda Connect). Five write to a database, a search index or a data lake themselves: go-zero-looklook, OLake, Jitsu,
go-stash and clickhouse_sinker. The other two, Telegraf and Svix Bridge, call an HTTP service. Eight apps that we chose
are no market study, and no user has asked for this yet. The maintainer decided on 2026-12-25 to plan it anyway.

## What Changes

One new optional setting, a command that lists the results:

```yaml
spec:
  topics: {input: orders-in}
  results:
    command: ["docker", "exec", "orders-db", "psql", "-U", "app", "-Atc", "SELECT order_id FROM orders"]
```

- The command prints one line per stored result. The line is the key of the test record.
- Streamjack counts the lines for each key: one is OK, none is a possible loss, two or more is a duplicate.
- `results` takes the place of `topics.output`, and `topics.dlq` becomes optional. With a DLQ, a record may end there
  instead. (Changed while building: both an output topic and results in one trial would make "stored once" unclear.)

**Why a command and not database drivers:** it works with every database that has a command-line client, and with files
and web APIs too. Streamjack needs no drivers, no passwords and no SQL of its own.

## Safety

- The command runs on the user's computer like `commands.start` does. Same rule: only run files you trust.
- The guide says to use a read-only query and a disposable database. Streamjack cannot check either.
- The output is untrusted: limited in size and time, and never run or shown as a whole.

## Out of Scope

- Starting a database for the user, or cleaning it between runs.
- Checking that other columns are right. The query can do that, for example with a `WHERE`.
- Killing exactly at a commit, and database outages. They stay in the experiment.
- A database check together with the fake HTTP service in one run.

## Impact

- `streamjack.dev/v1alpha1` gets an optional setting. Old files keep working and give the same result.
- `summary.json` gets a count per record. Existing fields stay.
- Guide, README, `docs/design.md` and the changelog.
- This changes a contract and a verdict, so it counts as a complex change and needs the full review.
