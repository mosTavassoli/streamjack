# Proposal: A short example that finds lost orders in PostgreSQL

> Status: approved by the maintainer on 2027-01-01, before implementation.

## Why

Many Kafka apps write to a database. Our only ready example writes to Kafka, and it ends with `CLEAN`. So a new person never
sees streamjack find something, and has to build the database part from the guide.

## What the User Does

They need Java 21, Docker, the JAR, and one new file, `orders-postgres.yaml`. No build and no Kafka setup.

1. Start a disposable database with one `docker run` command.
2. Run the test. The example app tells Kafka "done" **before** it stores the orders. The kill hits it in between:

   ```text
   java -jar streamjack-consumer-cli.jar run orders-postgres.yaml orders-1 --disposable-kafka
   ```

   Several orders are a `POSSIBLE LOSS`.
3. Change one word in the file, `commit-first` to `store-first`, and run it again. Now the result is `CLEAN`.
4. Replace the start command, the query and the records with those of their own app. Comments in the file say where.

## What Changes

- **`streamjack-consumer/examples/orders-postgres.yaml`:** the test, with a comment at each line that the user must change. It
  creates its own table with `spec.reset.command`.
- **A small example app inside the JAR,** like the one of the first quickstart. It has the two modes above.
- **The PostgreSQL driver inside the JAR,** because the example app needs it. The JAR has 23 MB today, and the driver adds
  about 1 MB. Streamjack itself does not use it: it still reads results only with the user's command.
- **README and guide:** a short section with the steps above. The README says clearly that this app is broken on purpose.
- **The release** gets one more file.

## Is It Good Enough?

- An automatic test runs exactly the shipped file with the packaged JAR: `commit-first` must report at least one possible loss,
  and `store-first` must be `CLEAN`.
- Before the release, we follow the written steps in an empty folder, 3 times each, and note how long they take. If a run gives
  another result, the example is not ready.

## Out of Scope

- `explore`. For this app `run` is faster and easier to understand. The guide links to `explore` as the next step.
- Apps in containers, other databases, a YAML generator, and an example for the new outage setting.

## Impact

- New files, one more dependency in the CLI JAR, README, guide, changelog, `docs/releasing.md`, and the list of release files in
  `tools/ci-route`.
- The YAML format and all results stay the same.
- Until the next release, the new file cannot be downloaded from "latest". So the README part gets its download link with the
  release.
