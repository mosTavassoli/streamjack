# Killing Jitsu during a database outage

**Question:** can Streamjack catch a known data loss, by killing the app during a database outage, with only its CLI and a YAML
file?

**Answer:** yes, in 3 of 3 runs. This is a bug that we already knew, not a new discovery. We found it earlier with test code
written for that experiment, and reported it as [Jitsu #1737](https://github.com/jitsucom/jitsu/issues/1737).

The app is the Jitsu Bulker, version `2.15.0-beta.159`, from its official Docker image and unchanged. It reads events from
Kafka and stores them in PostgreSQL. The [plan](../../openspec/changes/archive/2026-12-28-simulate-outages/proposal.md) was written before the
runs.

## Results

| Test | Runs | Result |
|---|---|---|
| Outage at `event-25`, kill 8 seconds later ([file](outage.yaml)) | 3 | `event-25` was a `POSSIBLE LOSS` in every run. The other 39 records were stored once. |
| No outage, 40 records, kill 8 seconds after the last one ([file](no-outage.yaml)) | 1 | `CLEAN` |
| No outage, 1,000 records, kill 0.5 seconds after the last one ([file](no-outage-busy.yaml)) | 3 | No record was lost. 162, 147 and 133 records were stored twice. |

- **How the record was lost:** just before the kill, the committed offset was 25, so Kafka counted `event-25` as done. Its
  write never reached the database. This fits an app that continues after the committed offset when it is restarted.
- **It was not waiting to be tried again.** Jitsu puts failed records into a retry topic. The files name it as `dlq`, so a
  record there would have been seen. It was empty after each outage run.
- **The repeats without an outage are normal.** Their number is exactly the number of records after the last commit seen
  before the kill. This fits an app that reads uncommitted records again. This is why the CLI says `NOT CLEAN` there.

## Limits

- One Windows computer with Docker Desktop, on 2026-12-28. The three outage runs and the run with 40 records are repeats: we ran
  them first on 2026-12-27, with the same results, and again after a review had changed Streamjack's code for the outage.
- We did not run an outage without a kill. So these runs do not show that the loss needs both.
- In the run with 40 records and no outage, Jitsu had probably finished before the kill. So we added the runs with 1,000
  records. There, its last records were not committed yet. All of them ended up stored twice, so they were probably stored
  before the kill. We have no run without an outage that shows a kill in the middle of a write.
- We also tried to kill it directly after the last of 1,000 records, 3 times. These runs were `NOT VERIFIED`, because
  Streamjack could not check the group in Kafka before the kill. They do not count, and their data is not kept here.
- The [data](data/) has the summary of every counted run. The histories of the runs with 1,000 records are left out because of
  their size.

## Run it

You need Java 21, Maven 3.9+, and Docker Desktop, because the Bulker reaches Streamjack through `host.docker.internal`. On
plain Linux these files do not work as they are. Ports 9092, 15432 and 15433 must be free. From the repository root:

```text
mvn -q -pl :streamjack-consumer -am -DskipTests package
docker compose -f studies/jitsu-outage/compose.yaml --profile "*" down --volumes
docker compose -f studies/jitsu-outage/compose.yaml up --detach --wait kafka postgres
docker compose -f studies/jitsu-outage/compose.yaml create bulker bulker-direct
docker compose -f studies/jitsu-outage/compose.yaml run --rm topics
java -jar streamjack-consumer/target/streamjack-consumer-cli.jar run studies/jitsu-outage/outage.yaml jitsu-run-1
```

For the next run, or another file, start again at the `down` command, so that Kafka and the database are new. Use a new
output folder too. Run `down` once more at the end.
