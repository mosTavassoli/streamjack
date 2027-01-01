# Test your own Kafka consumer

Streamjack sends records to disposable Kafka, stops and restarts your app, and checks what reached the output
or dead-letter topic (DLQ), or [your database](#check-results-in-a-database). Your app runs in a separate process or container. It needs no Streamjack library.

## What you need

- Java 21. Maven 3.9+ only if you build the jar from a checkout. To skip the build, download
  `streamjack-consumer-cli.jar` from a [release](https://github.com/mosTavassoli/streamjack/releases/latest)
  (0.7.0 or later for `explore`, database result checks, and resets).
- Docker running Linux containers, for the sample and for `--disposable-kafka` (Engine 28.3.3+). Leave local port
  `9092` free.
- Disposable Kafka only. Use synthetic data, no production brokers or real credentials. Run only config files you
  trust: they launch commands on your machine.

## Quickstart

Download `streamjack-consumer-cli.jar` and `sample.yaml` from the
[release](https://github.com/mosTavassoli/streamjack/releases/latest) into an empty folder. The sample app is inside the
jar. Run this in that folder:

```text
java -jar streamjack-consumer-cli.jar run sample.yaml sample-run --disposable-kafka
```

With the source code instead, build the jar and run the same [sample](../streamjack-consumer/examples/sample.yaml) from
`streamjack-consumer/target`:

```text
mvn -q -pl streamjack-consumer -am -DskipTests package
cd streamjack-consumer/target
java -jar streamjack-consumer-cli.jar run ../examples/sample.yaml sample-run --disposable-kafka
```
`--disposable-kafka` starts a fresh Kafka container, creates the topics, and removes the container after the
trial. The first run downloads the Kafka image.

Example output (paths abbreviated):

```text
Kafka: disposable apache/kafka:4.2.1 on 127.0.0.1:9092
Result: CLEAN. Every test record was covered by a commit and seen once, in the output topic or the DLQ.
Evidence: complete. Committed offsets, the output topic and the DLQ were all read.
Stop: initiated 6.0 s after the last test record was written.
Records:
  ok: OK. Committed and seen once, in the output topic.
  fail: OK. Committed and seen once, in the DLQ.
Technical: status=CLEAN, destination=PASS, timing=INCONCLUSIVE, evidence=COMPLETE
Output folder: ...\sample-run
App stdout and stderr: ...\sample-run\app.log
```

The folder contains `history.json` (the evidence), `summary.json` (counts, verdicts and stop timing) and
`app.log` (the app's stdout and stderr from its initial launch and, if it restarted, from its restart).
Without an output folder argument, the CLI creates a fresh `streamjack-results/<id>/` directory.
Use `java -jar streamjack-consumer-cli.jar --help` for usage.

To repeat the sample, run the same command with a new output folder.

## Kafka-to-PostgreSQL example

See what happens when an app tells Kafka it's done before it writes to PostgreSQL. This example isn't in 0.7.0.
[Build the CLI JAR](#quickstart) from source, then copy `streamjack-consumer-cli.jar` and
[`orders-postgres.yaml`](../streamjack-consumer/examples/orders-postgres.yaml) into an empty folder.

1. With ports `9092` and `5433` free, start a disposable database. If the container name is already in use, stop
   here: the YAML resets the `orders` table in the dedicated `streamjack_orders_demo` database.

   ```text
   docker run --detach --rm --name streamjack-orders-demo-db --publish 127.0.0.1:5433:5432 --env POSTGRES_PASSWORD=streamjack-demo --env POSTGRES_DB=streamjack_orders_demo --health-cmd "pg_isready -h 127.0.0.1 -U postgres -d streamjack_orders_demo" --health-interval 2s postgres:17.12-alpine
   docker inspect --format "{{.State.Health.Status}}" streamjack-orders-demo-db
   ```

2. Once the status is `healthy`, run this in the folder with the JAR and YAML. Streamjack starts and removes Kafka for you.

   ```text
   java -jar streamjack-consumer-cli.jar run orders-postgres.yaml orders-1 --disposable-kafka
   ```

   The bundled app **commits before writing on purpose** and pauses to make that gap easy to hit. Expect `POSSIBLE
   LOSS` for orders it acknowledged but hadn't stored when it was killed. The exact orders can vary; see
   `orders-1/summary.json`.

3. In `orders-postgres.yaml`, change `commit-first` to `store-first` and run again. The app now stores each order
   before committing and uses the order ID to skip repeats. Expect `CLEAN`.

   ```text
   java -jar streamjack-consumer-cli.jar run orders-postgres.yaml orders-2 --disposable-kafka
   ```

4. When done, remove the disposable database with `docker stop streamjack-orders-demo-db`.

The kill is timed. If the run says `NOT VERIFIED` on a busy machine, retry with a fresh output folder.

To test your own app, replace the start command, topic, group, records, and database query. The YAML comments show
where. Use a fresh test database and change or remove the demo reset command. See
[how database results are counted](#check-results-in-a-database), or [find kill moments with `explore`](#find-the-kill-moment-automatically).

## Find the kill moment automatically

`run` kills your app once, at the time you choose. A wrong time can miss the bug. `explore` needs no time:

```text
java -jar streamjack-consumer-cli.jar explore orders-test.yaml explore-1 --disposable-kafka
```

It uses the same config file as `run` and works in this order:

1. It runs your app twice without a kill, with and without the proxy described below. Everything must be right.
2. It notes the first five commits that move your group's offset forward. Change the number with `--commits 1` to `20`.
3. For each, it runs your app again and kills it just **before** the commit reaches Kafka, and in another trial just
   **after** Kafka accepted it. Then it restarts the app and checks every record, like `run`.
4. If a record was possibly lost or repeated, it repeats that kill three more times.

This is the bundled sample, which commits after its work:

```text
Kill moment        Counted  Possibly lost                      Repeated
before commit 1    4/4      -                                  ok (4x)
after commit 1     1/1      -                                  -
before commit 2    4/4      -                                  fail (4x)
after commit 2     1/1      -                                  -
Result: PROBLEM FOUND. 2 of 4 kill moments repeated a record, and none lost one. Most Kafka apps repeat work after a crash. It is a bug if yours must not. 4 of 4 kill moments could be tested.
```

- **Repeated** records are normal for most Kafka apps. They are a bug if your app must do its work only once.
- **Counted** is how many trials really tested that moment. The others are listed with their reason. If fewer than three in
  four kill moments count and nothing was found, the result is `NOT VERIFIED`, not `NOTHING FOUND`.
- **"Nothing found" is not a proof.** A moment without a problem is tried only once, and a loss can depend on a second more
  or less.
- **It is slow.** Every trial starts a new Kafka and waits for a restart. The sample took 6 minutes with
  `--commits 2`, and a slower app took 20 minutes.
- **With a database,** old rows would be counted again. So `spec.results` also needs `spec.reset.command`, which runs
  before every trial, for example to empty the table. **It deletes what you tell it to delete.** Use a disposable database.
  The work must be finished when the command exits.
- **How it works:** your app connects to Streamjack, which passes its traffic on to Kafka and can stop it at a commit. Use
  exactly the address from `spec.bootstrap` in your app.
- **Limits:** a classic consumer group, one partition, no encryption and no transactions. The app must be a normal
  process that Streamjack can kill at once, so `spec.stop.command` and `spec.action` do not work here, and
  `spec.schedule` is not used. The kill is not
  instant: only Kafka traffic is stopped, so your app can still finish a write to a database.

`explore.json` in the output folder has every trial. Each trial has its own folder with `app.log`, `history.json` and
`summary.json`. Exit codes: `0` nothing found, `1` problem found, `5` too little could be tested. `2` to `4` are as below.

## Test your own consumer

You need the jar, your app, and one YAML file. Configure your app with the same broker, topics (input, output,
DLQ) and classic group as the file.

Set `spec.commands.start` to the command that runs your app in the foreground. Do not start it yourself.
Configure it to read from the beginning and to keep each input's Kafka key on its output or DLQ record,
unless you configure header correlation.

A complete example, `orders-test.yaml`, for a Java app that reads `orders-in`, writes successes to
`orders-out` and sends failures to `orders-dlq`. Replace the example flags and record values with ones your
app accepts:

```yaml
apiVersion: streamjack.dev/v1alpha1
kind: ConsumerTest
spec:
  bootstrap: "127.0.0.1:9092"
  topics: {input: orders-in, output: orders-out, dlq: orders-dlq}
  group: {type: classic, id: orders-test-1}
  commands:
    start: ["java", "-jar", "orders.jar", "--kafka=127.0.0.1:9092", "--group=orders-test-1",
            "--input=orders-in", "--output=orders-out", "--dlq=orders-dlq"]
  records:
    - {key: good-1, value: "an order your app handles"}
    - {key: bad-1, value: "an order your app rejects to the DLQ"}
  schedule: {stopAfterMillis: 7000}
  timeouts: {assignmentSeconds: 60, recoverySeconds: 20}
```

Run it. Every trial gets a new broker, so you can run the same file again without changing any names:

```text
java -jar streamjack-consumer-cli.jar run orders-test.yaml orders-run-1 --disposable-kafka
```

With this flag:

- `spec.bootstrap` must be `127.0.0.1:<port>`, and the port must be free. Use the same address in your app's
  settings, not `localhost`: some clients try IPv6 first for that name and could reach a different broker.
- Docker Engine 28.3.3 or later is required. Some older versions can expose the broker to your local network.
- Before creating topics, Streamjack checks that the broker answering is the one it started.
- The broker has no password. Its port is published on `127.0.0.1`, but other containers on Docker's default network
  can reach it. Use synthetic data.
- An app running in its own container cannot reach this broker through `127.0.0.1`. Use your own Kafka for that.
- Topics are created with default settings.
- If you force-kill Streamjack itself, the container stays. Find it with
  `docker ps --all --filter name=streamjack-kafka-` and remove it with `docker rm --force --volumes <name>`.

### Use your own disposable Kafka

You need this for an app in a container, or for topics with special settings. Pre-create
three distinct, single-partition topics, with an empty input, and pick a fresh classic group. Without
`--disposable-kafka`, the runner never creates topics. Use new topics and a new group for every run.

To start a broker with Docker (port `9092` must be free):

```text
docker run --rm -d --name kafka -p 127.0.0.1:9092:9092 apache/kafka:4.2.1
```

Once the broker is ready, create the topics (here inside that container) and run the CLI:

```text
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders-in --partitions 1 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders-out --partitions 1 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders-dlq --partitions 1 --replication-factor 1
java -jar streamjack-consumer-cli.jar run orders-test.yaml orders-run-1
```

The topic tool runs **inside** the Kafka container, so the same commands work in PowerShell and Unix shells
without installing Kafka tools. Connection warnings while the broker starts are normal if the command goes on
to say `Created topic`. If you started the container above, run `docker stop kafka` when finished.

To test what happens when writing to the DLQ fails, create the DLQ topic with a size limit that your
app's DLQ records exceed, for example `--config max.message.bytes=512`, and check `app.log` for the
producer error.

### Configuration reference

Keys are required unless a default is shown. Paths in commands are relative to the directory you run the CLI
from, not to the YAML file. Command lists are passed as arguments, not interpreted as shell strings.

| Key | Meaning or default |
|---|---|
| `apiVersion`, `kind` | `streamjack.dev/v1alpha1` and `ConsumerTest`. |
| `spec` | Holds the settings below. |
| `spec.bootstrap` | Kafka bootstrap address or comma-separated addresses. |
| `spec.topics.input`, `.output`, `.dlq` | Empty source, success destination, and dead-letter destination. With `spec.results`, leave out `output`; `dlq` is optional. |
| `spec.group.type`, `.id` | Type `classic` and an unused group ID. |
| `spec.commands.start` | Non-empty argv list for the foreground app. The same command is used at restart. |
| `spec.records[].key`, `.value` | Ordered UTF-8 test inputs. Each key must be unique after expansion and use only ASCII letters and digits, `_`, `-`, or `.`. `${key}` in the value inserts the expanded key. |
| `spec.records[].headers` | Optional map of string header names to string values; default empty. |
| `spec.correlationHeader` | Optional exact Kafka header name shared by input and observed output/DLQ. Default: match by Kafka key. |
| `spec.results.command` | Optional argv list that prints one line per stored result, for apps that write to a database. [See below](#check-results-in-a-database). |
| `spec.reset.command` | Optional argv list that runs before every trial, while your app is not running, for example to empty a table. It must exit with 0 within 60 seconds. |
| `spec.outage.listen`, `.target`, `.startWhenSent`, `.killAfterMillis` | Optional database outage, only for `run`. All four are required. `startWhenSent` has at most 200 characters, `killAfterMillis` is `0` to `600000`. [See below](#kill-your-app-during-a-database-outage). |
| `spec.action` | Optional fake HTTP action. When set, expect one accepted call per input. See below. |
| `spec.records[].count` | Default `1`. When supplied, expands `{i}` in key and value from `1` through `count`. For more than one record, the key must contain `{i}`. Max 1,000 inputs per trial. |
| `spec.stop.command` | Optional stop argv. Without it, Streamjack force-stops the direct foreground process. |
| `spec.stop.timeoutSeconds` | Default `10`; bounds the user stop command and foreground exit wait. Forced cleanup has its own bounded wait. |
| `spec.schedule.stopAfterMillis` | Default `4000`; time from the last confirmed input append to stop initiation. Not allowed with `spec.outage`. |
| `spec.schedule.toleranceMillis` | Default `500`; how late stop may start before the window is missed. |
| `spec.timeouts.assignmentSeconds` | Default `45`; wait for Kafka ownership on startup and a new owner after restart. |
| `spec.timeouts.recoverySeconds` | Default `15`; full window after reassignment, even if a covering commit is already visible. Increase it for apps that write output later. |
| `spec.timeouts.quietSeconds` | Default `2`; required quiet on output and DLQ, and time without a change in the results. Quiet and drain together are bounded by twice this value plus five seconds. |

Seconds fields accept `1`–`600`. Stop delay accepts `0`–`3600000` ms and tolerance accepts `0`–`60000` ms.

The stop moment determines what you can catch. In the [loss-fuzzer trials](../studies/loss-fuzzer/README.md#black-box-parity),
a 4 s stop showed restart duplicates; at 7 s, `fail-slow` had no observed destination despite a covering
source commit in all three concurrent runs.

**Start and stop examples:**

- **Jar:** `commands: {start: ["java", "-jar", "orders.jar"]}`. Omit `stop.command` for a hard kill of this JVM.
- **Container:** use `["docker", "start", "-a", "orders-test"]` as `start` for a pre-created container.
  Use `["docker", "stop", "--time", "5", "orders-test"]` as `stop.command`, with a longer runner stop timeout.
  The broker address the app uses must be reachable *from the container*.
- **Any language:** pass the executable and arguments, for example `["python3", "worker.py"]`.
  On Windows, call the interpreter directly, for example `["C:/Python313/python.exe", "worker.py"]`,
  with your own interpreter path. Launchers such as `py` start a second process that a forced stop may leave running.
  Do not daemonize. If your app spawns children, supply a stop command that stops the whole app;
  Streamjack does not kill process trees.

If a stop command fails, Streamjack force-stops only the foreground launcher, marks the window missed, and
does not restart. Check whether the target is still running. Ctrl+C attempts cleanup; hard-killing Streamjack
itself cannot run cleanup.

### Check results in a database

If your app writes to a database instead of an output topic, give Streamjack a command that prints **one line per stored
result**. The line must be the Kafka key of the test record, or the value of the correlation header if you set one.

```yaml
apiVersion: streamjack.dev/v1alpha1
kind: ConsumerTest
spec:
  bootstrap: "127.0.0.1:9092"
  topics: {input: orders-in}
  group: {type: classic, id: orders-test-1}
  commands:
    start: ["java", "-jar", "orders.jar"]
  results:
    command: ["docker", "exec", "orders-db", "psql", "-U", "app", "-d", "shop", "-Atc", "SELECT order_id FROM orders"]
  records:
    - {key: "order-{i}", value: "an order with the id ${key}", count: 5}
```

A key that is printed once is OK. Not printed is a possible loss, and printed twice is a duplicate. Any program that
prints lines works, such as `mysql`, `clickhouse-client` or your own script. The command is not run in a shell.

- **Use a disposable database, and a query that only reads.** Streamjack runs the command several times.
- **Start without old results.** Streamjack runs the command once before it starts your app. If it fails, or already
  prints a test key, the trial is rejected. So create the table first if your app does that itself, and empty it or use
  other keys for the next run.
- **Do not use `DISTINCT`** or a query that hides repeated rows, or duplicates cannot be found.
- **To check more than the key,** add it to the query, for example `WHERE status = 'PAID'`. A wrong row then counts as
  missing.
- Streamjack reads until nothing has changed for `quietSeconds`. If the command fails, takes over 30 seconds or prints
  over 1 MB, the result is `NOT VERIFIED`, not a loss. Its error output is in `results.log`.
- **The command must exit with an error code when anything goes wrong.** Otherwise Streamjack takes its output as
  complete, and a failed query looks like lost records. `psql -c` does this. `psql` reading a file or its input needs
  `-v ON_ERROR_STOP=1`, and a script with a pipe needs `set -o pipefail`. It must not exit before all is printed.
- **If your app has a DLQ, set `spec.topics.dlq`.** Otherwise a record that went there looks lost.
- Lines that name no test record are ignored. The report says how many there were.
- `spec.results` cannot be combined with `spec.topics.output` or `spec.action`.

`summary.json` has the count of each record in `inputs[].results`, and all lines in `resultLines`.

### Kill your app during a database outage

Some apps lose a record only when two things go wrong together: the database does not answer, and the app dies while it
waits. `spec.outage` tests that. It is newer than 0.7.0, so [build the jar](#quickstart) until the next release.

```yaml
spec:
  # bootstrap, topics, group, commands, records and results as above
  outage:
    listen: "127.0.0.1:15432"   # your app connects here instead of to its database
    target: "127.0.0.1:5432"    # the real, disposable database
    startWhenSent: "order-3"    # the outage starts when your app sends this text
    killAfterMillis: 8000       # your app is killed this much later
```

1. Set the database address in your app to `listen`. Streamjack passes the traffic on to `target`.
2. When your app sends the text, Streamjack passes nothing more on to the database, on any connection. Connections stay open.
   An answer that the database was already working on can still arrive.
3. After `killAfterMillis` your app is killed. What it sent during the outage is dropped, not delivered late.
4. The database can be reached again. Your app is restarted, and every record is checked as usual.

- **Choose a text that only one record contains,** such as its ID. With 10 or more records, `order-1` is also in `order-10`.
  If your app sends several records together, the ones sent with the text can be dropped too.
- **Choose `killAfterMillis` longer than your app's commit interval.** Otherwise a wrong commit may not have happened yet.
- **A loss is a loss, but the kill may not be the cause.** Your app may also have given up on the record during the outage.
  Look in `app.log`. If your app keeps failed records in a topic, set it as `spec.topics.dlq`.
- **With `spec.stop.command`, use a command that kills at once,** such as `docker kill`. `killAfterMillis` is when the command
  starts, and your app can still work until it takes effect.
- **What your app sent before the text can still arrive later,** even after the kill, because it can be in a network buffer. If
  that is the write of a tested record, it can hide a loss. This matters mostly with a database that is slow to read.
  The [design page](design.md#consumer-trials-outage) has the exact guarantee and its rare exceptions.
- **The kill waits until all records are sent.** If it is then too late, the result is `NOT VERIFIED`. So do not choose the text
  of an early record together with hundreds of later ones and a short `killAfterMillis`.
- **If the outage did not happen as planned, the result is `NOT VERIFIED`,** for example if your app does not send the text
  within 60 seconds after the last record.
  It is the same if the database breaks a connection that your app still uses.
- **The text must be readable in the traffic.** Turn off encryption and compression for this database connection.
- **Both addresses must be `127.0.0.1:<port>`.** An app in a container reaches `listen` as `host.docker.internal` with Docker
  Desktop. On plain Linux, run its container with `--network host`. We tested only Docker Desktop.
- `spec.results.command` must use the real database address, not `listen`.
- It works with `run`, not with `explore`, and not together with `spec.schedule.stopAfterMillis`.

`summary.json` says in `outage` if it started and how many bytes were dropped. Streamjack never stores the traffic.
[Example with Jitsu](../studies/jitsu-outage/README.md).

### Count simulated HTTP actions

Point your test tool at the URL in the app's `STREAMJACK_ACTION_URL` environment variable. Streamjack starts
the counter on `127.0.0.1` with a free port, before launching the app. It supplies the same full URL, including
the action path, to both launches. The app must share the runner's loopback interface; starting a pre-created
container does not inject the environment variable into that container or make the runner's loopback reachable.

Add these settings under `spec` to use a CloudEvent-style ID instead of the Kafka key:

```yaml
correlationHeader: ce_id
records:
  - key: kafka-key
    headers: {ce_id: event-123}
    value: '{"id":"event-123","operation":"test-refund"}'
action:
  path: /refund
  correlationField: cloudEventId
```

In this example, the app sends `POST` to `STREAMJACK_ACTION_URL`, with `Content-Type: application/json` and
body `{"cloudEventId":"event-123"}`. This is a top-level string field, not a JSON path. Alternatively set
`action.correlationHeader: X-Test-ID` and send that HTTP header with an empty body. If neither source is set,
send `X-Streamjack-Correlation` with an empty body. Either way, optionally send `Idempotency-Key`. The counter
records the key but **counts every accepted call**, including repeated keys. It returns `204` after recording
and never issues a refund, sends an email, or contacts another service.

Header names on Kafka are case-sensitive. The selected input header must have a unique value for each input;
it supports `{i}` with `count` and `${key}` expansion. Output and DLQ records must carry exactly one matching
header when this option is enabled. The runner does not parse the Kafka payload for a CloudEvent ID: put the same
ID in the header and envelope yourself when the app needs both. The Kafka key remains the record ID in reports.

Use synthetic correlation IDs of 1–128 characters (ASCII letters, digits, `_`, `-`, `.`). Idempotency keys
can use 1–128 printable ASCII characters without spaces. The HTTP action path is a single
segment, like `/refund` or `/email`. Requests that do not match the contract make the evidence incomplete.
Call the tool only after reading its input. A request received before Streamjack starts sending that input
is rejected with `409`, is not counted, and makes the trial inconclusive even if a later call succeeds.
The boundary is when the counter's handler accepts the request, not proof that the app consumed the record:
a call that enters after sending starts, or that was queued earlier but handled later, still counts.
Use a fresh artifact folder: the counter will not overwrite `actions.jsonl`.

Action mode still checks for a covering commit and observes the output/DLQ, but a Kafka destination append
is not required. Every input is expected to make exactly one action; don't include intentional no-action
inputs in such a trial. `summary.json` reports `inputs[].action` with a `count` and `verdict`: **OK** (one),
**DUPLICATED ACTION** (two or more), **MISSING** (zero), or **INCONCLUSIVE** (incomplete observation or missed
window). Kafka destination counts and anomalies stay separate. Missing or incomplete logs are not treated
as zero-action evidence. Counts cover only the bounded trial, not arbitrary future calls.

## What a result means

The `Result:` line summarizes what the trial verified:

- **CLEAN:** the group's committed offset covered every test record, and each record was seen once in the
  output topic (or your results) **or** the DLQ during the trial.
- **NOT CLEAN:** at least one record needs attention. Read its line under `Records`.
- **NOT VERIFIED:** the evidence was incomplete, or the planned stop or recovery could not be confirmed.
  The CLI does not show per-record outcomes; see `summary.json` for the observed counts.

When shown, each record line summarizes the observation:

| Status | Meaning |
|---|---|
| **OK** | Committed and seen once, in the output topic or the DLQ. |
| **POSSIBLE LOSS** | The group's committed offset covered the input, but no matching record was observed in either destination during the trial. A later write is not ruled out. |
| **DUPLICATED** | More than one matching record was observed across the output topic and DLQ. This is not a count of handler executions. |
| **NOT SETTLED** | No committed offset covered the input, so it may be read again. |

A rejecting DLQ run can show a line like this:

```text
  fail-1: POSSIBLE LOSS. A committed offset covered this record, but it was not seen in the output topic or the DLQ while streamjack watched after the restart.
```

`Evidence: PARTIAL` means streamjack could not read everything it needs (for example an unreadable topic or
no covering commit by the deadline). Check `app.log` for errors your app printed, such as a failed DLQ write.

Core destination `PASS` means a settled record reached an expected destination; it can still have duplicate
outputs, duplicate DLQ rows, or both destinations. The summary counts those separately. A destination `FAIL`
is a bounded finding, not proof nothing can arrive later. An unsettled record is not proof of loss. Timing is
usually `INCONCLUSIVE`: separate Kafka observations do not prove when the handler completed.

## Limits

Classic groups only; one partition per topic and one timed stop per trial. Correlation is by exact Kafka key
or a single configured Kafka header. The runner observes output and DLQ appends and, if enabled, accepted
calls at the fake action counter or what your result command prints. It does not observe handler execution or other
side effects, and cannot establish exactly-once processing.

## Troubleshooting

- **Assignment timed out:** `assignmentSeconds` is how long the runner waits, on startup and after restart.
  The group's `session.timeout.ms` controls when Kafka can evict a dead member. Allow enough time for eviction
  and reassignment. Check the app's group ID and topic, and that it can connect to Kafka.
- **Port already in use with `--disposable-kafka`:** stop what is using it, or change the port both in
  `spec.bootstrap` and in your app's settings.
- **Missing topics or reused group:** with your own Kafka, create the topics before running. Start with an empty input, no active
  members, and no committed offsets in the test group.
- **Compacted or unreadable destinations:** use output/DLQ topics without `compact` in `cleanup.policy` and
  grant the observer permission to describe topic configuration and read the topics.

| Exit | Meaning |
|---:|---|
| `0` | `CLEAN`, or help printed. |
| `1` | `NOT_CLEAN` with complete evidence. |
| `2` | Invalid YAML, config, or arguments. |
| `3` | Runtime failure. |
| `4` | Preflight rejected before the app was launched. |
| `5` | `MISSED_WINDOW` or `PARTIAL` evidence. Observed counts remain in `summary.json`. |
