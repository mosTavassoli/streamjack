# Test your own Kafka consumer

Streamjack sends records to disposable Kafka, stops and restarts your app, and checks what reached the output
or dead-letter topic (DLQ). Your app runs in a separate process or container. It needs no Streamjack library.

## What you need

- Java 21 and Maven 3.9+ to build from a checkout.
- Docker running Linux containers for the sample. Leave local port `9092` free.
- Disposable Kafka only. Use synthetic data, no production brokers or real credentials. Run only config files you
  trust: they launch commands on your machine.

## Quickstart

From the repository root, build the jar and start a fresh Kafka container:

```text
mvn -q -pl streamjack-consumer -am -DskipTests package
docker run --rm -d --name streamjack-sample-kafka -p 127.0.0.1:9092:9092 apache/kafka:4.2.1
```

Create the topics, then run the [bundled sample](../streamjack-consumer/examples/sample.yaml):

```text
docker exec streamjack-sample-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic streamjack-sample-in --partitions 1 --replication-factor 1
docker exec streamjack-sample-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic streamjack-sample-out --partitions 1 --replication-factor 1
docker exec streamjack-sample-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic streamjack-sample-dlq --partitions 1 --replication-factor 1
java -jar streamjack-consumer/target/streamjack-consumer-cli.jar run streamjack-consumer/examples/sample.yaml streamjack-consumer/target/sample-run
```

The topic tool runs **inside** the Kafka container, so the same commands work in PowerShell and Unix shells
without installing Kafka tools. The runner never creates topics. Connection warnings while the broker starts
are normal if the command goes on to say `Created topic`.

Output from a real Windows PowerShell run (Linux CI also exercises the packaged jar):

```text
CLEAN: destination=PASS, timing=INCONCLUSIVE, evidence=COMPLETE
Stop: planned=6000.000 ms, actual=6001.605 ms, snapshot age=75.794 ms
ok: output=1, dlq=0, settled=true
fail: output=0, dlq=1, settled=true
Output folder: F:\streamjack-m6\streamjack-consumer\target\sample-run
```

The folder contains `history.json` (the evidence) and `summary.json` (counts, verdicts and stop timing).
Without the last argument, the CLI creates a fresh `streamjack-results/<id>/` directory.
Use `java -jar streamjack-consumer/target/streamjack-consumer-cli.jar --help` for usage.

When finished, run `docker stop streamjack-sample-kafka`. Do this even if the run fails. To repeat the
sample, start a new container and recreate the topics; the old group and input cannot be reused.

## Test your own consumer

Copy the sample YAML. Pre-create three distinct, single-partition topics, with an empty input, and pick a
fresh classic group. Configure your app with the same broker, topics and group. Point `run` at your YAML
instead of the sample file.

Set `spec.commands.start` to the command that runs your app in the foreground. Do not start it yourself.
Configure it to read from the beginning and to keep each input's Kafka key on its output or DLQ record.

### Configuration reference

Keys are required unless a default is shown. Paths in commands are relative to the directory you run the CLI
from, not to the YAML file. Command lists are passed as arguments, not interpreted as shell strings.

| Key | Meaning or default |
|---|---|
| `apiVersion`, `kind` | `streamjack.dev/v1alpha1` and `ConsumerTest`. |
| `spec` | Holds the settings below. |
| `spec.bootstrap` | Kafka bootstrap address or comma-separated addresses. |
| `spec.topics.input`, `.output`, `.dlq` | Empty source, success destination, and dead-letter destination. |
| `spec.group.type`, `.id` | Type `classic` and an unused group ID. |
| `spec.commands.start` | Non-empty argv list for the foreground app. The same command is used at restart. |
| `spec.records[].key`, `.value` | Ordered UTF-8 test inputs. Each key must be unique after expansion and use only ASCII letters and digits, `_`, `-`, or `.`. `${key}` in the value inserts the expanded key. |
| `spec.records[].headers` | Optional map of string header names to string values; default empty. |
| `spec.records[].count` | Default `1`. When supplied, expands `{i}` in key and value from `1` through `count`. For more than one record, the key must contain `{i}`. Max 1,000 inputs per trial. |
| `spec.stop.command` | Optional stop argv. Without it, Streamjack force-stops the direct foreground process. |
| `spec.stop.timeoutSeconds` | Default `10`; bounds the user stop command and foreground exit wait. Forced cleanup has its own bounded wait. |
| `spec.schedule.stopAfterMillis` | Default `4000`; time from the last confirmed input append to stop initiation. |
| `spec.schedule.toleranceMillis` | Default `500`; how late stop may start before the window is missed. |
| `spec.timeouts.assignmentSeconds` | Default `45`; wait for Kafka ownership on startup and a new owner after restart. |
| `spec.timeouts.recoverySeconds` | Default `15`; full window after reassignment, even if a covering commit is already visible. Increase it for apps that write output later. |
| `spec.timeouts.quietSeconds` | Default `2`; required quiet on output and DLQ. Quiet and drain together are bounded by twice this value plus five seconds. |

Seconds fields accept `1`–`600`. Stop delay accepts `0`–`3600000` ms and tolerance accepts `0`–`60000` ms.

The stop moment determines what you can catch. In the [loss-fuzzer trials](loss-fuzzer.md#black-box-parity),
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

## What a result means

- **`CLEAN`:** complete evidence, a covering commit for every input, and exactly one output **or** DLQ append
  per input.
- **`NOT_CLEAN`:** one or more conditions were not met. See per-input counts and reasons.
- **`MISSED_WINDOW`:** the planned stop or recovery could not be verified. Core verdicts are diagnostic only.
- **`PARTIAL`:** an evidence status, not a trial verdict. Examples include an unreadable or replaced topic,
  no covering commit by the recovery deadline, and an open transaction blocking the read-committed drain.

Core destination `PASS` means a settled record reached an expected destination; it can still have duplicate
outputs, duplicate DLQ rows, or both destinations. The summary counts those separately. A destination `FAIL`
is a bounded finding, not proof nothing can arrive later. An unsettled record is not proof of loss. Timing is
usually `INCONCLUSIVE`: separate Kafka observations do not prove when the handler completed.

## Limits

Classic groups only; one partition per topic and one timed stop per trial. Correlation is by **exact Kafka key**.
The runner observes Kafka output and the DLQ, not handler execution, database writes, or other side effects.
It cannot establish exactly-once processing.

## Troubleshooting

- **Assignment timed out:** `assignmentSeconds` is how long the runner waits, on startup and after restart.
  The group's `session.timeout.ms` controls when Kafka can evict a dead member. Allow enough time for eviction
  and reassignment. Check the app's group ID and topic, and that it can connect to Kafka.
- **Missing topics or reused group:** create the topics before running. Start with an empty input, no active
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
| `5` | `MISSED_WINDOW` or `PARTIAL` evidence. Observed duplicates are still reported. |
