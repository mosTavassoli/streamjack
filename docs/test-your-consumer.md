# Test your own Kafka consumer

**Public mode planned, not implemented.** The [internal prototype](../streamjack-consumer/README.md)
can validate the configuration and run the bundled smoke test. See the [design decision](adr/0005-black-box-consumer-mode.md).
For a test you can run today, try the [bundled loss fuzzer](loss-fuzzer.md).

Run your consumer as a separate process or container, in any language. Streamjack will send test records,
stop and restart the app, and read Kafka to see which records reached the output or dead-letter topic (DLQ).
You won't need a Streamjack library in your app. This measures observable delivery, not handler execution.

The five-minute quickstart will ship a runnable example with exact build and launch commands, expected
output and exit codes. The assignment timeout is how long Streamjack waits for a consumer to own the
partition, both at startup and after restart. A member ID seen before stop cannot satisfy the restart wait.
This runner setting does not change the group's session timeout: after a hard kill, Kafka may need to wait
that long to evict the dead member, so allow extra time for eviction and reassignment.

## Prototype configuration

Pre-create three single-partition, non-compacted topics on disposable Kafka. The input must be empty and the
classic group must have no active members or committed offsets. The runner does not provision topics; an
absent topic or reused group fails preflight before the app starts. Old output and DLQ records are ignored.
Preflight reads destination topic configs and rejects `compact` in `cleanup.policy`, even alongside `delete`,
because compaction can erase duplicate appends.
Configure the app to read from the beginning. `start` must be an argv list for a single foreground process,
not a shell command string. The example assumes you have an `orders.jar` configured for those topics and group.

```yaml
apiVersion: streamjack.dev/v1alpha1
kind: ConsumerTest
spec:
  bootstrap: "localhost:9092"
  topics:
    input: sj-orders-in
    output: sj-orders-out
    dlq: sj-orders-dlq
  group:
    type: classic
    id: sj-orders-test
  commands:
    start: ["java", "-jar", "orders.jar"]
  stop:
    timeoutSeconds: 10
  schedule:
    stopAfterMillis: 4000
    toleranceMillis: 500
  timeouts:
    assignmentSeconds: 45
    recoverySeconds: 15
    quietSeconds: 2
  records:
    - key: 'order-{i}'
      count: 2
      value: '{"orderId":"${key}"}'
      headers:
        source: test
```

Run only files you trust: they launch commands on your machine. Use synthetic data, no real credentials, and
never point this at production. Each record supplies a string key and value, plus optional string headers.
An optional integer `count` expands `{i}` in the key and value from 1 through `count`. `${key}` inserts the
expanded key into the value. Keys must be unique after expansion; the limit is 1,000 records.

Omit `stop.command` for a force stop of the directly launched process. For graceful stop, containers, or any app
that spawns children, supply `stop.command` as an argv list that stops the whole app; Streamjack does not kill process
trees. Use a foreground start command that exits when the target stops. If the stop command fails or times out,
Streamjack force-stops only the foreground process, marks the window missed, and does not restart the target.
The target may still be running; check it before retrying. Streamjack also attempts cleanup on Ctrl+C;
a hard kill of Streamjack itself cannot run cleanup. `stop.timeoutSeconds` bounds the command and foreground exit
wait; forced cleanup gets a separate bounded wait.

The timer starts on the last confirmed input append. Admin lookups run separately and can't hold up the stop.
The report records the planned and actual delay, and the age of the latest completed pre-stop snapshot, if any.
A member seen in any pre-stop group observation cannot satisfy the restart wait.
A late stop beyond tolerance, missing snapshot, or app that exited before stop is a `MISSED_WINDOW`, not a consumer
pass or fail. Use fresh topics and a fresh group on each repeat.

The example shows the defaults. Timeouts accept 1–600 seconds, the stop delay 0–3,600,000 milliseconds,
and tolerance 0–60,000 milliseconds.

## Read the result

Your app should already write one output with the exact original input key per successful input, and keep the key
on its classic DLQ. A clean trial needs complete evidence, every input settled, and exactly one output or one
DLQ append per input. The summary separately reports duplicate outputs, duplicate DLQ rows and inputs seen at
both destinations, even when the core destination check passes. If Kafka reports a covering commit but neither
destination is seen, the result applies only to the observation window. An uncommitted record is unsettled;
an observation that timed out can be inconclusive. After reassignment the runner observes commits for the
full `recoverySeconds`, even after seeing a covering commit. Increase it if your app needs more time to write
output after committing. The runner then requires `quietSeconds` with no destination appends and reads
committed output up to the broker ends, including gaps behind open transactions. Quiet and drain together
have a hard limit of twice the quiet window plus five seconds. A blocked drain, a reader error, no covering
commit by the end of recovery, or a replaced topic makes the history partial.

The prototype prints a short summary and writes `summary.json` alongside `history.json`. Exit codes:
`0` clean, `1` not clean or missed window, `2` invalid config or arguments, `3` runtime failure, `4` preflight rejection.
This can't prove the handler ran exactly once or check DB-only effects. The public CLI supports one classic
group; share-group studies can reuse the process and topic observers later.
