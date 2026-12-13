# Test your own Kafka consumer

**Public mode planned, not implemented.** The [internal prototype](../streamjack-consumer/README.md)
can validate the configuration and run the bundled smoke test. See the [design decision](adr/0005-black-box-consumer-mode.md).
For a test you can run today, try the [bundled loss fuzzer](loss-fuzzer.md).

Run your consumer as a separate process or container, in any language. Streamjack will send test records,
stop and restart the app, and read Kafka to see which records reached the output or dead-letter topic (DLQ).
You won't need a Streamjack library in your app. This measures observable delivery, not handler execution.

The five-minute quickstart will ship a runnable example with exact build and launch commands, expected
output and exit codes. The assignment timeout is how long Streamjack waits for a consumer to own the
partition. It does not change the group's session timeout: after a hard kill, Kafka may need to wait that
long to evict the dead member, so leave enough assignment time for eviction and reassignment.

## Prototype configuration

Pre-create the three fresh, single-partition topics on disposable Kafka. Use a fresh classic group and
configure the app to read from the beginning. `start` must be an argv list for a single foreground process,
not a shell command string. The example assumes you have an `orders.jar` configured for those topics
and group. Container commands and timed stops are not supported by this prototype.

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

The prototype waits for commits before stopping; it does not target a fault window. The planned timed stop will
run independently of Admin calls and report the actual delay and the age of the last pre-stop snapshot.
Use fresh topics and a fresh group on each repeat.

## Read the result

Your app should already write one output with the exact original input key per successful input, and keep the key
on its classic DLQ. A clean trial needs complete evidence, every input settled, and exactly one output or one
DLQ append per input. The summary separately reports duplicate outputs, duplicate DLQ rows and inputs seen at
both destinations, even when the core destination check passes. If Kafka reports a covering commit but neither
destination is seen, the result applies only to the observation window. An uncommitted record is unsettled;
an observation that timed out can be inconclusive. The prototype prints a short summary and writes
`summary.json` alongside `history.json`. Exit codes: `0` clean, `1` not clean, `2` invalid config or arguments,
`3` runtime failure.
This can't prove the handler ran exactly once or check DB-only effects. The public CLI supports one classic
group; share-group studies can reuse the process and topic observers later.
