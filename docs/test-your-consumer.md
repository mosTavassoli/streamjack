# Test your own Kafka consumer

**Planned, not implemented.** See the [design decision](adr/0005-black-box-consumer-mode.md).
For a test you can run today, try the [bundled loss fuzzer](loss-fuzzer.md).

Run your consumer as a separate process or container, in any language. Streamjack will send test records,
stop and restart the app, and read Kafka to see which records reached the output or dead-letter topic (DLQ).
You won't need a Streamjack library in your app. This measures observable delivery, not handler execution.

The five-minute quickstart will ship a runnable example with exact build and launch commands, expected
output and exit codes. The assignment timeout is how long Streamjack waits for a consumer to own the
partition. It does not change the group's session timeout: after a hard kill, Kafka may need to wait that
long to evict the dead member, so leave enough assignment time for eviction and reassignment.

## Draft configuration

Pre-create the three fresh, single-partition topics on disposable Kafka. Use a fresh classic group and
configure the app to read new test input from the beginning. In this example `sj-orders` is a pre-created
container configured for those same topics and group. Start it attached and use a blocking force-stop command.
For a single local foreground process, use its executable and arguments in `start` and omit `stop` for a hard kill.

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
    start: ["docker", "start", "-a", "sj-orders"]
    stop: ["docker", "kill", "sj-orders"]
  records:
    - key: order-1
      value: '{"orderId":"${key}"}'
    - key: order-2
      value: '{"orderId":"${key}"}'
  failure:
    afterPublishMs: 4000
  timeouts:
    commandMs: 10000
    assignmentMs: 30000
    recoveryMs: 15000
    quietMs: 2000
    trialMs: 120000
```

The planned command is `consumer-test orders.yaml`. Run only files you trust: they launch commands on your
machine. Use synthetic data, no real credentials, and never point this at production. `${key}` inserts that
record's key into its input value. Use fresh topics and a fresh group on each repeat. A timed stop doesn't
guarantee the app was in a particular line of code. Admin lookups don't delay the stop; the report records
the actual delay and age of the last pre-stop snapshot. If the planned fault condition wasn't observed, the
trial is marked as a missed window. Stops triggered by observed output are planned for later.

## Read the result

Your app should already write one output with the exact original input key per successful input, and keep the key
on its classic DLQ. A clean trial needs complete evidence, every input settled, and exactly one output or one
DLQ append per input. The summary separately reports duplicate outputs, duplicate DLQ rows and inputs seen at
both destinations, even when the core destination check passes. If Kafka reports a covering commit but neither
destination is seen, the result applies only to
the configured window. An uncommitted record is unsettled; an observation that timed out can be inconclusive.
This can't prove the handler ran exactly once or check DB-only effects. The public CLI supports one classic
group; share-group studies can reuse the process and topic observers later.
