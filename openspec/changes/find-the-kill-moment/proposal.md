# Proposal: Find the kill moment automatically

> Status: draft of 2026-12-25. The maintainer has not approved it yet. No code is written.

## Why

The released tool kills the app once, after a number of seconds that the user guesses. A wrong guess misses the bug: with
SmallRye #3655, a kill after 4 seconds showed no loss, and one after 7 seconds did.

Our experiments kill the app just before and just after its offset commits instead, and repeat every problem. That
[found the SmallRye loss without a time](/studies/commit-point-prototype/README.md) and was used for the
[Svix](/studies/outside-apps/README.md) and Jitsu findings. It exists only as test code in Java. Users cannot run it.

## What Changes

A new command. The config file stays the same as for `run`:

```text
java -jar streamjack-consumer-cli.jar explore orders-test.yaml explore-1 --disposable-kafka
```

1. Run the app once **without a kill**. Everything must be right, or it stops and says so.
2. Remember the app's first commits (up to five, can be changed).
3. Run it again for each: kill just **before** that commit reaches Kafka, then in another run just **after**.
4. Repeat every run that shows a loss or a duplicate three more times.
5. Print one table:

```text
Kill moment        Runs  Lost          Stored twice
before commit 1    1     -             order-1
after commit 3     4     order-7 (4x)  -
Result: 1 of 10 kill moments lost a record, 4 of 4 times.
```

New optional setting `spec.reset.command`: runs before every trial, for example to empty a table. It is needed with
`spec.results`, because old rows would be counted.

## Is it good enough? Fixed now

It counts as done only if the packaged command line tool, with a YAML file and no Java code for the app:

1. finds the SmallRye #3655 loss without being given a time, and shows none for the sequential version, and
2. gives the known answers for our small apps that commit too early, too late, and on a timer.

**It will probably still miss Jitsu,** because that needs a database outage too. Outages are the next change. We also do
not claim that a kill at a commit is better than a random kill. That is not shown, and it is worth measuring later.

## Limits of this version

- Only with `--disposable-kafka`, an app started as a normal process, one partition, no encryption and no transactions.
- It is slow: every run needs a new Kafka and a restart. In the experiments one run took about 45 to 130 seconds. Ten
  kill moments can take 10 to 20 minutes, and repeats add to that.

## Out of Scope

- Outages of a database or service, apps in containers, several partitions, share groups.
- Changes to `run`. It keeps its behavior and its report.
