# Design: Try killing a consumer at its commits

## How it works

```text
app under test  ──▶  proxy on 127.0.0.1  ──▶  disposable Kafka
                         │
                         └─ sees each commit, kills the app at the chosen one
```

Kafka tells clients which address to use. The disposable Kafka gives them the proxy's address, so all of the app's
traffic goes through the proxy. The proxy passes everything on unchanged and looks only at offset commits. It reads them
with the classes in `kafka-clients`, not with hand-written parsing.

| Kill point | What the proxy does | What Kafka must show after the kill |
|---|---|---|
| Before a commit | Holds the request, kills the app, never sends the request | The offset did not move |
| After a commit | Sends the request, waits for Kafka to accept it, kills the app before it sees the answer | The offset moved |

## Decisions

| Decision | Why |
|---|---|
| Watch the commits of every group, not only the main one | In #3655 the loss comes from the group that reads the retry topic |
| Count only commits that move an offset forward | Clients repeat commits that change nothing |
| Name a kill point by group, partition and new offset | The order of commits can change between runs |
| First run without a kill | Lists the commits, and shows whether the app works at all |
| Only plain, single-partition Kafka that we start | Keeps the prototype small |
| Own small test driver in the study | The released runner stays unchanged |

## Apps

| App | Expected before a commit | Expected after a commit |
|---|---|---|
| Sample that commits after its work | Duplicate, no loss | Clean |
| Sample that commits before its work | No loss | Loss of the record whose work had not finished |
| SmallRye 5.0.0, concurrent, delayed retry (#3655) | No prediction | Loss of `fail-slow` at one or more points |
| SmallRye 5.0.0, sequential | No loss | No loss |

Each sample app runs three times per kill point. The SmallRye apps run once per kill point. Every point with a loss is
then repeated three times, and the repeats are reported apart from the first run.

## What counts

- A run counts only if the kill came at the chosen commit and all evidence was read.
- If a commit does not appear again, the run is **not reached**. It is reported, and it is not a clean result.
- If more than one in four runs of an app does not count, that app's result is not reliable and the experiment fails.

## Risks

- **We already know the bug.** Finding #3655 shows that the method can find a real loss, not that it finds unknown bugs.
- **Commits may differ too much between runs** to hit the same one again. That would be a real reason to drop the idea.
- **The proxy adds a small delay,** which could hide or create a timing problem. The run without a kill is compared with
  one that does not use the proxy.
- **A similar tool may appear.** KESTREL injects precise Kafka faults, and Apache Kafka has a fault proxy for its own
  tests. We found none that kills an unchanged app at its commits, but our search was not complete.
