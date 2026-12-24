# Killing a consumer at its commits

**Result: pass.** On 2026-12-23 the experiment met all four rules that were fixed before the first run
([change](/openspec/changes/archive/2026-12-24-try-commit-point-kills/proposal.md)). It shows that the method works on these apps. It does
not show that people need it.

## The idea

A proxy sits between an unchanged app and a disposable Kafka. It watches offset commits and kills the app just before a
chosen commit reaches Kafka, or just after Kafka accepted it. The app is then restarted, and every record is checked. No
stop time has to be guessed.

## Results against the rules

| Rule | Result |
|---|---|
| 1. Right about simple apps | Met. All 36 kill runs gave the expected outcome, down to the affected record |
| 2. Finds SmallRye #3655 without a time, and repeats 3 of 3 | Met. `fail-slow` was lost after input commit 3, then in 3 of 3 repeats |
| 3. No false alarm on the sequential app | Met. No loss in the 7 counted kill runs |
| 4. Every counted kill hit the right moment | Met, as planned. In all 55 counted kill runs, the offset stored in Kafka after the kill matched the chosen side of the commit. One more run did not match and was not counted. This is a check, not proof of the exact instant (see Limits) |

Versions: Kafka 4.2.1, Quarkus 4.0.1, SmallRye Reactive Messaging 5.0.0, Java 21, Windows 11. Both apps and all four
records behaved the same with and without the proxy when nothing was killed.

### Simple apps

Three records, a kill on each side of each commit, three runs each.

| App | Killed before commit N | Killed after commit N |
|---|---|---|
| Commits after its work | Record N repeated, 9 of 9 | Clean, 9 of 9 |
| Commits before its work | Clean, 9 of 9 | Record N lost, 9 of 9 |

### SmallRye with delayed retry

| Kill point | Concurrent | Sequential |
|---|---|---|
| Before a commit | Duplicates only (3 points) | Duplicates only (4 points) |
| After retry commit 2 | Duplicates only | Clean |
| After input commit 3 | **`fail-slow` lost**, repeats 3 of 3 | Clean |
| After input commit 4 | **`fail-slow` lost** once, repeats 0 of 3 | Clean |
| After retry commit 1 | Commit not seen in the run without a kill | Not counted: Kafka already stored the next commit when checked. The app was not restarted |

The app's own log agrees. In all five losses, `fail-slow` had started its retry, had not finished it, and did not start
again while we watched after the restart. The commits explain it: the retry group had committed past `fail-slow`, and
input commit 3 then covered it on the input topic too, so neither topic delivered it again.

Commit 4 adds nothing to that, because commit 3 already covered `fail-slow`. What differed was the retry: it had not
finished in the first run, and it had finished before the kill in all three repeats. That fits a race between the retry
and the kill, but we did not measure it.

## Limits

- We already knew this bug. The experiment does not show that the method finds unknown ones.
- Only two sample apps and one framework were tested, on one machine, with one partition and no encryption.
- The proxy holds one commit, not all traffic. A client can send its next commit before the first is answered. The check
  caught this in 1 of 56 kill runs. It could miss a commit that arrives after the check, or one by another group.
- "Lost" means not seen within 70 seconds after the restart (25 for the simple apps). A slower retry could still arrive.
  A duplicate that comes after the quiet period (20 or 5 seconds) can be missed.
- It is slow. A SmallRye run took 45 to 90 seconds, mostly waiting for the restart and for late results.
- It tries only commits seen in the run without a kill, and needs the app to make them again. Commits that happen only
  during a rebalance or a recovery are not tried.
- An app that assigns partitions itself, without a consumer group, does not work with this harness.
- The automatic checks are weaker than the rules: they would not notice an app without any commits, or duplicates in the
  app that commits first. We checked both by hand in the saved data. The code was left as it was when it ran.

## Review

GPT-6.2 Sol recounted all 64 saved runs and tried to disprove the result. Its verdict was that the pass stands with
corrections, which are included above. Before the registered runs we ran only the short check in `CommitProxyIT`.

## Data

[`samples.json`](data/samples.json) and [`smallrye.json`](data/smallrye.json) hold every run, including the one that does
not count. [`app-logs/`](data/app-logs/) holds the SmallRye app's own record of its work, in the order of the runs.

## Run it

From the repository root, with Docker running. The first command also builds the SmallRye app.

```text
mvn -Pall -pl :loss-fuzzer,:commit-point-prototype -am package -DskipTests
mvn -Pall -pl :commit-point-prototype verify -Dit.test=CommitPointStudyIT -Dcommit.point.study=samples
mvn -Pall -pl :commit-point-prototype verify -Dit.test=CommitPointStudyIT -Dcommit.point.study=smallrye
```

Results go to `studies/commit-point-prototype/target/commit-point/`. The normal full build runs only one short check.
