# Killing a consumer at its commits

**Result: pass.** On 2026-12-23 the experiment met all four rules that were fixed before the first run
([change](/openspec/changes/try-commit-point-kills/proposal.md)). It shows that the method works on these apps. It does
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
| 4. Every counted kill hit the right moment | Met. The offset stored in Kafka matched in all 55 counted kill runs. One more run missed and was not counted |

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
| After retry commit 1 | This commit does not happen | Not counted: the next commit was already on its way |

The app's own log agrees. In each counted loss, `fail-slow` had started its retry, had not finished it, and did not start
again after the restart. The retry group had already committed past it, and the input commit then removed the last chance
of getting it back.

The loss after commit 4 is a race. That commit happens about when the retry finishes: the retry had not finished in the
first run and had finished in all three repeats.

## Limits

- We already knew this bug. The experiment does not show that the method finds unknown ones.
- Only two sample apps and one framework were tested, on one machine, with one partition and no encryption.
- A client can send its next commit before the first is answered. The kill then lands one commit late. This happened in 1
  of 56 kill runs, and Kafka's stored offset revealed it.
- It is slow. A SmallRye run took 45 to 90 seconds, mostly waiting for the restart and for late results.
- The method depends on the app making the same commits again in the next run.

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
