# Tasks

## 1. Plan

- [x] 1.1 Maintainer approves this change, including the pass-or-drop rules
- [x] 1.2 Commit the approved rules before the first run

## 2. Build the experiment

- [x] 2.1 Proxy that passes traffic on unchanged (test: a normal producer and consumer work through it)
- [x] 2.2 Kill before or after a chosen commit (test: Kafka's stored offset proves the moment)
- [x] 2.3 Two sample apps: commit after the work, and commit before the work

## 3. Run it

- [x] 3.1 Sample apps, three runs per kill point. Stop here if rule 1 or 4 fails
- [x] 3.2 SmallRye concurrent and sequential apps, then three repeats of each loss
- [x] 3.3 Save every run, including those that do not count

## 4. Decide

- [x] 4.1 Write the results page with a clear **pass** or **drop**, and what we learned
- [ ] 4.2 Author reads the diff, and `mvn -Pall verify` passes
- [ ] 4.3 Reviews by SOL and the maintainer
- [ ] 4.4 Open the pull request, for a pass or a drop
