# Tasks

## 1. Plan

- [x] 1.1 Maintainer approves this change, including the selection and pass-or-drop rules
- [x] 1.2 Commit the approved rules before choosing any app

## 2. Choose the apps

- [x] 2.1 Save the search result, then go down the list and record every choice and skip with its reason
- [x] 2.2 Commit the five apps with their exact commits. Stop here if there are fewer than five

## 3. Build the experiment

- [x] 3.1 Proxy and test driver in containers (test: the two sample apps from the first experiment give the same results)
- [x] 3.2 Kill at the first commit at or past an offset (test: an app that commits on a timer)
- [x] 3.3 Check that a running app cannot reach the internet, the computer, or our control channel

## 4. Run it, one app at a time

- [ ] 4.1 Read the app's build files, build it, and get it working without a kill
- [ ] 4.2 Commit its result check before its first kill
- [ ] 4.3 Run it with and without the proxy, run the kill points, and repeat every problem three times
- [ ] 4.4 Save every run, including those that do not count

Done so far: Telegraf (10 of 10 kill runs count, no loss), Redpanda Connect (10 of 10, no loss; its timer made the
ten runs hit three different commits, not five), go-zero-looklook (10 of 10, every order right; four different commits).
Svix Bridge, first try: only 3 of 10 kill runs count, so no result yet. Nothing was lost or doubled in any run. It sends
many commits without waiting for answers, so a kill after one commit came after several more were on their way.

## 5. Decide

- [ ] 5.1 Write the results page with a clear **pass** or **drop**
- [ ] 5.2 Author reads the diff, and `mvn -Pall verify` passes
- [ ] 5.3 Reviews by SOL, ASTRA and the maintainer
- [ ] 5.4 Maintainer decides what to tell the projects, before their names are published
- [ ] 5.5 Open the pull request, for a pass or a drop
