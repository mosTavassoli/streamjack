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

- [x] 4.1 Read the app's build files, build it, and get it working without a kill
- [x] 4.2 Commit its result check before its first kill
- [x] 4.3 Run it with and without the proxy, run the kill points, and repeat every problem three times
- [x] 4.4 Save every run, including those that do not count

Done so far: Telegraf (10 of 10 kill runs count, no loss), Redpanda Connect (10 of 10, no loss; its timer made the
ten runs hit three different commits, not five), go-zero-looklook (10 of 10, every order right; four different commits).
Svix Bridge, first try: only 3 of 10 kill runs counted. After the one allowed correction: 10 of 10, nothing lost. In 15 of
24 counted kills and repeats one message was stored twice, at two kill points in 3 of 3 repeats. SOL: rules 2 and 3 are met
for this app. A commit was a useful moment to kill, but it is not shown that the chosen commit matters.
OLake Go: both no-kill baselines had all 40 correct rows exactly once. Two commits through the proxy give
four planned kill runs. All four count, with nothing lost or stored twice.

## 5. Decide

- [x] 5.1 Write the results page with a clear **pass** or **drop**
- [x] 5.2 Author reads the diff, and `mvn -Pall verify` passes
- [x] 5.3 Reviews: ASTRA (plan), SOL (Svix finding), Claude Opus 5.6 (code, instead of SOL and ASTRA), and the maintainer
- [x] 5.4 Maintainer decides what to tell the projects, before their names are published
- [x] 5.5 Open the pull request, for a pass or a drop
