# Proposal: Try commit-point kills on five apps we did not write

> Status: approved on 2026-12-24, before any app was chosen or run and before any code was written.
> This is an experiment, not a feature.

## Why

The [commit-point experiment](/studies/commit-point-prototype/README.md) passed, but only on our own small apps and on a
bug we already knew. It did not show that the method works on ordinary apps, or that it finds anything new.

This experiment asks two questions:

1. Can we test an ordinary Kafka app **without changing its code**?
2. Do we find a problem that its developers would care about?

## What Changes

One experiment in `studies/outside-apps/`. The released tool does not change.

1. Choose five open-source apps by the fixed rule below, and commit the list before running any of them.
2. For each app, write down how we check its results, and commit that before the first kill.
3. Run it without a kill, then kill it before and after its commits, as in the first experiment.
4. Publish the result for all five, including those that did not work.

## How the apps are chosen

The list is this GitHub search, sorted by stars and saved on the day we start:

```text
topic:kafka archived:false pushed:>2025-12-24 stars:>=50
```

Go down the list and take the first five that meet every point:

- It is an app that can be started, and it consumes a Kafka topic in a consumer group. Libraries, frameworks, brokers,
  connectors, admin tools and load generators are skipped.
- It has an open-source license, and a Dockerfile or documented build.
- Its work has a result we can read from outside: a Kafka topic, a database, or an HTTP call.
- It runs without a paid service or a real account, and within 4 GB of memory.
- It does not use Kafka transactions, Kafka Streams or an encrypted connection. The proxy does not support them.

Limits on the choice:

- At most one app per owner, and at most three tutorials or demos. Each app is labelled **product** or **demo**.
- We look at no more than 150 repositories. Every one we skip is saved with its reason.
- We decide from the documentation and code, before running anything. **A chosen app is never replaced**, even if it does
  not work.

## Pass or drop

These rules are fixed before the apps are chosen. The idea **passes** only if all three are true:

1. **It works on ordinary apps.** At least 3 of the 5 run with configuration changes only, behave the same with and
   without the proxy, and have at least three in four kill runs that count.
2. **It finds something that matters.** In at least 1 app, a kill causes a lost record or a wrong final result, it repeats
   3 of 3 times, and the project does not already document it as expected.
3. **It raises no false alarm.** For every problem we report, the app's code explains why it happens.

A record that is only processed twice is **not** a problem by itself. Kafka apps are expected to handle that. It counts
only if the final result is wrong, such as a payment stored twice.

| Result | What we do |
|---|---|
| All three rules are met | Ask five Kafka developers to run it on their own app |
| Rule 1 fails | Drop the idea: it does not work on ordinary apps |
| Rule 2 fails | Do not build it: it works, but we have no sign that it is useful |
| Rule 3 fails | Drop the idea: people could not trust its reports |

We may fix a mistake in our own test code once per app. We write down what was wrong and run that app again. We may not
change the rules. If fewer than five apps meet the rule within 150 repositories, the experiment stops and we report that.

## If we find a bug in someone's project

- Nothing is sent to a project before the maintainer has read and approved the text.
- We tell the project before we publish its name with the result. A security problem goes through its private channel.

## Out of Scope

- A CLI command, a JUnit extension, or a release.
- Changing an app's code, or fixing the bugs we find.
- A general way to check databases. Each app gets its own small check.

## Impact

- One new folder in `studies/`, built only with `-Pall`. The outside apps are never part of the normal build or CI.
- No code from the apps is copied into this repository. We store only links, exact commits, configuration and results.
