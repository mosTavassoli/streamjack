# Proposal: List the Svix report and its reproducer

> Status: approved on 2026-12-24. Documentation only.

## Why

We reported [svix-webhooks#2926](https://github.com/svix/svix-webhooks/issues/2926) and named streamjack in it. Someone who
follows that link finds nothing about Svix here, and cannot repeat the problem.

## What Changes

- A new row in [upstream reports](/docs/upstream.md), like for every other report.
- A link to a small project of its own that shows the problem with one Docker command. It needs no Kafka and no
  streamjack.
- The README counts eight problems instead of seven, and names Svix.

## What we must not claim

- **The released tool did not find this.** An experiment in this repository did. It is not published yet.
- Streamjack showed that the app stopped making progress. We found the cause by reading the logs and the code.
- The reproducer shows only the blocked retries. Messages were stored twice only when we killed Svix Bridge, in 15 of 24
  runs, and we could not reproduce that without the bridge.
- No record was lost.

## Out of Scope

- The experiment on five outside apps. It has its own change and is still running.
- Making the released tool work with apps that call a web service or write to a database.
