# Design: Try commit-point kills on five apps we did not write

## How it works

```text
private Docker network, no internet
+--------------------------------------------------------------+
|  app under test  --->  proxy  --->  disposable Kafka         |
|        |                 |                                   |
|        +--> its database |                                   |
+--------------------------|-----------------------------------+
                           |
                     test driver: starts, kills and restarts the app, then checks its results
```

The first experiment ran the app as a normal process on the computer. That is not safe for code we did not write, so
everything now runs in containers.

## Decisions

| Decision | Why |
|---|---|
| Run each app in a container without internet, extra privileges, or access to our files and keys | We did not write this code |
| Build each app in a container too, from an exact commit | A build also runs its code. Building needs internet, running does not |
| Run the proxy in a container | The app can reach it in the same way on Linux, macOS and Windows |
| Kill with `docker kill` (SIGKILL) and start the same container again | Like a crash: no clean shutdown, and local files survive |
| New study folder with its own copy of the proxy | The first experiment's code stays exactly as it ran |
| Keep the app's own number of partitions and commit settings | Changing them would test our setup, not the app |

## Kill points

- Use the first five commits that move an offset forward in the run without a kill. That gives up to ten kill runs per
  app. If the app makes fewer commits, use all of them.
- Many apps commit on a timer, so their offsets differ between runs. We therefore kill at the first commit **at or past**
  the chosen offset. The first experiment needed the exact offset.
- The offset stored in Kafka is read after each kill, as before. It is a check, not proof of the exact moment.
- Every loss or wrong result is run three more times at the same point.

## Checking results

Before the first kill of an app, we commit a short file for it with:

- its exact commit, and all configuration we changed
- the records we send, each with its own key
- what the result must be, and the read-only query that checks it
- how long we wait. This must be longer than its slowest retry
- what its documentation says about lost and repeated records

A record is **lost** if its offset was committed but its result is still missing after that wait.

## When an app does not work

An app gets three attempts at a working configuration. If it still does not process our records in a run without a kill,
it is reported as **does not run** and counts against rule 1.

## Risks

- **The search favors demos.** A trial search on 2026-12-24 returned mostly libraries and tutorials near the top. A bug in
  a demo matters less, so results for products and demos are shown apart.
- **Five apps are few.** The result can stop the idea, but it cannot say how common these bugs are.
- **We can only choose what the proxy supports.** Apps with transactions, Kafka Streams or encryption are left out, so the
  result says nothing about them.
- **Some choices need judgment,** such as whether something is an app or a framework. The full list with reasons is
  published so that others can check it.
- **Containers are not a perfect wall** against harmful code. We also read each app's build files before building it.

## Reviews

This change starts and kills containers and gives a verdict, so it is complex. SOL, ASTRA and the maintainer review it.
