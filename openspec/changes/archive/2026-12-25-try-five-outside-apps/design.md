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

## What the rules mean in practice

Written down on 2026-12-24 after ASTRA's plan review, before any code or run. The rules did not change.

| Rule text | How we apply it |
|---|---|
| "App", not "connector" | A finished program that runs by itself. A part that needs another program to host it is a connector |
| "Within 4 GB of memory" | The app and the services it needs, without Kafka and the proxy |
| "First five commits" | Five commit **requests**. One request can cover several partitions and still counts once |
| "Behave the same with and without the proxy" | Both runs give the correct result that we wrote down before. Timing and batches may differ |
| "Three in four kill runs count" | Of all first-time kill runs, including missed and unfinished ones. An app without any kill point fails |
| "Repeats 3 of 3 times" | The first finding, then three more runs with the same wrong result at the same planned point |
| "Lost" | The commit covered the record, the result is missing, and the app has finished its work. If work is still pending at the end of the wait, the run does not count |
| "Wrong final result" | Repeated sending is not enough. A stored duplicate counts if the project promises exactly-once |
| "The app's code explains why" | We can point to the lines, including what the kill changed. Anything unexplained is published separately |
| "Three attempts" | One attempt is one configuration that we start and check |

**Decided after the runs, on 2026-12-25:** for Svix Bridge, "the same wrong result" means that one message is stored
twice, even if it is a different message in each repeat. The rule did not say which was meant. The maintainer chose this
reading knowing the results, and the pass depends on it: Svix is the only app with a finding.

## What the test code must do differently

The first experiment's code is not enough for these apps. ASTRA found these gaps:

- **Commits:** handle each request as one event, with a result for each partition. Save both the planned offset and the
  one we really stopped.
- **Before a commit:** the stored offset must still be below the planned one.
- **After a commit:** the stored offset must equal the one we stopped. Read it again before the restart, to notice a
  commit that was still on its way. If it is not clear, the run does not count.
- **Several partitions:** check every partition, not only the first.
- **Unfinished runs:** a run that is not settled at the deadline does not count. The first experiment could count it.
- **Apps that finish by themselves (OLake):** send the records first, accept a successful exit, and allow a restart that
  only repairs its position.
- **Unsupported traffic:** stop with an error if an app uses transactions or an encrypted connection.
- **Control:** only our driver on the computer controls Docker. No container gets the Docker socket. The driver and the
  proxy talk over the proxy's own stdin and stdout, so there is no port that the app could reach.
- **Outside projects' own Docker setups are not used** if they ask for extra rights. The booking app's setup does.

## Apps

In this order. Each app gets its own result check before its first kill.

| App | When it commits | Result check | Watch out for |
|---|---|---|---|
| Telegraf | Every second, after delivery | Our HTTP receiver | Its default Kafka version is too old for our Kafka. Set `kafka_version` |
| Redpanda Connect | Every 5 seconds, after delivery | A Kafka output topic | Use the community build. Use the `redpanda` input, because its documentation calls `kafka_franz` deprecated (changed before its first run) |
| go-zero-looklook | Every second, after handling | Orders in MySQL | It also commits when handling fails. Start its order service first |
| Svix Bridge | After each record | Messages in our own Svix server | Starts at the newest record by default. Set `earliest` |
| OLake Go | Once, near the end | Rows in the Iceberg table | Needs the most memory. Use the setting `consumer_group_id` |

OLake is a bounded sync. Preload the input before discovery, and look at the current Iceberg snapshot, not loose
Parquet files. After a kill, allow up to four sync starts in the same container within one recovery window. A sync
may restore Kafka offsets from Iceberg and exit without processing new rows. Require a clean exit and final offset
coverage, not a consumer-group owner that may already have left. A timed-out sync or unreadable snapshot is not a
counted run. This does not change the thresholds or the way the four continuously running apps are tested.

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
- **Containers are not a perfect wall** against harmful code. ASTRA suggested a disposable virtual machine for the builds.
  The maintainer decided against it on 2026-12-24, because it takes too much time, and accepts this risk. Instead, builds
  and apps get no access to our files, passwords or the Docker socket, and no extra rights. We also read each app's build
  files before building it.
- **A kill takes a fraction of a second** (0.20 to 0.90 seconds). The proxy holds all Kafka traffic in that time, but
  the app can still finish an HTTP call or a database write. A problem with a shorter window can be missed.
- **A Docker network without internet may still reach services on the computer.** Before the first outside app runs, we
  test from a container of our own what it can reach: the internet, the computer, and our control channel.

## Reviews

This change starts and kills containers and gives a verdict, so it is complex. The plan named SOL, ASTRA and the
maintainer as reviewers. ASTRA reviewed the plan and SOL the Svix finding.

On 2026-12-25 the maintainer decided that Claude Opus 5.6 reviews the code instead of SOL and ASTRA. It ran in a
separate session, but it is the same model that wrote the OLake code, so it is less independent. Its verdict on
`feff7f7` was "ready after fixes", with no run counted wrongly. The code was fixed after the last OLake kill, so the
saved runs of the five apps used the code before these fixes. They were not run again, because the fixes cannot
change a run that counted:

- **Fixed:** the driver could take its own kill for an exit of the app. Such a run did not count.
- **Fixed, but tested only on Windows:** configuration files copied into a container were private on Linux and macOS,
  so the app could probably not read them.
- **Fixed:** two sample apps that exit by themselves now test that path, one with a known loss and one with a known
  duplicate.
- **Accepted:** a result that could not be read is saved as zero results. The run does not count, and its `detail`
  says why. None of the saved OLake runs is affected.
