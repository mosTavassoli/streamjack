# Tasks

- [x] 1.1 Maintainer approves this change
- [x] 2.1 `OrdersApp`, `orders-postgres.yaml`, and the PostgreSQL driver in the CLI JAR
- [x] 2.2 A test that runs the shipped file in both modes with the packaged JAR
- [x] 2.3 README, guide, changelog, release steps, and the file list in `tools/ci-route`
- [x] 3.1 Follow the steps in an empty folder, 3 times for each mode. Note the time and every difficulty
- [x] 3.2 `mvn -Pall verify` and SOL review, including the final fixes

On 2027-01-01 on Windows with Docker Desktop, each walkthrough started with an empty folder and a new PostgreSQL
container. Images were already present. No step needed a workaround.

| Walkthrough | PostgreSQL ready | `commit-first` | `store-first` |
|---|---:|---|---|
| 1 | 3.0 s | 6 possible losses, 40.3 s | `CLEAN`, 39.6 s |
| 2 | 6.9 s | 6 possible losses, 40.2 s | `CLEAN`, 39.7 s |
| 3 | 2.8 s | 6 possible losses, 39.6 s | `CLEAN`, 40.4 s |

`mvn -Pall verify` passed in 1 h 5 min, including `OrdersExampleIT` with the exact shipped YAML.

After review, the demo moved to a dedicated database and the integration test passed again. The first manual
rerun nonetheless returned `CLEAN` in `commit-first`: the pre-stop snapshot showed offset 4 and the kill missed
the gap between acknowledging and storing that batch. The app now pauses after the batch commit itself, before
any writes, instead of relying on the batch size to create the gap.

The final walkthroughs used the dedicated database and wider window, again on Windows with warm images:

| Walkthrough | PostgreSQL ready | `commit-first` | `store-first` |
|---|---:|---|---|
| 1 | 7.0 s | 1 possible loss, 61.5 s | `CLEAN`, 63.9 s |
| 2 | 7.1 s | 1 possible loss, 62.6 s | `CLEAN`, 66.1 s |
| 3 | 7.7 s | 1 possible loss, 66.5 s | `CLEAN`, 61.6 s |

`mvn -Pall verify` passed again in 1 h 7 min. `OrdersExampleIT` confirmed both outcomes and that an `orders` table
in the default PostgreSQL database was left untouched.
