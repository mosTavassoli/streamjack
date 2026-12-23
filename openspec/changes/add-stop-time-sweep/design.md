# Design: Find the stop time that loses data

## Flow

1. Read the config and options. Work out all stop times and print the largest possible number of trials.
2. **Scan:** run one trial for each stop time, from earliest to latest. Each trial is the existing `run` with a new
   disposable Kafka and its own output folder.
3. **Repeats:** for each stop time with a verified problem, run `--repeat` new trials.
4. Print the table, the totals and a replay command, and write `sweep.json`. Update that file after every trial, so an
   interrupted sweep keeps its results.

## Decisions

| Decision | Why |
|---|---|
| Reuse the single trial unchanged | A sweep must not judge records differently from `run` |
| Always disposable Kafka | Every trial needs empty topics and an unused group |
| Scan first, repeat only problems | Trials are slow: each waits for the restart, the recovery window and the quiet period |
| Count repeats separately from the scan | The scan trial is why a stop time was picked, so adding it would inflate the rate |
| Show trials that could not be verified | ADR-0005 requires results over all scheduled trials |
| At most 200 trials, checked before starting | Protects against a typo such as `--step 1ms` |

## Defaults

`--from 0s --to 10s --step 1s --repeat 3`. Times accept `s` and `ms`. `--repeat 0` runs only the scan.

## When something goes wrong

- A trial with a missed stop or incomplete evidence is **not verified**. The sweep continues.
- If a trial cannot start, for example because Docker stopped or the port is taken, the sweep ends, keeps its results
  and says how many trials did not run.
- Ctrl+C stops the app and removes the current container, as in `run`.

## Risks

- **State outside Kafka can cause false findings.** Every trial sends the same record keys. If the app remembers keys in
  a database, later trials may skip records and look like losses. The docs and the output must say this. If every stop
  time shows the same problem, the output says that the stop may not be the cause.
- **A clean stop time was tried only once.** A rare problem can be missed. The output must not call the app safe.
- **The step can jump over a short window.** Users can sweep a smaller range with a smaller step.

## Proof before release

Sweep the bundled SmallRye app from 0 s to 10 s, without telling the tool about 7 s. These predictions are recorded
before any run:

- Concurrent processing: at least one stop time shows `POSSIBLE LOSS` for `fail-slow`, and it repeats in at least 2 of 3.
- Sequential control: no stop time shows `POSSIBLE LOSS`. Duplicates are allowed.

We already know from earlier trials that the loss is inside this range. The proof shows that the tool finds the moment,
not that it finds unknown bugs. The result is published whether or not it matches.
