## Purpose

Let a user find out at which moments stopping their Kafka consumer loses or duplicates records, without guessing the
stop time.

## ADDED Requirements

### Requirement: Scan a range of stop times
The `sweep` command SHALL run one trial for each stop time from `--from` to `--to` in steps of `--step`, each with a new
disposable Kafka.

#### Scenario: Default range
- **WHEN** a user runs `sweep` without time options
- **THEN** the CLI scans the 11 stop times from 0 s to 10 s in steps of 1 s

#### Scenario: Same verdict as a single run
- **WHEN** a trial inside a sweep and a single `run` observe the same evidence
- **THEN** both report the same outcome for every record

### Requirement: Repeat problems
The CLI SHALL run `--repeat` new trials for every stop time whose scan trial showed a verified problem, and SHALL report
those repeats separately from the scan trial.

#### Scenario: Problem repeats in some trials
- **WHEN** the scan shows a possible loss at 7 s and 2 of 3 repeats show it again
- **THEN** the CLI reports 2 of 3 for 7 s

#### Scenario: No problem found
- **WHEN** no scan trial shows a verified problem
- **THEN** the CLI runs no repeats
- **AND** it says that each stop time was tried once and that this does not prove the consumer is safe

### Requirement: Report every trial
The CLI SHALL report how many trials were scheduled, run and not verified, and SHALL NOT count a trial that was not
verified as clean or as a problem.

#### Scenario: Missed stop
- **WHEN** a trial misses its planned stop
- **THEN** the CLI shows that stop time as not verified and continues with the next trial

#### Scenario: Trial cannot start
- **WHEN** Docker stops working during a sweep
- **THEN** the CLI ends the sweep, keeps the finished results and reports how many trials did not run

### Requirement: Warn about causes other than the stop
The CLI SHALL say that only Kafka is reset between trials, and SHALL warn when every verified stop time shows the same
problem.

#### Scenario: Same problem everywhere
- **WHEN** every verified stop time shows a possible loss for the same record
- **THEN** the CLI warns that the stop may not be the cause

### Requirement: Limit the number of trials
The CLI SHALL reject a sweep that could need more than 200 trials, counting the repeats, before it starts any process.

#### Scenario: Step too small
- **WHEN** a user passes `--from 0s --to 10s --step 1ms`
- **THEN** the CLI stops with exit code 2 and shows the number of trials it would need

### Requirement: Replay a finding
The CLI SHALL print a command that repeats one problem stop time, and `run` SHALL accept `--stop-after <time>` to
override the stop time in the config.

#### Scenario: Replay
- **WHEN** a sweep reports a problem at 7 s
- **THEN** the printed command runs one trial that stops the app 7 s after the last record was written

### Requirement: Saved results
The CLI SHALL save the sweep's settings and the result of every trial in `sweep.json` with the version
`streamjack.dev/sweep/v1alpha1`, and SHALL update it after each trial.

#### Scenario: Sweep interrupted
- **WHEN** a user presses Ctrl+C during a sweep
- **THEN** `sweep.json` holds the trials that had finished and shows that the sweep is incomplete

### Requirement: Exit codes
The `sweep` command SHALL exit with 0 when every trial ran and was clean, 1 when at least one trial showed a verified
problem, 2 for invalid input, 3 for a runtime failure, 4 when the first trial could not start, and 5 when no problem was
found but at least one trial was not verified or did not run.

#### Scenario: Problem and an unverified trial
- **WHEN** one trial shows a duplicate and another is not verified
- **THEN** the CLI exits with 1 and still reports the unverified trial
