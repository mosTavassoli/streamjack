# result-command Specification

## Purpose

Let a user test an app that stores its results outside Kafka, such as in a database, by counting what a command of
theirs prints, without ever taking a failed reading for a lost record.

## Requirements

### Requirement: Count results with a command
When `spec.results.command` is set, the runner SHALL run it after the recovery time and count the printed lines for each
test record.

#### Scenario: Stored once
- **WHEN** a committed record's key is printed exactly once
- **THEN** the record is reported as OK

#### Scenario: Missing
- **WHEN** a committed record's key is not printed and the record is not in the DLQ
- **THEN** the record is reported as a possible loss

#### Scenario: Stored twice
- **WHEN** a record's key is printed two or more times
- **THEN** the record is reported as duplicated

### Requirement: Never turn a failed reading into a loss
The runner SHALL report the trial as not verified if the results could not be read completely.

#### Scenario: Command fails
- **WHEN** the command exits with an error, takes too long, or prints more than the limit
- **THEN** the evidence is partial and no record is reported as lost or duplicated

#### Scenario: Results keep changing
- **WHEN** no two readings in a row are the same before the time limit
- **THEN** the evidence is partial

### Requirement: Start without old results
The runner SHALL run the command before it sends the first record.

#### Scenario: Old rows
- **WHEN** that first reading already contains the key of a test record
- **THEN** the trial is rejected before the app is started

#### Scenario: Command does not work yet
- **WHEN** that first reading fails, for example because the table does not exist
- **THEN** the trial is rejected before the app is started

### Requirement: Keep existing files working
The runner SHALL treat files without `spec.results` as before.

#### Scenario: Old file
- **WHEN** a file has no `spec.results`
- **THEN** `topics.output` and `topics.dlq` are still required and the result is the same as before
