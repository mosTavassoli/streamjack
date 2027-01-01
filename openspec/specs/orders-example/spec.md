# orders-example Specification

## Purpose

Show Kafka consumer authors how to detect a missed database write after a crash, then compare it with a consumer that stores before committing.

## Requirements

### Requirement: Show a loss and its fix
The project SHALL ship an example that needs only Java, Docker, the CLI JAR and one file, and that reports a possible loss for an
app that commits before it stores, and no problem after one word in the file is changed.

#### Scenario: App that commits first
- **WHEN** the shipped file is run unchanged
- **THEN** at least one order is reported as a possible loss

#### Scenario: App that stores first
- **WHEN** `commit-first` is replaced by `store-first` in the file
- **THEN** the result is `CLEAN`
