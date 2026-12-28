# outage Specification

## Purpose

Find records that an app loses when it dies while its database is out of reach, and never present an outage that did not happen
as planned as a finished test.

## Requirements

### Requirement: Cut the database off at a chosen text
When `spec.outage` is set, the runner SHALL pass traffic between the app and the target on unchanged until the app sends the
configured text, and then pass nothing more on to the target until the app is stopped. Data passed on before the text can still
arrive later.

#### Scenario: Text split over two packets
- **WHEN** the app sends the configured text in two parts
- **THEN** the outage still starts

#### Scenario: Another connection
- **WHEN** the app sends data on another or a new connection during the outage
- **THEN** that data does not reach the target either

### Requirement: Kill during the outage
The runner SHALL stop the app `killAfterMillis` after the outage started, drop all data it held, and make the target reachable
again before the app is restarted.

#### Scenario: App that commits too early
- **WHEN** the app commits a record to Kafka while its write is held, and is then killed
- **THEN** the record is reported as a possible loss

#### Scenario: App that commits after the write
- **WHEN** the app commits only after the database answered
- **THEN** the record is processed after the restart and is not reported as lost

### Requirement: Never report a test that did not happen
The runner SHALL report the trial as not verified if the kill did not happen during the outage as planned.

#### Scenario: Text never seen
- **WHEN** the app does not send the text within 60 seconds after the last record
- **THEN** the result is `NOT VERIFIED` and says that the outage did not start

#### Scenario: App ends early
- **WHEN** the app exits before the planned kill
- **THEN** the result is `NOT VERIFIED`

### Requirement: Stay on this computer
The runner SHALL accept only loopback addresses for `listen` and `target`, and SHALL NOT store or show the traffic.

#### Scenario: Remote database
- **WHEN** `target` is not a loopback address
- **THEN** the file is rejected before anything is started

#### Scenario: Unsupported combinations
- **WHEN** `outage` is used with `schedule.stopAfterMillis`, or with the `explore` command
- **THEN** the file is rejected with the reason
