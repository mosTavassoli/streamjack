# disposable-kafka Specification

## Purpose

Let a user run a consumer trial without setting up Kafka, by starting a throwaway broker for that trial and removing it
afterwards, without touching any other broker.

## Requirements

### Requirement: Throwaway broker per trial
With `--disposable-kafka`, the CLI SHALL start a new Kafka broker for the trial, create the configured input, output and
DLQ topics with one partition each, and remove the broker's container when the trial ends.

#### Scenario: Same file run twice
- **WHEN** a user runs the same config twice with `--disposable-kafka` and two output folders
- **THEN** both trials start with empty topics and an unused group
- **AND** no container from either trial remains

#### Scenario: Trial fails
- **WHEN** the trial ends with an error after Kafka has started
- **THEN** the container is removed
- **AND** the CLI returns the exit code of the trial's error

### Requirement: Opt-in
Without `--disposable-kafka`, the CLI SHALL NOT start a broker or create topics.

#### Scenario: Flag not given
- **WHEN** a user runs a config without the flag
- **THEN** the trial uses the broker and the pre-created topics named in the config

### Requirement: Only its own broker
The CLI SHALL create topics only after the broker on the configured address reports the cluster ID given to the container
it started.

#### Scenario: Port already in use
- **WHEN** something already listens on the configured port
- **THEN** the CLI stops with exit code 4 before starting a container or the app

#### Scenario: Another cluster answers
- **WHEN** the broker that answers reports a different cluster ID
- **THEN** the CLI creates no topics and stops with exit code 4

### Requirement: Loopback only
The CLI SHALL accept only `127.0.0.1:<port>` as `spec.bootstrap` with `--disposable-kafka`, and SHALL publish the broker
only on that address.

#### Scenario: Other address
- **WHEN** `spec.bootstrap` is `localhost:9092`, a remote address or a list of addresses
- **THEN** the CLI stops with exit code 2 and says which address is needed

### Requirement: Supported Docker version
The CLI SHALL refuse to start the broker on Docker Engine versions before 28.3.3, or when it cannot read the version.

#### Scenario: Affected version
- **WHEN** Docker Engine is 28.3.2
- **THEN** the CLI stops with exit code 4 and names the required version

### Requirement: Cleanup problems are reported
If the CLI cannot confirm that the container was removed, it SHALL print the command that removes it and SHALL keep the
trial's result.

#### Scenario: Docker refuses the removal
- **WHEN** Docker returns an error while the container is being removed
- **THEN** the CLI prints the removal command
- **AND** the trial's exit code does not change

### Requirement: Unknown options are rejected
The CLI SHALL reject unknown options that start with `--`.

#### Scenario: Mistyped flag
- **WHEN** a user passes `--disposable-kafak`
- **THEN** the CLI prints the usage text and stops with exit code 2
- **AND** no trial runs
