# explore Specification

## Purpose

Find the moments at which a crash makes an app lose or repeat records, without asking the user for a time, and never
present something that was not tested as fine.

## Requirements

### Requirement: Try the commits without a chosen time
The `explore` command SHALL run the app once without a kill, and then kill it on both sides of its first commits, each in
a trial of its own.

#### Scenario: App commits before its work
- **WHEN** the app is killed just after a commit and before it did the work
- **THEN** the report names the lost record and the kill moment

### Requirement: Repeat problems
The command SHALL repeat a kill moment three times if a record was lost or stored more than once.

#### Scenario: Problem does not come back
- **WHEN** no repeat shows the problem
- **THEN** the report shows it as seen once in four runs

### Requirement: Never hide what was not tested
The report SHALL show every run that does not count, with its reason.

#### Scenario: App makes no commit
- **WHEN** the run without a kill has no commit
- **THEN** the command reports that nothing was tested, not that nothing was found

#### Scenario: Proxy changes the outcome
- **WHEN** the run without a kill is right without the proxy but not with it
- **THEN** the command reports that the app was not verified, not that it has a problem
