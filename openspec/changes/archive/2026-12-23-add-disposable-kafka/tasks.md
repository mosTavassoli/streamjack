# Tasks

## 1. Start and remove Kafka

- [x] 1.1 Start a pinned container and remove it after the trial (`DisposableKafkaIT`: no container left)
- [x] 1.2 Refuse a used port, a non-loopback address and unsupported Docker versions (`DisposableKafkaTest`)
- [x] 1.3 Create topics only after the cluster ID matches (`DisposableKafkaIT`)
- [x] 1.4 Wait until the broker can answer a group lookup (six repeated starts: about 0.1 s afterwards)
- [x] 1.5 Remove the container when startup is interrupted (`DisposableKafkaIT`)

## 2. CLI and docs

- [x] 2.1 Add `--disposable-kafka` and reject unknown options (`DisposableKafkaTest`)
- [x] 2.2 Update the help text, README, quickstart, changelog and ADR-0007
- [x] 2.3 Run the bundled sample with the flag (result: `CLEAN`)

## 3. Review and release checks

- [x] 3.1 Code review by GPT-6.2 Sol: approved at `05e1d72`
- [x] 3.2 `mvn -Pall verify` passes at `05e1d72` on Windows with Docker 29.5.2; only docs changed afterwards
- [x] 3.3 Maintainer review: merged as pull request #3, which accepts ADR-0007
