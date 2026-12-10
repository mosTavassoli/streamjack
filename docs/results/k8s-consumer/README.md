# Kubernetes consumer shutdown evidence

- [Windows study: 30 trials](windows-standalone/report.md) ([JSON](windows-standalone/report.json)).
  Each attempt directory contains its evidence, including the streamed kubelet/containerd journal.
- Windows startup failures with no started trials: [Strimzi manifest](windows-startup/report.md) and
  [observer bootstrap DNS](windows-observer-startup/report.md).
- [Linux CI run 1: 30 trials](linux-ci-run1/report.md) ([JSON](linux-ci-run1/report.json)).
- [Linux CI run 2: 30 follow-up trials](linux-ci-run2/report.md) ([JSON](linux-ci-run2/report.json)).
  See the [results and limitations](../../k8s-consumer-results.md).
