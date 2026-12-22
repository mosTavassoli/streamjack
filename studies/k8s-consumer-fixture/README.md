# Kubernetes consumer shutdown fixture

This opt-in experiment implements the [registered plan](k8s-consumer-plan.md). It needs Java 21,
Maven, Docker in Linux container mode, and network access to public artifact and image registries.
From the repository root, on Windows, Linux or macOS:

```text
mvn -B -ntp -f studies/k8s-consumer-fixture/pom.xml -Pk8s-study verify
```

The Java driver checks for kind `v0.33.0` and kubectl `v1.37.0`, preferring compatible executables in
`studies/k8s-consumer-fixture/target/tools/`, then on `PATH`. If a pinned executable is missing, it downloads
that OS/architecture's release and checks the published SHA-256 before using it. It similarly downloads
and verifies the pinned Strimzi release manifest. No global installation is needed.

The driver builds a local fixture image, creates a uniquely named three-node cluster with a dedicated
kubeconfig, and deletes that cluster after the run. The old and replacement consumers use one worker;
the observer's Kafka Admin/SQL client, Kafka and the PostgreSQL PV are on the other. The driver
coordinates the observer through a loopback port-forward. There are no credentials for real services.

Each invocation writes `report.json`, `report.md` and per-trial evidence under
`studies/k8s-consumer-fixture/target/study-report/sj-k8s-*/`. The runtime and kubelet journal is streamed to
disk before each rollout; an exit code alone is not SIGKILL evidence. The driver also follows the old
application log by file descriptor before rollout so runtime cleanup cannot remove unread markers.
A pod finalizer preserves the old pod's terminated status until the observer records it. It is not a
lifecycle hook and does not delay delivery of SIGTERM to the application. The Maven invocation is green
only if all 30 trials pass.

The manually dispatched **Kubernetes consumer shutdown study** workflow runs the same command on Ubuntu
and uploads the complete report directory, including evidence from any incomplete or failing run.
