package io.github.mostavassoli.streamjack.k8s;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import static io.github.mostavassoli.streamjack.k8s.StudyData.*;
import static io.github.mostavassoli.streamjack.k8s.StudyHost.*;
import static io.github.mostavassoli.streamjack.k8s.Verdict.*;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConsumerShutdownIT {
    private static final String BUILD = "0.5.0-SNAPSHOT";
    private static final Pattern FORWARD = Pattern.compile("Forwarding from 127\\.0\\.0\\.1:(\\d+) -> 8080");
    private static final String REPORT = "study-report";
    private final String cluster = "sj-k8s-" + UUID.randomUUID().toString().substring(0, 8);
    private final String worker = cluster + "-worker";
    private final String data = cluster + "-worker2";
    private final String image = "streamjack-k8s-consumer:" + cluster;
    private final Path target = Path.of(System.getProperty("study.target", "target")).toAbsolutePath();
    private final Path context = target.resolve("image");
    private final Path report = target.resolve(REPORT).resolve(cluster);
    private final Path kubeconfig = target.resolve(cluster + ".kubeconfig");
    private final Map<String, Object> meta = new LinkedHashMap<>();
    private final List<Map<String, Object>> attempts = new ArrayList<>();
    private String kind;
    private String kubectl;
    private int observerPort;

    record Pod(String name, String node, Identity identity, JsonNode json) {}

    @Test
    void study() throws Exception {
        Files.createDirectories(report);
        System.out.println("Kubernetes consumer study evidence: " + report);
        meta.put("startedUtc", Instant.now().toString());
        meta.put("platform", System.getProperty("os.name"));
        meta.put("hostVersion", System.getProperty("os.version"));
        meta.put("architecture", System.getProperty("os.arch"));
        meta.put("java", System.getProperty("java.runtime.version"));
        meta.put("settings", Map.ofEntries(Map.entry("repetitionsPerCase", 10), Map.entry("kind", KIND),
                Map.entry("kubectl", K8S), Map.entry("strimzi", STRIMZI), Map.entry("kafkaBrokerAndClient", "4.3.2"),
                Map.entry("postgres", "17.12-alpine"), Map.entry("jdbc", "42.7.13"),
                Map.entry("kindNode", NODE), Map.entry("strimziManifestSha256", STRIMZI_MANIFEST_SHA),
                Map.entry("consumer", "classic / RangeAssignor / dynamic / no auto-commit / 1 record per poll"),
                Map.entry("sessionHeartbeatPollSeconds", List.of(10, 3, 120)),
                Map.entry("workAndCommitCloseSeconds", List.of(5, 10, 5, 5)),
                Map.entry("deployment", "one replica, maxSurge=0, maxUnavailable=1"),
                Map.entry("dataWorker", data), Map.entry("consumerWorker", worker)));
        writeReports();
        try {
            setup();
            try (var forward = new Stream(report.resolve("observer-port-forward.log"),
                    kargs("port-forward", "--address", "127.0.0.1", "pod/observer", ":8080"))) {
                observerPort = until(deadline(20), "observer port forwarding", () -> {
                    if (!forward.alive()) {
                        throw new IllegalStateException("Observer port-forward exited; see observer-port-forward.log");
                    }
                    for (var line : forward.lines()) {
                        var match = FORWARD.matcher(line.text());
                        if (match.find()) {
                            return Integer.parseInt(match.group(1));
                        }
                    }
                    return null;
                });
                meta.put("observer", observer("/health"));
                for (Case scenario : Case.values()) {
                    for (int repeat = 1; repeat <= 10; repeat++) {
                        execute(scenario, repeat);
                    }
                }
            }
        } catch (Exception e) {
            meta.put("runError", trace(e));
            throw e;
        } finally {
            try {
                finish();
            } catch (Exception e) {
                meta.put("cleanupError", trace(e));
            } finally {
                meta.put("finishedUtc", Instant.now().toString());
                writeReports();
            }
        }
        assertTrue(attempts.size() == 30 && attempts.stream().allMatch(t -> t.get("verdict").equals("PASS")),
                "Not all registered trials passed; see " + report);
    }

    private void setup() throws Exception {
        meta.put("revision", run("git", "rev-parse", "HEAD").check().strip());
        meta.put("gitTrackedChanges", run("git", "status", "--porcelain", "--untracked-files=no").check().strip());
        meta.put("docker", JSON.readTree(run("docker", "version", "--format", "{{json .}}").check()));
        if (!run("docker", "info", "--format", "{{.OSType}}").check().strip().equals("linux")) {
            throw new IllegalStateException("Docker must use Linux containers");
        }
        var tools = target.resolve("tools");
        kind = tool(tools, "kind");
        kubectl = tool(tools, "kubectl");
        meta.put("kindBuild", run(kind, "version").check().strip());
        meta.put("kubectlBuild", JSON.readTree(run(kubectl, "version", "--client", "-o", "json").check()));
        var installer = download(URI.create("https://github.com/strimzi/strimzi-kafka-operator/releases/download/"
                + STRIMZI + "/strimzi-cluster-operator-" + STRIMZI + ".yaml"), tools.resolve("strimzi.yaml"),
                STRIMZI_MANIFEST_SHA);
        Files.createDirectories(context);
        Files.copy(Path.of("Dockerfile"), context.resolve("Dockerfile"), StandardCopyOption.REPLACE_EXISTING);
        Files.copy(target.resolve("k8s-consumer-fixture-" + BUILD + ".jar"), context.resolve("fixture.jar"),
                StandardCopyOption.REPLACE_EXISTING);
        saved("docker-build.log", run(Duration.ofMinutes(6), "docker", "build", "--tag", image, context.toString()));
        meta.put("fixtureImageId", run("docker", "image", "inspect", "--format", "{{.Id}}", image).check().strip());
        meta.put("fixtureJarSha256", digest(context.resolve("fixture.jar")));
        var kindConfig = report.resolve("kind.yaml");
        Files.writeString(kindConfig, resource("kind.yaml"));
        saved("kind-create.log", run(Duration.ofMinutes(7), kind, "create", "cluster", "--name", cluster,
                "--image", NODE, "--config", kindConfig.toString(), "--kubeconfig", kubeconfig.toString(), "--wait", "3m"));
        meta.put("kubernetesBuild", JSON.readTree(kube("version", "-o", "json")));
        meta.put("workerContainerd", run("docker", "exec", worker, "containerd", "--version").check().strip());
        meta.put("workerContainerdDebugConfig", run("docker", "exec", worker, "grep", "-A", "2", "^\\[debug\\]",
                "/etc/containerd/config.toml").output().strip());
        kube("label", "node", worker, "study-role=consumer");
        kube("label", "node", data, "study-role=data");
        kube("create", "namespace", NS);
        var pinnedOperator = target.resolve(cluster + "-operator.yaml");
        Files.writeString(pinnedOperator, Files.readString(installer).replace("image: " + OPERATOR,
                "image: " + OPERATOR + "@" + OPERATOR_DIGEST));
        saved("strimzi-apply.log", run(Duration.ofMinutes(2), kargs("apply", "--server-side", "-f",
                pinnedOperator.toString())));
        Files.deleteIfExists(pinnedOperator);
        saved("kind-load.log", run(Duration.ofMinutes(4), kind, "load", "docker-image", image, "--name", cluster,
                "--nodes", worker + "," + data));
        var manifests = report.resolve("services.yaml");
        Files.writeString(manifests, resource("services.yaml"));
        saved("services-apply.log", run(Duration.ofMinutes(2), kargs("apply", "-f", manifests.toString())));
        saved("operator-ready.log", run(Duration.ofMinutes(6), kargs("rollout", "status",
                "deployment/strimzi-cluster-operator", "--timeout=5m")));
        saved("ledger-ready.log", run(Duration.ofMinutes(6), kargs("rollout", "status",
                "deployment/ledger", "--timeout=5m")));
        saved("kafka-ready.log", run(Duration.ofMinutes(7), kargs("wait", "kafka/study", "--for=condition=Ready",
                "--timeout=6m")));
        // KafkaAdminClient resolves bootstrap DNS synchronously when the observer starts.
        var observerManifest = report.resolve("observer.yaml");
        Files.writeString(observerManifest, resource("observer.yaml").replace("STUDY_IMAGE", image));
        saved("observer-apply.log", run(kargs("apply", "-f", observerManifest.toString())));
        saved("observer-ready.log", run(Duration.ofSeconds(70), kargs("wait", "pod/observer",
                "--for=condition=Ready", "--timeout=60s")));
        Files.writeString(report.resolve("cluster-nodes.json"), kube("get", "nodes", "-o", "json"));
        Files.writeString(report.resolve("service-pods.json"), kube("get", "pods", "-o", "json"));
        Files.writeString(report.resolve("kafka-status.json"), kube("get", "kafka/study", "-o", "json"));
        Files.writeString(report.resolve("ledger-pv.json"), kube("get", "pv/study-ledger", "-o", "json"));
    }

    private void execute(Case scenario, int repeat) throws Exception {
        String id = "%s_%02d".formatted(scenario.name().toLowerCase(Locale.ROOT), repeat);
        String deployment = id.replace('_', '-');
        Path evidence = Files.createDirectory(report.resolve(deployment));
        var result = new LinkedHashMap<String, Object>();
        result.put("case", scenario.name());
        result.put("repeat", repeat);
        result.put("trial", id);
        result.put("evidence", deployment + "/");
        result.put("expectedBarrier", scenario.barrier());
        result.put("expectedExit", scenario.exit);
        result.put("expectedRecovery", scenario.recovery);
        result.put("verdict", "INCONCLUSIVE");
        attempts.add(result);
        System.out.println("Starting " + id + " at " + Instant.now());
        try {
            observe(scenario, id, deployment, evidence, result);
        } catch (Exception e) {
            result.put("inconclusiveReason", e.toString());
            Files.writeString(evidence.resolve("exception.txt"), trace(e));
        } finally {
            capture(evidence, "events.json", "get", "events", "-o", "json",
                    "--field-selector=involvedObject.kind=Pod");
            capture(evidence, "pods-final.json", "get", "pods", "-l", "app=" + deployment, "-o", "json");
            try {
                cleanupTrial(deployment);
            } catch (Exception e) {
                result.put("cleanupError", trace(e));
            }
            saveJson(evidence.resolve("trial.json"), result);
            writeReports();
            System.out.printf("%s: %s%n", id, result.get("verdict"));
        }
    }

    private void observe(Case scenario, String id, String deployment, Path evidence, Map<String, Object> result)
            throws Exception {
        List<Input> acks = JSON.convertValue(observer("/prepare?trial=" + id), new TypeReference<>() {});
        result.put("producerAcknowledgements", acks);
        var manifest = evidence.resolve("deployment.yaml");
        Files.writeString(manifest, resource("consumer.yaml").replace("CONSUMER_NAME", deployment)
                .replace("STUDY_IMAGE", image).replace("GRACE", Integer.toString(scenario.grace)).replace("TRIAL_ID", id));
        kube("apply", "-f", manifest.toString());
        Pod original = waitForPod(deployment, "original", deadline(90));
        result.put("original", original.identity());
        saveJson(evidence.resolve("original-pod-before.json"), original.json());
        release(id, "original", original);
        String before = until(deadline(85), "original handler checkpoint", () -> unchecked(() -> {
            String logs = kube("logs", original.name());
            return has(logs, "BARRIER " + scenario.checkpoint) ? logs : null;
        }));
        Files.writeString(evidence.resolve("original-barrier.log"), before);
        Snapshot barrier = snapshot(id);
        phase("Barrier", barrier, result);
        if (!has(before, "ASSIGNED [" + id + "-0]")) {
            throw new IllegalStateException("Original partition assignment callback missing");
        }
        // The pod finalizer preserves API status, not the CRI log file. Start following the open descriptor
        // before rollout, so an unlink by kubelet/containerd after exit cannot erase the shutdown markers.
        String oldLog = "/var/log/pods/" + NS + "_" + original.name() + "_" + original.identity().uid()
                + "/consumer/0.log";
        try (var app = new Stream(evidence.resolve("original-live.log"), "docker", "exec", worker,
                "tail", "-n", "+1", "--follow=descriptor", "--sleep-interval=0.1", oldLog);
             var journal = new Stream(evidence.resolve("kubelet-containerd.jsonl"), "docker", "exec", worker,
                "journalctl", "--no-pager", "--output=json", "--follow", "-n", "1",
                "-u", "kubelet.service", "-u", "containerd.service")) {
            until(deadline(15), "original container log stream at checkpoint", () ->
                    app.alive() ? find(app, "BARRIER " + scenario.checkpoint) : null);
            until(deadline(15), "old worker journal stream", () -> journal.alive() && !journal.lines().isEmpty() ? true : null);
            var patch = evidence.resolve("rollout.json");
            Files.writeString(patch, """
                    {"spec":{"template":{"metadata":{"labels":{"study-generation":"replacement"},"finalizers":null}}}}
                    """);
            result.put("triggerUtc", Instant.now().toString());
            long trigger = System.nanoTime();
            kube("patch", "deployment/" + deployment, "--type=merge", "--patch-file", patch.toString());
            JsonNode exitPod = until(deadline(scenario.grace + 40), "status of the old container after exit",
                    () -> unchecked(() -> {
                        var json = JSON.readTree(kube("get", "pod", original.name(), "-o", "json"));
                        return json.at("/status/containerStatuses/0/state/terminated").isObject() ? json : null;
                    }));
            result.put("exitObservedMsAfterTrigger", ms(trigger, System.nanoTime()));
            saveJson(evidence.resolve("original-pod-exit.json"), exitPod);
            var terminated = exitPod.at("/status/containerStatuses/0/state/terminated");
            if (!exitPod.at("/metadata/uid").asText().equals(original.identity().uid())
                    || !terminated.path("containerID").asText().equals("containerd://" + original.identity().container())) {
                throw new IllegalStateException("Exit status was not tied to original container");
            }
            int exitCode = terminated.path("exitCode").asInt(-1);
            result.put("exitCode", exitCode);
            Snapshot exit = snapshot(id);
            phase("Exit", exit, result);
            boolean appTermination;
            try {
                appTermination = until(deadline(3), "live shutdown markers", () -> {
                    boolean term = find(app, "SIGTERM") != null && find(app, "BARRIER_OPEN " + scenario.checkpoint) != null;
                    boolean graceful = find(app, "COMMIT_ACK 2") != null && find(app, "CLOSE_RETURNED") != null;
                    return term && (scenario.grace == 2 || graceful) ? true : null;
                });
            } catch (IllegalStateException missing) {
                appTermination = false;
            }
            List<JsonNode> forced = scenario.grace == 2 ? awaitForcedEvidence(deadline(3),
                    () -> journal.lines().stream().map(Stream.Line::text).toList(),
                    original.identity().container()) : List.of();
            result.put("runtimeTerminationEvidence", forced);
            boolean terminationEvidence = appTermination && (scenario.grace == 45 || !forced.isEmpty());
            result.put("requiredTerminationMarkersSeen", terminationEvidence);
            kube("patch", "pod/" + original.name(), "--type=merge", "--patch-file", removeFinalizer());
            Pod replacement = waitForPod(deployment, "replacement", deadline(70));
            result.put("replacement", replacement.identity());
            saveJson(evidence.resolve("replacement-pod-before-release.json"), replacement.json());
            recover(scenario, id, evidence, result, acks, original, replacement, barrier, exit, exitCode, trigger,
                    terminationEvidence);
        }
    }

    static List<JsonNode> awaitForcedEvidence(long limit, Supplier<List<String>> journal, String oldContainer)
            throws InterruptedException {
        try {
            return until(limit, "runtime stop timeout and kill for the old container", () -> {
                var evidence = forcedEvidence(journal.get(), oldContainer);
                return evidence.isEmpty() ? null : evidence;
            });
        } catch (WaitTimeout missing) {
            return List.of();
        }
    }

    private void recover(Case scenario, String id, Path evidence, Map<String, Object> result,
                         List<Input> acks, Pod original, Pod replacement, Snapshot barrier, Snapshot exit,
                         int exitCode, long trigger, boolean terminationEvidence) throws Exception {
        try (var logs = new Stream(evidence.resolve("replacement.log"), kargs("logs", "-f", replacement.name()))) {
            until(deadline(25), "replacement's subscription gate", () -> find(logs, "GATE_WAIT replacement"));
            if (find(logs, "SUBSCRIBE replacement") != null) {
                throw new IllegalStateException("Replacement subscribed before gate release");
            }
            result.put("gateReleaseUtc", Instant.now().toString());
            long gate = System.nanoTime();
            long limit = gate + Duration.ofSeconds(120).toNanos();
            release(id, "replacement", replacement);
            result.put("gateReleaseAckMs", ms(gate, System.nanoTime()));
            var assignment = until(limit, "replacement's assignment callback", () -> find(logs, "ASSIGNED [" + id + "-0]"));
            result.put("triggerToNewAssignmentMs", ms(trigger, assignment.seenNanos()));
            result.put("releaseToNewAssignmentMs", ms(gate, assignment.seenNanos()));
            var first = until(limit, "first recovery start", () -> find(logs, "START "));
            result.put("triggerToFirstRecoveryStartMs", ms(trigger, first.seenNanos()));
            result.put("releaseToFirstRecoveryStartMs", ms(gate, first.seenNanos()));
            var end = until(limit, "a final committed next offset covering all three inputs", () -> unchecked(() -> {
                var sample = snapshot(id);
                result.put("lastRecoverySample", sample);
                if (sample.next() == null || sample.next() < 3) {
                    Thread.sleep(500);
                }
                return sample.next() != null && sample.next() >= 3 ? sample : null;
            }));
            phase("Recovery", end, result);
            result.remove("lastRecoverySample");
            var source = JSON.treeToValue(observer("/source?trial=" + id), Source.class);
            result.put("independentSource", source);
            result.put("classification", classify(source, end));
            var differences = differences(scenario, barrier, exit, end, original.identity(), replacement.identity(),
                    acks, source, exitCode);
            result.put("differences", differences);
            if (terminationEvidence) {
                result.put("verdict", differences.isEmpty() ? "PASS" : "FAIL");
            } else {
                result.put("inconclusiveReason", "Missing required shutdown evidence; see old logs and journal");
            }
        }
    }

    private static void phase(String label, Snapshot data, Map<String, Object> result) {
        result.put("target" + label, tuple(data, "target"));
        result.put("snapshot" + label, data);
    }

    private static boolean has(String text, String marker) {
        return text.lines().anyMatch(line -> line.contains(" STUDY " + marker));
    }

    private static Stream.Line find(Stream stream, String marker) {
        return stream.lines().stream().filter(line -> line.text().contains(" STUDY " + marker)).findFirst().orElse(null);
    }

    private Pod waitForPod(String deployment, String role, long limit) throws InterruptedException {
        return until(limit, role + " pod and runtime identity", () -> unchecked(() -> {
            var list = JSON.readTree(kube("get", "pods", "-o", "json", "-l", "app=" + deployment
                    + ",study-generation=" + role)).path("items");
            for (var item : list) {
                var status = item.at("/status/containerStatuses/0");
                if (status.at("/state/running").isObject() && status.path("containerID").asText().startsWith("containerd://")) {
                    String node = item.at("/spec/nodeName").asText();
                    if (!node.equals(worker) || status.path("restartCount").asInt(-1) != 0) {
                        throw new IllegalStateException(role + " landed on unexpected node or already restarted");
                    }
                    return new Pod(item.at("/metadata/name").asText(), node, new Identity(item.at("/metadata/uid").asText(),
                            status.path("containerID").asText().substring("containerd://".length())), item);
                }
            }
            return null;
        }));
    }

    private void release(String trial, String role, Pod pod) throws Exception {
        observer("/release?trial=" + trial + "&role=" + role + "&uid=" + pod.identity().uid()
                + "&container=" + pod.identity().container());
    }

    private Snapshot snapshot(String trial) throws Exception {
        return JSON.treeToValue(observer("/snapshot?trial=" + trial), Snapshot.class);
    }

    private JsonNode observer(String path) throws Exception {
        var response = HTTP.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + observerPort + path))
                .timeout(Duration.ofSeconds(22)).POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IllegalStateException("Observer " + path + ": " + response.body());
        }
        return JSON.readTree(response.body());
    }

    private String removeFinalizer() throws Exception {
        Path path = target.resolve(cluster + "-remove-finalizer.json");
        Files.writeString(path, "{\"metadata\":{\"finalizers\":null}}\n");
        return path.toString();
    }

    private void cleanupTrial(String deployment) throws Exception {
        var pods = JSON.readTree(kube("get", "pods", "-l", "app=" + deployment, "-o", "json")).path("items");
        for (var pod : pods) {
            if (pod.at("/metadata/finalizers").isArray()) {
                kube("patch", "pod/" + pod.at("/metadata/name").asText(), "--type=merge", "--patch-file", removeFinalizer());
            }
        }
        kube("delete", "deployment/" + deployment, "--ignore-not-found", "--wait=false");
        until(deadline(55), "trial pod cleanup", () -> unchecked(() ->
                JSON.readTree(kube("get", "pods", "-l", "app=" + deployment, "-o", "json")).path("items").isEmpty()
                        ? true : null));
    }

    private void finish() throws Exception {
        if (kubectl != null && Files.exists(kubeconfig)) {
            capture(report, "final-events.json", "get", "events", "-o", "json");
            capture(report, "final-pods.json", "get", "pods", "-o", "json");
            capture(report, "strimzi.log", "logs", "deployment/strimzi-cluster-operator", "--tail=200");
            capture(report, "observer.log", "logs", "pod/observer");
        }
        if (kind != null) {
            saved("kind-delete.log", run(Duration.ofMinutes(3), kind, "delete", "cluster", "--name", cluster,
                    "--kubeconfig", kubeconfig.toString()));
            Files.deleteIfExists(target.resolve(cluster + "-remove-finalizer.json"));
            Files.deleteIfExists(kubeconfig);
        }
    }

    private void capture(Path directory, String file, String... args) throws Exception {
        if (kubectl != null) {
            Files.writeString(directory.resolve(file), run(kargs(args)).output());
        }
    }

    private String[] kargs(String... arguments) {
        return args(List.of(kubectl, "--kubeconfig", kubeconfig.toString(), "-n", NS, "--request-timeout=25s"), arguments);
    }

    private String kube(String... arguments) throws Exception {
        return run(kargs(arguments)).check();
    }

    private void saved(String filename, Command process) throws Exception {
        Files.writeString(report.resolve(filename), process.output());
        process.check();
    }

    private static long ms(long from, long to) {
        return Duration.ofNanos(to - from).toMillis();
    }

    private static String resource(String name) throws Exception {
        try (var in = ConsumerShutdownIT.class.getResourceAsStream("/" + name)) {
            return new String(java.util.Objects.requireNonNull(in).readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        }
    }

    private static String trace(Exception e) {
        var text = new StringWriter();
        e.printStackTrace(new PrintWriter(text));
        return text.toString();
    }

    private static void saveJson(Path path, Object value) throws Exception {
        Files.writeString(path, JSON.writerWithDefaultPrettyPrinter().writeValueAsString(value) + "\n");
    }

    private void writeReports() throws Exception {
        saveJson(report.resolve("report.json"), Map.of("run", meta, "attempts", attempts));
        var markdown = new StringBuilder("# Kubernetes consumer shutdown study\n\n")
                .append("Revision: `").append(meta.get("revision")).append("`; host: ")
                .append(meta.get("platform")).append(" ").append(meta.get("architecture"))
                .append(". Full settings and evidence: [JSON](report.json).\n\n");
        if (meta.containsKey("runError")) {
            markdown.append("The run stopped early; see `runError` in the JSON report.\n\n");
        }
        markdown.append("Target tuples: (starts, finishes, effect rows, committed next offset).\n\n")
                .append("| Case | Pass | Fail | Inconclusive | Not run | Expected exit → recovery |\n")
                .append("|---|---:|---:|---:|---:|---|\n");
        for (Case scenario : Case.values()) {
            long pass = count(scenario, "PASS");
            long fail = count(scenario, "FAIL");
            long inconclusive = count(scenario, "INCONCLUSIVE");
            markdown.append("| ").append(scenario).append(" | ").append(pass).append(" | ").append(fail).append(" | ")
                    .append(inconclusive).append(" | ").append(10 - pass - fail - inconclusive)
                    .append(" | ").append(scenario.exit).append(" → ").append(scenario.recovery).append(" |\n");
        }
        markdown.append("\n| Attempt | Barrier | Exit | Recovery | Verdict |\n|---|---|---|---|---|\n");
        for (var trial : attempts) {
            markdown.append("| [").append(trial.get("trial")).append("](").append(trial.get("evidence"))
                    .append("trial.json) | ").append(trial.getOrDefault("targetBarrier", "—")).append(" | ")
                    .append(trial.getOrDefault("targetExit", "—")).append(" | ")
                    .append(trial.getOrDefault("targetRecovery", "—")).append(" | ").append(trial.get("verdict")).append(" |\n");
        }
        Files.writeString(report.resolve("report.md"), markdown.toString());
    }

    private long count(Case scenario, String verdict) {
        return attempts.stream().filter(t -> t.get("case").equals(scenario.name()) && t.get("verdict").equals(verdict)).count();
    }
}
