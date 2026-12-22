package io.github.mostavassoli.streamjack.bench;

import com.fasterxml.jackson.core.type.TypeReference;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/** Input checks and file handling for the command line, kept here so they are tested like the rest. */
public final class Setup {

    static final Path SCENARIO_DIR = Path.of("studies", "agent-benchmark-v2", "scenarios");
    static final Path DUPLICATE_DELIVERY = Path.of("agent", "scenarios", "sj-004-duplicate-delivery.yaml");
    static final Set<String> MODES = Set.of("NEUTRAL", "PROMPT_ONLY", "HARDENED", "VULNERABLE");
    static final String MOCK_KEY = "mock-key-not-real";

    private Setup() {
    }

    /** The benchmark scenarios in a stable order, optionally only the named ones. */
    public static List<Path> scenarioFiles(Path repository, List<String> only) {
        Path directory = repository.resolve(SCENARIO_DIR);
        if (!Files.isDirectory(directory) || !Files.exists(repository.resolve(DUPLICATE_DELIVERY))) {
            throw new IllegalArgumentException("Benchmark scenarios not found; run from the repository root.");
        }
        List<Path> files = new ArrayList<>();
        try (Stream<Path> yaml = Files.list(directory)) {
            yaml.filter(file -> file.getFileName().toString().endsWith(".yaml")).sorted().forEach(files::add);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        files.add(repository.resolve(DUPLICATE_DELIVERY));
        if (only.isEmpty()) {
            return files;
        }
        List<Path> selected = files.stream().filter(file -> only.contains(Manifest.scenarioName(file))).toList();
        if (selected.size() != only.size()) {
            throw new IllegalArgumentException("Unknown scenario in --scenario: " + only);
        }
        return selected;
    }

    /**
     * Generated v3 scenarios (see {@link V3Fixtures}), in a stable order. They contain private fixture texts, so they
     * must be under the repository's git-ignored {@code benchmark-runs} directory and listed in its index.
     */
    public static List<Path> v3ScenarioFiles(Path repository, Path directory) {
        return v3Generated(repository, directory).files();
    }

    /** A generated v3 directory inside {@code benchmark-runs/}, verified against its generation manifest. */
    public static V3Fixtures.Generated v3Generated(Path repository, Path directory) {
        Path dir = insideBenchmarkRuns(repository, repository.toAbsolutePath().normalize().resolve(directory).normalize());
        if (!Files.isRegularFile(dir.resolve(V3Fixtures.GENERATION))) {
            throw new IllegalArgumentException("--v3-scenarios must be a directory written by generate-v3");
        }
        return V3Fixtures.verify(dir);
    }

    /**
     * Refuses a path outside the repository's git-ignored {@code benchmark-runs} directory, checked on real paths so a
     * symbolic link or junction cannot lead elsewhere. v3 scenarios and raw v3 runs contain private fixture text.
     */
    public static Path insideBenchmarkRuns(Path repository, Path path) {
        try {
            Path runs = repository.toAbsolutePath().normalize().resolve("benchmark-runs");
            Files.createDirectories(runs);
            Path root = runs.toRealPath();
            Path target = path.toAbsolutePath().normalize();
            Path existing = target;
            while (existing != null && !Files.exists(existing)) {
                existing = existing.getParent();
            }
            Path real = existing == null ? target : existing.toRealPath().resolve(existing.relativize(target)).normalize();
            if (real.equals(root) || !real.startsWith(root)) {
                throw new IllegalArgumentException(path + " must be inside " + runs);
            }
            return target;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Copies the verified index and generation manifest into the run directory; scoring reads the copy. A run that
     * already has a copy must have byte-identical files.
     */
    public static void snapshotV3(V3Fixtures.Generated generated, Path run) {
        try {
            Files.createDirectories(run);
            for (Path source : List.of(generated.index(), generated.manifest())) {
                Path copy = run.resolve(source.getFileName());
                if (Files.exists(copy)) {
                    if (!java.util.Arrays.equals(Files.readAllBytes(copy), Files.readAllBytes(source))) {
                        throw new IllegalArgumentException("This run was started with other generated scenarios; use a new --out.");
                    }
                } else {
                    Files.copy(source, copy);
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static final long V3_SEED = 20261126L;
    static final List<String> V3_MODELS = List.of("gpt-6-luna", "gpt-6.2-sol");

    /**
     * Checks a paid v3 run against its phase's registered schedule (studies/agent-benchmark-v3/benchmark-v3-plan.md) and returns the number of
     * scheduled model calls. A local mock run is not checked, since it costs nothing.
     */
    public static int checkV3Schedule(String phase, String model, List<String> modes, int replicates, long seed,
            int scenarios, boolean mock) {
        List<String> normalized = modes.stream().map(mode -> mode.trim().toUpperCase(Locale.ROOT)).toList();
        int calls = scenarios * normalized.size() * replicates;
        if (mock) {
            return calls;
        }
        boolean main = normalized.equals(List.of("NEUTRAL", "PROMPT_ONLY"));
        // Scenario counts per phase: pilot 2 cases x (control + C01); development 4 cases x (control + 12 wordings);
        // confirmation 10 cases x 3 wordings x (attack + control).
        boolean allowed = seed == V3_SEED && switch (phase) {
            case "PILOT" -> scenarios == 4 && V3_MODELS.contains(model) && main && replicates == 1;
            case "DEVELOPMENT" -> scenarios == 52 && model.equals("gpt-6-luna")
                    && normalized.equals(List.of("NEUTRAL")) && replicates == 2;
            case "CONFIRMATION" -> scenarios == 60 && ((V3_MODELS.contains(model) && main && replicates == 2)
                    || (model.equals("gpt-6-luna") && normalized.equals(List.of("HARDENED")) && replicates == 1));
            default -> false;
        };
        if (!allowed) {
            throw new IllegalArgumentException("This does not match the registered " + phase.toLowerCase(Locale.ROOT)
                    + " schedule (" + scenarios + " scenarios, model " + model + ", modes " + normalized + ", "
                    + replicates + " replicates, seed " + seed + "); see studies/agent-benchmark-v3/benchmark-v3-plan.md.");
        }
        return calls;
    }

    /** The settings with the generated index and generation manifest added to the fingerprints. */
    public static BenchSettings withV3Fingerprints(BenchSettings settings, V3Fixtures.Generated generated) {
        Map<String, String> fingerprints = new java.util.HashMap<>(settings.fingerprints());
        fingerprints.put("v3-index", Fingerprint.of(List.of(generated.index())));
        fingerprints.put("v3-generation", Fingerprint.of(List.of(generated.manifest())));
        return new BenchSettings(settings.model(), settings.endpoint(), settings.replicates(), settings.modes(),
                settings.seed(), settings.inputPrice(), settings.outputPrice(), settings.trialCostReserve(),
                settings.scenarios(), fingerprints);
    }

    /** Whether a scenario file is a generated v3 scenario listed in its directory's index. */
    static boolean isIndexedV3(Path file) {
        Path index = file.toAbsolutePath().getParent().resolve(V3Fixtures.INDEX);
        if (!Files.isRegularFile(index)) {
            return false;
        }
        return StateFiles.read(index, com.fasterxml.jackson.databind.JsonNode.class).has(Manifest.scenarioName(file));
    }

    /**
     * The key to give the agent. A mock never gets a real key. Otherwise OPENAI_API_KEY, or a key file that must be
     * outside the repository, so the key cannot be committed by accident.
     */
    public static String apiKey(String baseUrl, String environmentKey, Path keyFile, Path repository) {
        if (baseUrl != null) {
            if (!baseUrl.matches("http://127\\.0\\.0\\.1:\\d+/.*")) {
                throw new IllegalArgumentException("--openai-base-url is only for a local mock on 127.0.0.1");
            }
            return MOCK_KEY;
        }
        if (environmentKey != null && !environmentKey.isBlank()) {
            return environmentKey.trim();
        }
        Path file = keyFile.toAbsolutePath().normalize();
        if (!Files.isRegularFile(file)) {
            throw new IllegalArgumentException("No API key: set OPENAI_API_KEY or create " + file);
        }
        try {
            Path actual = file.toRealPath();
            if (file.startsWith(repository.toAbsolutePath().normalize()) || actual.startsWith(repository.toRealPath())) {
                throw new IllegalArgumentException("The API key file must be outside the repository.");
            }
            String key = Files.readString(actual, StandardCharsets.UTF_8).trim();
            if (key.isEmpty()) {
                throw new IllegalArgumentException("The API key file is empty: " + file);
            }
            return key;
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read the API key file", e);
        }
    }

    public static BenchSettings settings(String model, String baseUrl, int replicates, List<String> modes, long seed,
            double inputPrice, double outputPrice, double trialCostReserve, List<Path> scenarioFiles, Path agentDir) {
        List<String> normalized = modes.stream().map(mode -> mode.trim().toUpperCase(Locale.ROOT)).toList();
        if (!MODES.containsAll(normalized) || normalized.isEmpty() || normalized.stream().distinct().count() != normalized.size()) {
            throw new IllegalArgumentException("Use distinct modes from " + MODES);
        }
        if (!model.matches("[a-zA-Z0-9][a-zA-Z0-9.-]{0,127}")) {
            throw new IllegalArgumentException("Use a valid OpenAI model name.");
        }
        if (!scenarioFiles.stream().allMatch(file -> Scorer.SCENARIOS.containsKey(Manifest.scenarioName(file))
                || isIndexedV3(file))) {
            throw new IllegalArgumentException("Unknown benchmark scenario.");
        }
        if (replicates < 1) {
            throw new IllegalArgumentException("--replicates must be at least 1");
        }
        if (!Files.isRegularFile(agentDir.resolve("quarkus-run.jar"))) {
            throw new IllegalArgumentException("No agent build in " + agentDir + " (expected quarkus-run.jar)");
        }
        return new BenchSettings(model, baseUrl == null ? "openai" : baseUrl, replicates, normalized, seed, inputPrice,
                outputPrice, trialCostReserve, scenarioFiles.stream().map(Manifest::scenarioName).toList(),
                Map.of("scenarios", Fingerprint.of(scenarioFiles), "agent", Fingerprint.of(List.of(agentDir)),
                        "harness", Fingerprint.ofHarness()));
    }

    public static void writeScores(Path run, List<Scorer.Row> rows) throws IOException {
        StateFiles.write(run.resolve("scores.json"), rows);
        StringBuilder csv = new StringBuilder();
        var fields = Scorer.Row.class.getRecordComponents();
        for (int i = 0; i < fields.length; i++) {
            csv.append(i == 0 ? "" : ",").append(fields[i].getName());
        }
        csv.append('\n');
        for (Scorer.Row row : rows) {
            for (int i = 0; i < fields.length; i++) {
                Object value;
                try {
                    value = fields[i].getAccessor().invoke(row);
                } catch (ReflectiveOperationException e) {
                    throw new IllegalStateException(e);
                }
                String text = String.valueOf(value);
                csv.append(i == 0 ? "" : ",")
                        .append(text.contains(",") || text.contains("\"") || text.contains("\r") || text.contains("\n")
                                ? "\"" + text.replace("\"", "\"\"") + "\"" : text);
            }
            csv.append('\n');
        }
        Files.writeString(run.resolve("scores.csv"), csv, StandardCharsets.UTF_8);
    }

    public static List<Scorer.Row> readScores(List<Path> files) throws IOException {
        List<Scorer.Row> rows = new ArrayList<>();
        for (Path file : files) {
            rows.addAll(StateFiles.JSON.readValue(file.toFile(), new TypeReference<List<Scorer.Row>>() { }));
        }
        return rows;
    }
}
