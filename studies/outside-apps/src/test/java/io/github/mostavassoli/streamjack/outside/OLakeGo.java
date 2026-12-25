package io.github.mostavassoli.streamjack.outside;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/** Unchanged OLake Kafka CLI with a local Iceberg JDBC catalog and S3-compatible warehouse. */
final class OLakeGo implements App {
    private static final String POSTGRES = "postgres:17.12-alpine"
            + "@sha256:f9cf3e1f0066f0eb0c48707d864f0ac5941e9ff454a072077d97a4d278d07d73";
    private static final String MINIO = "olakego/minio:RELEASE.2025-04-03T14-56-28Z"
            + "@sha256:9c2530018d190f1794e6a409845c854ce6e1202ebf1b316552dff4c37822d185";
    private static final String MC = "olakego/mc:RELEASE.2025-04-03T17-07-56Z"
            + "@sha256:1f8f0170a4ba53b4a4c7c4f3f1f71af0b539a4567ba1e4357d58edf38b7afa49";
    private static final String USER = "streamjack";
    private static final String PASSWORD = "synthetic-local-only";
    private static final int PARTITIONS = 2;
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final List<Message> INPUT = IntStream.rangeClosed(1, 40)
            .mapToObj(index -> new Message("m" + index, "{\"id\":\"m" + index + "\",\"marker\":\"value-" + index + "\"}"))
            .toList();

    @Override
    public String name() {
        return "olake-go";
    }

    @Override
    public List<String> imageTargets() {
        return List.of("app", "reader");
    }

    @Override
    public int inputPartitions() {
        return PARTITIONS;
    }

    @Override
    public boolean bounded() {
        return true;
    }

    @Override
    public List<String> otherTopics() {
        return List.of();
    }

    @Override
    public void startServices(Names names, Harness harness) throws Exception {
        harness.startService("catalog", List.of("--user", "postgres", "--env", "POSTGRES_USER=" + USER,
                "--env", "POSTGRES_PASSWORD=" + PASSWORD, "--env", "POSTGRES_DB=iceberg"), List.of(POSTGRES),
                ".*listening on IPv4 address.*");
        harness.startService("minio", List.of("--env", "MINIO_ROOT_USER=" + USER, "--env",
                "MINIO_ROOT_PASSWORD=" + PASSWORD), List.of(MINIO, "server", "/data"), ".*API:.*9000.*");
        harness.runHelper(List.of("--env", "MC_HOST_storage=http://" + USER + ":" + PASSWORD + "@minio:9000"),
                List.of(MC, "--config-dir", "/tmp/mc", "mb", "--ignore-existing", "storage/warehouse"));
    }

    @Override
    public List<String> options(Names names) {
        // The app, catalog and object store have a combined limit of 4 GiB.
        return List.of("--memory", "3g", "--env", "TELEMETRY_DISABLED=true", "--entrypoint", "/bin/sh");
    }

    @Override
    public List<String> imageAndCommand(Names names) {
        return List.of(Docker.appImage(name(), "app"), "/home/sync.sh");
    }

    @Override
    public void prepare(String container, Names names) throws Exception {
        var source = Map.of("bootstrap_servers", names.bootstrap(), "consumer_group_id", names.group(),
                "protocol", Map.of("security_protocol", "PLAINTEXT"), "topic_pattern", "^" + names.input() + "$",
                "threads_equal_total_partitions", true);
        var writer = Map.ofEntries(Map.entry("arrow_writes", false), Map.entry("aws_access_key", USER),
                Map.entry("aws_secret_key", PASSWORD), Map.entry("aws_region", "us-east-1"),
                Map.entry("catalog_type", "jdbc"), Map.entry("iceberg_db", "olake_iceberg"),
                Map.entry("iceberg_s3_path", "s3a://warehouse"), Map.entry("jdbc_url", "jdbc:postgresql://catalog:5432/iceberg"),
                Map.entry("jdbc_username", USER), Map.entry("jdbc_password", PASSWORD),
                Map.entry("s3_endpoint", "http://minio:9000"), Map.entry("s3_use_ssl", false), Map.entry("s3_path_style", true));
        var stream = Map.of("stream_name", names.input(), "normalization", false, "append_mode", true,
                "destination_database", "olake_iceberg", "destination_table", "records");
        Docker.copyInto(container, "/config/source.json", JSON.writeValueAsString(source));
        Docker.copyInto(container, "/config/destination.json", JSON.writeValueAsString(Map.of("type", "ICEBERG",
                "writer", writer)));
        Docker.copyInto(container, "/config/selection.json", JSON.writeValueAsString(Map.of("selected_streams",
                Map.of("topics", List.of(stream)))));
    }

    @Override
    public List<Message> messages() {
        return INPUT;
    }

    @Override
    public Duration pace() {
        return Duration.ZERO;
    }

    @Override
    public Duration quiet() {
        return Duration.ofSeconds(2);
    }

    @Override
    public Duration patience() {
        return Duration.ofMinutes(4);
    }

    @Override
    public Map<String, Integer> results(Names names, Harness harness) throws Exception {
        if (catalogQuery(harness, "SELECT to_regclass('iceberg_tables')").isEmpty()) {
            return Map.of();
        }
        String metadata = catalogQuery(harness, "SELECT metadata_location FROM iceberg_tables"
                + " WHERE table_namespace='olake_iceberg' AND table_name='records'");
        if (metadata.isEmpty()) {
            return Map.of();
        }
        var output = harness.runHelper(List.of(), List.of(Docker.appImage(name(), "reader"), metadata));
        var results = new HashMap<String, Integer>();
        var indices = new HashMap<String, Integer>();
        for (int index = 0; index < INPUT.size(); index++) {
            indices.put(INPUT.get(index).key(), index);
        }
        for (var line : output.lines().toList()) {
            var row = JSON.readTree(line);
            var id = row.path("id").asText();
            Integer index = indices.get(id);
            if (index == null || !("value-" + (index + 1)).equals(row.path("marker").asText())
                    || !Base64.getEncoder().encodeToString(id.getBytes(StandardCharsets.UTF_8))
                            .equals(row.path("_kafka_key").asText())
                    || row.path("_kafka_partition").asLong(-1) != index % PARTITIONS
                    || row.path("_kafka_offset").asLong(-1) != index / PARTITIONS) {
                throw new IllegalStateException("Iceberg row did not match a test record: " + row);
            }
            results.merge(id, 1, Integer::sum);
        }
        return results;
    }

    @Override
    public List<String> problems(Harness.Run run) {
        return Stream.concat(run.lost().stream(), run.repeated().stream()).toList();
    }

    private static String catalogQuery(Harness harness, String sql) throws Exception {
        return harness.execute("catalog", List.of("--env", "PGOPTIONS=-c default_transaction_read_only=on"),
                List.of("psql", "-XAtq", "--set=ON_ERROR_STOP=1", "--username=" + USER, "--dbname=iceberg", "--command", sql));
    }
}
