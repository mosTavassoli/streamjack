package io.github.mostavassoli.streamjack.outside;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/** See {@code apps/svix-bridge/check.md}. Only the bridge is killed, not the Svix server that it calls. */
final class SvixBridge implements App {
    private static final String SERVER = "svix/svix-server:v1.105.0"
            + "@sha256:f6f562e4a5da5203ed7e974ff40f1764411f71c72b9bbe42101d809eddf7fee0";
    /** Writes down every database statement and server step, to explain a result. Not used in the counted runs. */
    private static final boolean TRACE = Boolean.getBoolean("outside.trace");
    private String token;

    @Override
    public String name() {
        return "svix-bridge";
    }

    @Override
    public int inputPartitions() {
        return 2;
    }

    @Override
    public List<String> otherTopics() {
        return List.of();
    }

    @Override
    public void startServices(Names names, Harness harness) throws Exception {
        harness.startService("database", List.of("--user", "postgres", "--env", "POSTGRES_PASSWORD=synthetic"),
                TRACE ? List.of("postgres:17.12-alpine", "-c", "log_statement=all", "-c", "log_disconnections=on",
                        "-c", "log_line_prefix=%m|%p|") : List.of("postgres:17.12-alpine"),
                ".*listening on IPv4 address.*");
        harness.startService("svix", List.of("--env", "WAIT_FOR=true", "--env",
                        "SVIX_DB_DSN=postgresql://postgres:synthetic@database/postgres", "--env", "SVIX_QUEUE_TYPE=memory",
                        "--env", "SVIX_LOG_LEVEL=" + (TRACE ? "trace" : "info"), "--env",
                        "SVIX_JWT_SECRET=synthetic-secret-for-this-test-only"), List.of(SERVER),
                ".*Background migration completed.*");
        token = Arrays.stream(harness.execute("svix", List.of(), List.of("svix-server", "jwt", "generate")).split("\\s+"))
                .filter(word -> word.startsWith("eyJ")).findFirst().orElseThrow();
        // The database container has a small HTTP client. Without double quotes (042), which Windows would remove.
        harness.execute("database", List.of("--env", "TOKEN=" + token), List.of("sh", "-c",
                "printf '{\\042name\\042:\\042shop\\042,\\042uid\\042:\\042shop\\042}' > /tmp/app.json"
                        + " && wget -q -O - --header Authorization:\\ Bearer\\ $TOKEN"
                        + " --header Content-Type:\\ application/json --post-file /tmp/app.json"
                        + " http://svix:8071/api/v1/app/"));
    }

    @Override
    public List<String> options(Names names) {
        return List.of("--env", "BOOTSTRAP=" + names.bootstrap(), "--env", "INPUT=" + names.input(), "--env",
                "GROUP=" + names.group(), "--env", "SVIX_TOKEN=" + token);
    }

    @Override
    public List<String> imageAndCommand(Names names) {
        return List.of(Docker.appImage(name()));
    }

    @Override
    public List<Message> messages() {
        return IntStream.rangeClosed(1, 300).mapToObj(one -> new Message("m" + one, "{\"appId\":\"shop\",\"message\":"
                + "{\"eventType\":\"payment.done\",\"payload\":{\"id\":\"m" + one + "\"}}}")).toList();
    }

    /** Fast, so that the bridge is busy when it is killed. It commits after every record. */
    @Override
    public Duration pace() {
        return Duration.ofMillis(5);
    }

    @Override
    public Duration quiet() {
        return Duration.ofSeconds(10);
    }

    /** Longer than the five minutes after which the Svix server cleans up an unfinished request. */
    @Override
    public Duration patience() {
        return Duration.ofSeconds(400);
    }

    /** Counts the messages that the Svix server stored. */
    @Override
    public Map<String, Integer> results(Names names, Harness harness) throws Exception {
        var results = new HashMap<String, Integer>();
        harness.execute("database", List.of(), List.of("psql", "--username=postgres", "--tuples-only", "--no-align",
                        "--command", "SELECT convert_from(payload, 'UTF8')::json->>'id' FROM messagecontent")).lines()
                .filter(id -> !id.isBlank()).forEach(id -> results.merge(id, 1, Integer::sum));
        return results;
    }

    /** The bridge has a guard against double messages after a crash, so a double one is wrong here. */
    @Override
    public List<String> problems(Harness.Run run) {
        return Stream.concat(run.lost().stream(), run.repeated().stream()).toList();
    }
}
