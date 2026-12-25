package io.github.mostavassoli.streamjack.outside;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/** See {@code apps/go-zero-looklook/check.md}. Only the service that reads Kafka is killed. */
final class GoZeroLooklook implements App {
    private static final int ORDERS = 30;

    @Override
    public String name() {
        return "go-zero-looklook";
    }

    @Override
    public List<String> imageTargets() {
        return List.of("app", "database");
    }

    /** As in the project's own setup. */
    @Override
    public int inputPartitions() {
        return 1;
    }

    @Override
    public List<String> otherTopics() {
        return List.of();
    }

    @Override
    public void startServices(Names names, Harness harness) throws Exception {
        harness.startService("redis", List.of("--user", "redis"), List.of("redis:6.2.17-alpine"),
                ".*Ready to accept connections.*");
        harness.startService("database", List.of("--user", "mysql", "--memory", "1g", "--env",
                        "MYSQL_ROOT_PASSWORD=synthetic", "--env", "MYSQL_DATABASE=looklook_order"),
                List.of(Docker.appImage(name(), "database"), "--performance-schema=OFF"),
                ".*mysqld: ready for connections.*port: 3306 .*");
        String orders = IntStream.rangeClosed(1, ORDERS).mapToObj(one -> "('" + sn(one) + "',0,0,'2026-01-01','2026-01-02')")
                .collect(Collectors.joining(","));
        sql(harness, "INSERT INTO homestay_order (sn,food_price,homestay_price,live_start_date,live_end_date) VALUES "
                + orders);
        harness.startService("order-rpc", List.of(), List.of(Docker.appImage(name(), "app"), "/app/order-rpc", "-f",
                "/config/order-rpc.yaml"), "Starting rpc server at .*");
    }

    @Override
    public List<String> imageAndCommand(Names names) {
        return List.of(Docker.appImage(name(), "app"), "/app/order-mq", "-f", "/config/order-mq.yaml");
    }

    @Override
    public void prepare(String container, Names names) throws Exception {
        String settings = Files.readString(Path.of(System.getProperty("outside.target")).resolveSibling("apps")
                .resolve(name()).resolve("order-mq.yaml"));
        Docker.copyInto(container, "/config/order-mq.yaml", settings.replace("- BOOTSTRAP", "- " + names.bootstrap())
                .replace("Group: GROUP", "Group: " + names.group()).replace("Topic: INPUT", "Topic: " + names.input()));
    }

    /** The project's own message: this order was paid. */
    @Override
    public List<Message> messages() {
        return IntStream.rangeClosed(1, ORDERS).mapToObj(one -> new Message(sn(one),
                "{\"payStatus\":1,\"orderSn\":\"" + sn(one) + "\"}")).toList();
    }

    @Override
    public Duration pace() {
        return Duration.ofMillis(500);
    }

    @Override
    public Duration quiet() {
        return Duration.ofSeconds(8);
    }

    @Override
    public Duration patience() {
        return Duration.ofSeconds(45);
    }

    /** An order is right if it is paid (state 1) and was changed exactly once (version 1). */
    @Override
    public Map<String, Integer> results(Names names, Harness harness) throws Exception {
        var results = new HashMap<String, Integer>();
        sql(harness, "SELECT sn, trade_state, version FROM homestay_order").lines().map(line -> line.split("\t"))
                .filter(row -> row.length == 3 && row[1].equals("1")).forEach(row ->
                        results.put(row[0], Integer.parseInt(row[2])));
        return results;
    }

    /** Here an order that was changed twice is wrong too. */
    @Override
    public List<String> problems(Harness.Run run) {
        return Stream.concat(run.lost().stream(), run.repeated().stream()).toList();
    }

    private static String sn(int one) {
        return "HSO" + one;
    }

    private static String sql(Harness harness, String statement) throws Exception {
        return harness.execute("database", List.of("--env", "MYSQL_PWD=synthetic"), List.of("mysql", "--user=root",
                "--batch", "--skip-column-names", "looklook_order", "--execute", statement));
    }
}
