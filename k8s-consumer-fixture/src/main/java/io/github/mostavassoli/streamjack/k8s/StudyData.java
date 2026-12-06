package io.github.mostavassoli.streamjack.k8s;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;

import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

final class StudyData {
    static final ObjectMapper JSON = new ObjectMapper();
    static final List<String> IDS = List.of("primer", "target", "tail");
    static final long EARLY_WORK_MS = 5_000;
    static final long LATE_WORK_MS = 10_000;
    static final Duration IO = Duration.ofSeconds(5);

    record Row(String stage, String id, long offset, String attempt, String podUid, String containerId) {}
    record Input(String key, String value, long offset) {}
    record Source(long begin, long end, List<Input> records) {}
    record Snapshot(List<Row> rows, Long next, String groupState, List<Map<String, Object>> members) {}

    static String trial(String value) {
        if (!value.matches("(graceful_early|forced_early|forced_late)_(0[1-9]|10)")) {
            throw new IllegalArgumentException("Invalid trial ID");
        }
        return value;
    }

    static Connection db() throws Exception {
        return DriverManager.getConnection("jdbc:postgresql://ledger:5432/postgres?connectTimeout=5&socketTimeout=5",
                "postgres", "synthetic-study-only");
    }

    static Properties kafka() {
        var properties = new Properties();
        properties.put("bootstrap.servers", "study-kafka-bootstrap:9092");
        properties.put("request.timeout.ms", "5000");
        properties.put("default.api.timeout.ms", "5000");
        return properties;
    }

    static KafkaConsumer<String, String> consumer(String group, String client) {
        var p = kafka();
        p.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        p.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        p.put("enable.auto.commit", "false");
        p.put("auto.offset.reset", "earliest"); // Only for the empty original group; no reset operation in recovery.
        p.put("client.id", client);
        if (group != null) {
            p.put("group.id", group);
            p.put("group.protocol", "classic");
            p.put("partition.assignment.strategy", "org.apache.kafka.clients.consumer.RangeAssignor");
            p.put("session.timeout.ms", "10000");
            p.put("heartbeat.interval.ms", "3000");
            p.put("max.poll.interval.ms", "120000");
            p.put("max.poll.records", "1");
            if (client.startsWith("replacement-")) {
                p.put("auto.offset.reset", "none");
            }
        }
        return new KafkaConsumer<>(p);
    }

    static List<Input> prepare(String trial, Admin admin) throws Exception {
        var topic = new NewTopic(trial, 1, (short) 1).configs(Map.of("cleanup.policy", "delete"));
        admin.createTopics(List.of(topic)).all().get(10, TimeUnit.SECONDS);
        try (var db = db(); var sql = db.createStatement()) {
            sql.execute("CREATE SCHEMA " + trial);
            sql.execute("CREATE TABLE " + trial + ".ledger (seq bigint GENERATED ALWAYS AS IDENTITY,"
                    + " stage text NOT NULL, record_id text NOT NULL, kafka_offset bigint NOT NULL, attempt text NOT NULL,"
                    + " pod_uid text NOT NULL, container_id text NOT NULL, PRIMARY KEY (stage, attempt))");
            sql.execute("CREATE INDEX ON " + trial + ".ledger (record_id)");
            sql.execute("CREATE TABLE " + trial + ".gate (role text PRIMARY KEY, pod_uid text, container_id text)");
        }
        var p = kafka();
        p.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        p.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        p.put("acks", "all");
        p.put("enable.idempotence", "true");
        var acks = new ArrayList<Input>();
        try (var producer = new KafkaProducer<String, String>(p)) {
            for (String id : IDS) {
                var ack = producer.send(new ProducerRecord<>(trial, 0, id, id)).get(10, TimeUnit.SECONDS);
                acks.add(new Input(id, id, ack.offset()));
            }
        }
        return acks;
    }

    static void release(String trial, String role, String uid, String container) throws Exception {
        if (!List.of("original", "replacement").contains(role) || !uid.matches("[0-9a-f-]{36}")
                || !container.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Invalid gate identity");
        }
        try (var db = db(); var sql = db.prepareStatement("INSERT INTO " + trial + ".gate VALUES (?, ?, ?)")) {
            sql.setString(1, role);
            sql.setString(2, uid);
            sql.setString(3, container);
            sql.executeUpdate();
        }
    }

    static Snapshot snapshot(String trial, Admin admin) throws Exception {
        var rows = new ArrayList<Row>();
        try (var db = db(); var sql = db.createStatement();
             var r = sql.executeQuery("SELECT stage, record_id, kafka_offset, attempt, pod_uid, container_id FROM "
                     + trial + ".ledger ORDER BY seq")) {
            while (r.next()) {
                rows.add(new Row(r.getString(1), r.getString(2), r.getLong(3), r.getString(4),
                        r.getString(5), r.getString(6)));
            }
        }
        var committed = admin.listConsumerGroupOffsets(trial).partitionsToOffsetAndMetadata()
                .get(5, TimeUnit.SECONDS).get(new TopicPartition(trial, 0));
        var group = admin.describeConsumerGroups(List.of(trial)).describedGroups().get(trial)
                .get(5, TimeUnit.SECONDS);
        var members = new ArrayList<Map<String, Object>>();
        for (var member : group.members()) {
            members.add(Map.of("memberId", member.consumerId(), "clientId", member.clientId(),
                    "host", member.host(), "partitions", member.assignment().topicPartitions().toString()));
        }
        return new Snapshot(rows, committed == null ? null : committed.offset(), group.groupState().toString(), members);
    }

    static Source source(String trial) {
        try (var reader = consumer(null, "independent-reader")) {
            var tp = new TopicPartition(trial, 0);
            var partitions = List.of(tp);
            var begin = reader.beginningOffsets(partitions, IO).get(tp);
            var end = reader.endOffsets(partitions, IO).get(tp);
            reader.assign(partitions);
            reader.seek(tp, begin);
            var records = new ArrayList<Input>();
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (reader.position(tp, IO) < end) {
                if (System.nanoTime() >= deadline) {
                    throw new IllegalStateException("Independent source read did not reach captured end");
                }
                for (var r : reader.poll(Duration.ofMillis(200))) {
                    if (r.offset() < end) {
                        records.add(new Input(r.key(), r.value(), r.offset()));
                    }
                }
            }
            return new Source(begin, end, records);
        }
    }

    static void insert(Connection db, String trial, Row row) throws Exception {
        try (var sql = db.prepareStatement("INSERT INTO " + trial
                + ".ledger(stage, record_id, kafka_offset, attempt, pod_uid, container_id) VALUES (?, ?, ?, ?, ?, ?)")) {
            sql.setString(1, row.stage());
            sql.setString(2, row.id());
            sql.setLong(3, row.offset());
            sql.setString(4, row.attempt());
            sql.setString(5, row.podUid());
            sql.setString(6, row.containerId());
            sql.executeUpdate(); // Each stage commits independently via JDBC autocommit.
        }
    }

    static Map<String, String> parameters(String query) {
        var result = new HashMap<String, String>();
        if (query != null) {
            for (var part : query.split("&")) {
                var pair = part.split("=", 2);
                result.put(pair[0], pair[1]);
            }
        }
        return result;
    }

    private StudyData() {}
}
