package io.github.mostavassoli.streamjack.outbox;

import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

/** Test-only entrypoint. A request is invoked once with its id; no HTTP server or request retry. */
public final class OutboxChild {

    static final int WAIT_SECONDS = 90;
    static final String ACKS = "all";
    static final boolean IDEMPOTENCE = true;

    enum Mode { DB_FIRST, KAFKA_FIRST, OUTBOX, RELAY }

    enum Point { AFTER_COMMIT, AFTER_ACK, AFTER_INSERTS }

    private OutboxChild() {
    }

    public static void main(String[] args) throws Exception {
        Mode mode = Mode.valueOf(args[0]);
        var child = new OutboxChild();
        try (Connection db = connect(env("OUTBOX_DB"), env("OUTBOX_USER"), env("OUTBOX_PASSWORD"),
                env("OUTBOX_SCHEMA"))) {
            if (mode == Mode.RELAY) {
                child.relay(db);
            } else {
                child.request(db, mode, args[1]);
            }
        }
    }

    private void request(Connection db, Mode mode, String id) throws Exception {
        db.setAutoCommit(false);
        insert(db, "INSERT INTO business (event_id) VALUES (?)", id);
        switch (mode) {
            case DB_FIRST -> {
                db.commit();
                pause(Point.AFTER_COMMIT, id, null);
                try (var producer = producer()) {
                    send(producer, id);
                }
            }
            case KAFKA_FIRST -> {
                try (var producer = producer()) {
                    var ack = send(producer, id);
                    pause(Point.AFTER_ACK, id, ack);
                    db.commit();
                }
            }
            case OUTBOX -> {
                insert(db, "INSERT INTO outbox (event_id) VALUES (?)", id);
                pause(Point.AFTER_INSERTS, id, null);
                db.commit();
                pause(Point.AFTER_COMMIT, id, null);
            }
            case RELAY -> throw new IllegalArgumentException("Relay does not take requests");
        }
    }

    private void relay(Connection db) throws Exception {
        // JDBC auto-commit gives each select a fresh read and each update its own commit.
        try (var producer = producer();
                var next = db.prepareStatement("SELECT event_id FROM outbox WHERE NOT sent ORDER BY event_id LIMIT 1");
                var mark = db.prepareStatement("UPDATE outbox SET sent = true WHERE event_id = ? AND NOT sent")) {
            while (true) {
                String id;
                try (var rows = next.executeQuery()) {
                    if (!rows.next()) {
                        System.out.println("DRAINED");
                        return;
                    }
                    id = rows.getString(1);
                }
                var ack = send(producer, id);
                pause(Point.AFTER_ACK, id, ack);
                System.out.printf("ACK %s %s %d %d%n", id, ack.topic(), ack.partition(), ack.offset());
                mark.setString(1, id);
                if (mark.executeUpdate() != 1) {
                    throw new IllegalStateException("Expected to mark one row for " + id);
                }
            }
        }
    }

    static Connection connect(String url, String user, String password, String schema) throws SQLException {
        Properties props = new Properties();
        props.setProperty("user", user);
        props.setProperty("password", password);
        props.setProperty("currentSchema", schema);
        props.setProperty("connectTimeout", "10");
        props.setProperty("socketTimeout", "30");
        return DriverManager.getConnection(url, props);
    }

    private static void insert(Connection db, String sql, String id) throws SQLException {
        try (var statement = db.prepareStatement(sql)) {
            statement.setString(1, id);
            statement.executeUpdate();
        }
    }

    private static KafkaProducer<String, String> producer() {
        return new KafkaProducer<>(Map.of("bootstrap.servers", env("OUTBOX_KAFKA"), "acks", ACKS,
                "enable.idempotence", IDEMPOTENCE), new StringSerializer(), new StringSerializer());
    }

    private static RecordMetadata send(KafkaProducer<String, String> producer, String id) throws Exception {
        return producer.send(new ProducerRecord<>(env("OUTBOX_TOPIC"), 0, id, id))
                .get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    private static void pause(Point point, String id, RecordMetadata ack) throws IOException {
        if (!point.name().equals(System.getenv("OUTBOX_POINT"))) {
            return;
        }
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", Integer.parseInt(env("OUTBOX_BARRIER"))),
                    WAIT_SECONDS * 1000);
            var report = new DataOutputStream(socket.getOutputStream());
            report.writeUTF(point.name());
            report.writeUTF(id);
            report.writeLong(ProcessHandle.current().pid());
            report.writeBoolean(ack != null);
            if (ack != null) {
                report.writeUTF(ack.topic());
                report.writeInt(ack.partition());
                report.writeLong(ack.offset());
            }
            report.flush();
            // The parent never releases this barrier. Even EOF or an unexpected byte must not allow progress.
            socket.getInputStream().read();
            throw new IOException("Crash barrier closed without a process kill");
        }
    }

    private static String env(String name) {
        return java.util.Objects.requireNonNull(System.getenv(name), name);
    }
}
