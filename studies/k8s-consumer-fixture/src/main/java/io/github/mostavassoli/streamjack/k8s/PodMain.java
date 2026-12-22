package io.github.mostavassoli.streamjack.k8s;

import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.net.InetSocketAddress;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static io.github.mostavassoli.streamjack.k8s.StudyData.*;

/** Java is PID 1; the shutdown hook signals the consumer thread and never calls Kafka itself. */
public final class PodMain {
    private static void mark(String message) {
        System.out.println(Instant.now() + " STUDY " + message);
        System.out.flush();
    }

    public static void main(String[] args) throws Exception {
        if (args[0].equals("observer")) {
            observe();
        } else {
            consume(trial(System.getenv("TRIAL")), System.getenv("ROLE"), System.getenv("POD_UID"));
        }
    }

    private static void observe() throws Exception {
        // Never advertised by a Service: only the driver connects through kubectl port-forward.
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 8080), 0);
        var admin = Admin.create(kafka());
        server.createContext("/", exchange -> {
            byte[] body;
            int status = 200;
            try {
                String path = exchange.getRequestURI().getPath();
                var p = parameters(exchange.getRequestURI().getRawQuery());
                String id = path.equals("/health") ? null : trial(p.getOrDefault("trial", ""));
                var result = switch (path) {
                    case "/health" -> Map.of("observerJava", System.getProperty("java.runtime.version"));
                    case "/prepare" -> prepare(id, admin);
                    case "/snapshot" -> snapshot(id, admin);
                    case "/source" -> source(id);
                    case "/release" -> {
                        release(id, p.get("role"), p.get("uid"), p.get("container"));
                        yield Map.of("released", p.get("role"));
                    }
                    default -> throw new IllegalArgumentException("Unknown observer operation");
                };
                body = JSON.writeValueAsBytes(result);
            } catch (Exception e) {
                status = 500;
                body = JSON.writeValueAsBytes(Map.of("error", e.toString()));
            }
            exchange.sendResponseHeaders(status, body.length);
            try (var out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        server.start();
    }

    private static void consume(String trial, String role, String uid) throws Exception {
        var stop = new CountDownLatch(1);
        var done = new CountDownLatch(1);
        var admission = new Object();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            synchronized (admission) {
                mark("SIGTERM");
                stop.countDown();
            }
            try {
                done.await();
            } catch (InterruptedException e) {
                Runtime.getRuntime().halt(1);
            }
            // HotSpot otherwise returns 143 for SIGTERM even when its hooks finish normally.
            Runtime.getRuntime().halt(exitCode);
        }, "sigterm"));
        try {
            runConsumer(trial, role, uid, stop, admission);
            exitCode = 0;
        } catch (Exception e) {
            e.printStackTrace(System.err);
            throw e;
        } finally {
            done.countDown();
        }
    }

    private static void runConsumer(String trial, String role, String uid, CountDownLatch stop, Object admission)
            throws Exception {
        try (var db = db()) {
            String container = awaitGate(db, trial, role, uid, stop);
            if (container == null) {
                return;
            }
            mark("SUBSCRIBE " + role + " " + uid + " " + container);
            var consumer = consumer(trial, role + "-" + uid);
            try {
                consumer.subscribe(List.of(trial), new ConsumerRebalanceListener() {
                    @Override
                    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                        mark("ASSIGNED " + partitions);
                    }

                    @Override
                    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                        mark("REVOKED " + partitions);
                    }

                    @Override
                    public void onPartitionsLost(Collection<TopicPartition> partitions) {
                        mark("LOST " + partitions);
                    }
                });
                while (stop.getCount() != 0) {
                    for (var r : consumer.poll(Duration.ofMillis(200))) {
                        var start = new Row("start", r.value(), r.offset(), UUID.randomUUID().toString(), uid, container);
                        synchronized (admission) {
                            if (stop.getCount() == 0) {
                                break;
                            }
                            insert(db, trial, start);
                            mark("START " + start.id() + " " + start.offset() + " " + start.attempt());
                        }
                        boolean pause = role.equals("original") && r.key().equals("target");
                        if (pause && !trial.startsWith("forced_late")) {
                            barrier("early", stop);
                        }
                        Thread.sleep(EARLY_WORK_MS);
                        insert(db, trial, stage(start, "effect"));
                        if (pause && trial.startsWith("forced_late")) {
                            barrier("late", stop);
                        }
                        Thread.sleep(LATE_WORK_MS);
                        insert(db, trial, stage(start, "finish"));
                        long next = r.offset() + 1;
                        consumer.commitSync(Map.of(new TopicPartition(r.topic(), r.partition()), new OffsetAndMetadata(next)), IO);
                        mark("COMMIT_ACK " + next);
                    }
                }
            } finally {
                consumer.close(CloseOptions.timeout(IO));
                mark("CLOSE_RETURNED");
            }
        }
    }

    private static volatile int exitCode = 1;

    private static Row stage(Row start, String stage) {
        return new Row(stage, start.id(), start.offset(), start.attempt(), start.podUid(), start.containerId());
    }

    private static void barrier(String phase, CountDownLatch stop) throws InterruptedException {
        mark("BARRIER " + phase);
        stop.await(); // The shutdown hook is the sole barrier release.
        mark("BARRIER_OPEN " + phase);
    }

    private static String awaitGate(Connection db, String trial, String role, String uid, CountDownLatch stop)
            throws Exception {
        try (var lookup = db.prepareStatement("SELECT container_id FROM " + trial + ".gate WHERE role=? AND pod_uid=?")) {
            lookup.setString(1, role);
            lookup.setString(2, uid);
            mark("GATE_WAIT " + role);
            while (stop.getCount() != 0) {
                try (var result = lookup.executeQuery()) {
                    if (result.next()) {
                        return result.getString(1);
                    }
                }
                stop.await(100, TimeUnit.MILLISECONDS);
            }
            return null;
        }
    }

    private PodMain() {}
}
