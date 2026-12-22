package io.github.mostavassoli.streamjack.orderedkey;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/**
 * Polls the broker for the group's committed next offset on partition 0, from before the first release until the end
 * of an attempt. Each observation keeps the parent's clock before and after the request, so a violation can be dated
 * against the parent's releases. Every completed observation is kept, so the verdict can be re-checked from the record.
 */
final class OffsetMonitor implements AutoCloseable {

    /** {@code committed} is null while the group has no committed offset. */
    record Observation(long startNanos, long endNanos, Long committed) {
    }

    private final Admin admin;
    private final String group;
    private final TopicPartition partition;
    private final List<Observation> observations = new ArrayList<>();
    private final Thread poller;
    private volatile boolean running = true;
    private Observation latest;

    OffsetMonitor(String bootstrapServers, String group, String topic) {
        this.admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers));
        this.group = group;
        this.partition = new TopicPartition(topic, 0);
        this.poller = new Thread(this::poll, "offset-monitor-" + group);
        this.poller.setDaemon(true);
    }

    void start() {
        poller.start();
    }

    private void poll() {
        while (running) {
            try {
                Observation observation = observe();
                synchronized (this) {
                    observations.add(observation);
                    latest = observation;
                    notifyAll();
                }
                Thread.sleep(100);
            } catch (InterruptedException e) {
                return;
            } catch (Exception e) {
                // A failed request is not an observation; try again.
            }
        }
    }

    /** One request to the broker, dated with the parent's clock. */
    Observation observe() throws Exception {
        long start = System.nanoTime();
        OffsetAndMetadata value = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                .get(10, TimeUnit.SECONDS).get(partition);
        return new Observation(start, System.nanoTime(), value == null ? null : value.offset());
    }

    synchronized List<Observation> observations() {
        return List.copyOf(observations);
    }

    synchronized Observation latest() {
        return latest;
    }

    /**
     * Waits for a fresh observation: one whose request started at or after {@code sinceNanos} (so it cannot straddle
     * an earlier event) and that matches {@code match}.
     */
    synchronized Observation await(Predicate<Long> match, long sinceNanos, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            if (latest != null && latest.startNanos() >= sinceNanos && match.test(latest.committed())) {
                return latest;
            }
            long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remaining <= 0) {
                return null;
            }
            wait(Math.min(remaining, 250));
        }
    }

    /** Stops polling and waits for the poller to finish, so {@link #observations()} is final afterwards. */
    @Override
    public void close() {
        running = false;
        poller.interrupt();
        try {
            poller.join(15_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        admin.close(Duration.ofSeconds(5));
        if (poller.isAlive()) {
            throw new IllegalStateException("the offset monitor did not stop");
        }
    }
}
