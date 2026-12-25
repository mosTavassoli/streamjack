package io.github.mostavassoli.streamjack.outside;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

/** See {@code apps/redpanda-connect/check.md}. */
final class RedpandaConnect implements App {
    @Override
    public String name() {
        return "redpanda-connect";
    }

    @Override
    public int inputPartitions() {
        return 2;
    }

    @Override
    public List<String> otherTopics() {
        return List.of("out");
    }

    @Override
    public List<String> options(Names names) {
        return List.of("--env", "BOOTSTRAP=" + names.bootstrap(), "--env", "INPUT=" + names.input(), "--env",
                "OUTPUT=" + names.topic("out"), "--env", "GROUP=" + names.group());
    }

    @Override
    public List<String> imageAndCommand(Names names) {
        return List.of(Docker.appImage(name()));
    }

    @Override
    public List<Message> messages() {
        return IntStream.rangeClosed(1, 40).mapToObj(one -> new Message("m" + one, "payment " + one)).toList();
    }

    /** It commits every 5 seconds, so this gives about eight commits. */
    @Override
    public Duration pace() {
        return Duration.ofSeconds(1);
    }

    @Override
    public Duration quiet() {
        return Duration.ofSeconds(12);
    }

    @Override
    public Duration patience() {
        return Duration.ofSeconds(60);
    }

    @Override
    public Map<String, Integer> results(Names names, Harness harness) {
        var results = new HashMap<String, Integer>();
        harness.read(names.topic("out")).stream()
                .filter(message -> message.key() != null && message.value().equals("PAYMENT " + message.key().substring(1)))
                .forEach(message -> results.merge(message.key(), 1, Integer::sum));
        return results;
    }
}
