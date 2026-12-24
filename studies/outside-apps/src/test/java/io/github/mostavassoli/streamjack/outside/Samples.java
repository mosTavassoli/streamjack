package io.github.mostavassoli.streamjack.outside;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

/** Our own apps with known answers, to test the harness before any outside app. */
record Samples(String name, int messageCount) implements App {
    static final App SAFE = new Samples("safe", 6);
    static final App EARLY = new Samples("early", 6);
    static final App TIMER = new Samples("timer", 24);

    @Override
    public int inputPartitions() {
        return 2;
    }

    @Override
    public List<String> otherTopics() {
        return List.of("out");
    }

    @Override
    public List<String> imageAndCommand(Names names) {
        return Docker.tool(SampleApp.class, List.of(name, names.bootstrap(), names.input(), names.topic("out"),
                names.group()));
    }

    @Override
    public List<Message> messages() {
        return IntStream.rangeClosed(1, messageCount).mapToObj(one -> new Message("r" + one, "r" + one)).toList();
    }

    @Override
    public Duration pace() {
        return Duration.ofMillis(100);
    }

    @Override
    public Duration quiet() {
        return Duration.ofSeconds(4);
    }

    @Override
    public Duration patience() {
        return Duration.ofSeconds(20);
    }

    @Override
    public Map<String, Integer> results(Names names, Harness harness) {
        var results = new HashMap<String, Integer>();
        harness.read(names.topic("out")).forEach(message -> results.merge(message.key(), 1, Integer::sum));
        return results;
    }
}
