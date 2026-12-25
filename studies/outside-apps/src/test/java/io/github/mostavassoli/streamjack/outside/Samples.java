package io.github.mostavassoli.streamjack.outside;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

/** Our own apps with known answers, to test the harness before any outside app. */
record Samples(String mode, int messageCount, boolean bounded) implements App {
    static final App SAFE = new Samples("safe", 6, false);
    static final App EARLY = new Samples("early", 6, false);
    static final App TIMER = new Samples("timer", 24, false);
    /** The same two apps, but they exit at the end of the input, like OLake. */
    static final App SAFE_ONCE = new Samples("safe", 6, true);
    static final App EARLY_ONCE = new Samples("early", 6, true);

    @Override
    public String name() {
        return bounded ? mode + "-once" : mode;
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
    public List<String> imageAndCommand(Names names) {
        var args = new ArrayList<>(List.of(mode, names.bootstrap(), names.input(), names.topic("out"), names.group()));
        if (bounded) {
            args.add("once");
        }
        return Docker.tool(SampleApp.class, args);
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

    /** For an app that exits, this covers the whole run and not only a missing result. */
    @Override
    public Duration patience() {
        return Duration.ofSeconds(bounded ? 60 : 20);
    }

    @Override
    public Map<String, Integer> results(Names names, Harness harness) {
        var results = new HashMap<String, Integer>();
        harness.read(names.topic("out")).forEach(message -> results.merge(message.key(), 1, Integer::sum));
        return results;
    }
}
