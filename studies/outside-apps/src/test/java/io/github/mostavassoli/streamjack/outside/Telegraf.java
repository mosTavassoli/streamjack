package io.github.mostavassoli.streamjack.outside;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/** See {@code apps/telegraf/check.md}. */
final class Telegraf implements App {
    @Override
    public String name() {
        return "telegraf";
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
        harness.startService("recorder", List.of(), Docker.tool(HttpRecorder.class, List.of()), "READY");
    }

    @Override
    public List<String> options(Names names) {
        return List.of("--env", "BOOTSTRAP=" + names.bootstrap(), "--env", "INPUT=" + names.input(), "--env",
                "GROUP=" + names.group());
    }

    @Override
    public List<String> imageAndCommand(Names names) {
        return List.of(Docker.appImage(name()));
    }

    /** One metric per message, already in the exact form in which Telegraf must send it on. */
    @Override
    public List<Message> messages() {
        return IntStream.rangeClosed(1, 32).mapToObj(one -> new Message("m" + one,
                "payment,id=m" + one + " amount=" + one + "i " + (1_700_000_000L + one) + "000000000")).toList();
    }

    /** Telegraf sends every 10 seconds, so this gives about six commits. */
    @Override
    public Duration pace() {
        return Duration.ofSeconds(2);
    }

    @Override
    public Duration quiet() {
        return Duration.ofSeconds(15);
    }

    @Override
    public Duration patience() {
        return Duration.ofSeconds(60);
    }

    @Override
    public Map<String, Integer> results(Names names, Harness harness) throws Exception {
        var expected = messages().stream().collect(Collectors.toMap(message -> "GOT " + message.value(), Message::key));
        var results = new HashMap<String, Integer>();
        harness.serviceLog("recorder").lines().filter(expected::containsKey)
                .forEach(line -> results.merge(expected.get(line), 1, Integer::sum));
        return results;
    }
}
