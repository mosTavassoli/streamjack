package io.github.mostavassoli.streamjack.consumer;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

record ConsumerConfig(String bootstrap, Topics topics, String group, List<String> start, List<Input> records,
                      Stop stop, Schedule schedule, Duration assignmentTimeout, Duration recoveryTimeout, Duration quiet) {
    private static final String VERSION = "streamjack.dev/v1alpha1";
    private static final int MAX_RECORDS = 1000;
    private static final ObjectMapper YAML = new ObjectMapper(YAMLFactory.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .build()).enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    static ConsumerConfig read(Path file) throws IOException {
        var root = object(YAML.readTree(file.toFile()), "config", "apiVersion", "kind", "spec");
        require(VERSION.equals(text(root.path("apiVersion"), "apiVersion")), "apiVersion must be " + VERSION);
        require("ConsumerTest".equals(text(root.path("kind"), "kind")), "kind must be ConsumerTest");
        var spec = object(root.path("spec"), "spec", "bootstrap", "topics", "group", "commands", "records",
                "stop", "schedule", "timeouts");
        String bootstrap = nonblank(spec.path("bootstrap"), "spec.bootstrap");
        var topics = object(spec.path("topics"), "spec.topics", "input", "output", "dlq");
        var names = new Topics(topic(topics, "input"), topic(topics, "output"), topic(topics, "dlq"));
        require(new HashSet<>(names.all()).size() == 3, "spec.topics must be distinct");
        var group = object(spec.path("group"), "spec.group", "type", "id");
        String groupType = nonblank(group.path("type"), "spec.group.type");
        require(!"share".equals(groupType), "spec.group.type: share is not supported yet");
        require("classic".equals(groupType), "spec.group.type must be classic");
        String groupId = nonblank(group.path("id"), "spec.group.id");
        var commands = object(spec.path("commands"), "spec.commands", "start");
        var start = argv(commands.path("start"), "spec.commands.start");
        var stop = spec.has("stop") ? object(spec.path("stop"), "spec.stop", "command", "timeoutSeconds") : null;
        var stopCommand = stop != null && stop.has("command") ? argv(stop.path("command"), "spec.stop.command")
                : List.<String>of();
        int stopSeconds = stop != null && stop.has("timeoutSeconds")
                ? integer(stop.path("timeoutSeconds"), "spec.stop.timeoutSeconds", 1, 600) : 10;
        var schedule = spec.has("schedule")
                ? object(spec.path("schedule"), "spec.schedule", "stopAfterMillis", "toleranceMillis") : null;
        int delay = schedule != null && schedule.has("stopAfterMillis")
                ? integer(schedule.path("stopAfterMillis"), "spec.schedule.stopAfterMillis", 0, 3_600_000) : 4000;
        int tolerance = schedule != null && schedule.has("toleranceMillis")
                ? integer(schedule.path("toleranceMillis"), "spec.schedule.toleranceMillis", 0, 60_000) : 500;
        var timeouts = spec.has("timeouts")
                ? object(spec.path("timeouts"), "spec.timeouts", "assignmentSeconds", "recoverySeconds", "quietSeconds") : null;
        return new ConsumerConfig(bootstrap, names, groupId, start, inputs(spec.path("records")),
                new Stop(stopCommand, Duration.ofSeconds(stopSeconds)),
                new Schedule(Duration.ofMillis(delay), Duration.ofMillis(tolerance)),
                seconds(timeouts, "assignmentSeconds", 45), seconds(timeouts, "recoverySeconds", 15),
                seconds(timeouts, "quietSeconds", 2));
    }

    private static Duration seconds(JsonNode timeouts, String field, int fallback) {
        return Duration.ofSeconds(timeouts != null && timeouts.has(field)
                ? integer(timeouts.path(field), "spec.timeouts." + field, 1, 600) : fallback);
    }

    private static List<String> argv(JsonNode node, String path) {
        require(node.isArray() && !node.isEmpty(), path + " must be a non-empty argv array");
        var args = new ArrayList<String>();
        String program = nonblank(node.get(0), path + "[0]");
        String lower = program.toLowerCase(java.util.Locale.ROOT);
        require(!lower.endsWith(".bat") && !lower.endsWith(".cmd"), path + "[0] must not be a Windows batch file");
        args.add(program);
        for (int i = 1; i < node.size(); i++) {
            args.add(text(node.get(i), path + "[" + i + "]"));
        }
        return List.copyOf(args);
    }

    private static int integer(JsonNode node, String path, int min, int max) {
        require(node.isIntegralNumber() && node.canConvertToInt() && node.intValue() >= min && node.intValue() <= max,
                path + " must be an integer from " + min + " to " + max);
        return node.intValue();
    }

    private static List<Input> inputs(JsonNode records) {
        require(records.isArray() && !records.isEmpty(), "spec.records must be a non-empty array");
        var expanded = new ArrayList<Input>();
        var keys = new HashSet<String>();
        for (int row = 0; row < records.size(); row++) {
            String path = "spec.records[" + row + "]";
            var item = object(records.get(row), path, "key", "value", "headers", "count");
            String key = text(item.path("key"), path + ".key");
            String value = text(item.path("value"), path + ".value");
            int count = 1;
            boolean repeat = item.has("count");
            if (repeat) {
                var limit = item.path("count");
                require(limit.isIntegralNumber() && limit.canConvertToInt()
                                && limit.intValue() >= 1 && limit.intValue() <= MAX_RECORDS,
                        path + ".count must be an integer from 1 to " + MAX_RECORDS);
                count = limit.intValue();
                require(count == 1 || key.contains("{i}"), path + ".key must include {i} when count exceeds 1");
            }
            require(expanded.size() + count <= MAX_RECORDS, "spec.records expands to more than " + MAX_RECORDS);
            var headers = headers(item.path("headers"), path + ".headers");
            for (int i = 1; i <= count; i++) {
                String expandedKey = repeat ? key.replace("{i}", Integer.toString(i)) : key;
                require(expandedKey.matches("[A-Za-z0-9_.-]+"), path + ".key must use letters, digits, _, - or .");
                require(keys.add(expandedKey), path + ".key duplicates an input key: " + expandedKey);
                String expandedValue = (repeat ? value.replace("{i}", Integer.toString(i)) : value)
                        .replace("${key}", expandedKey);
                expanded.add(new Input(expandedKey, expandedValue, headers));
            }
        }
        return List.copyOf(expanded);
    }

    private static Map<String, String> headers(JsonNode headers, String path) {
        if (headers.isMissingNode()) {
            return Map.of();
        }
        require(headers.isObject(), path + " must be a mapping of header names to strings");
        var result = new LinkedHashMap<String, String>();
        headers.properties().forEach(entry -> {
            require(!entry.getKey().isBlank(), path + " contains a blank header name");
            result.put(entry.getKey(), text(entry.getValue(), path + "." + entry.getKey()));
        });
        return Map.copyOf(result);
    }

    private static JsonNode object(JsonNode node, String path, String... allowed) {
        require(node != null && node.isObject(), path + " must be a mapping");
        var names = Set.of(allowed);
        node.fieldNames().forEachRemaining(field -> require(names.contains(field), path + "." + field + " is unknown"));
        return node;
    }

    private static String text(JsonNode node, String path) {
        require(node.isTextual(), path + " must be a string");
        String value = node.textValue();
        require(value.indexOf('\0') == -1, path + " must not contain NUL");
        return value;
    }

    private static String nonblank(JsonNode node, String path) {
        String value = text(node, path);
        require(!value.isBlank(), path + " must not be blank");
        return value;
    }

    private static String topic(JsonNode topics, String name) {
        String path = "spec.topics." + name;
        String topic = nonblank(topics.path(name), path);
        require(topic.matches("[A-Za-z0-9_.-]{1,249}") && !topic.equals(".") && !topic.equals("..")
                && !topic.startsWith("__"), path + " must be a valid non-internal Kafka topic name");
        return topic;
    }

    private static void require(boolean valid, String message) {
        if (!valid) {
            throw new IllegalArgumentException(message);
        }
    }

    record Topics(String input, String output, String dlq) {
        List<String> all() {
            return List.of(input, output, dlq);
        }
    }

    record Input(String key, String value, Map<String, String> headers) {
    }

    record Stop(List<String> command, Duration timeout) {
    }

    record Schedule(Duration delay, Duration tolerance) {
    }
}
