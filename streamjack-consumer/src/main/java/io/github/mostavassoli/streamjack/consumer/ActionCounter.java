package io.github.mostavassoli.streamjack.consumer;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Counts accepted synthetic actions; never deduplicates or calls another service. */
final class ActionCounter implements AutoCloseable {
    static final String FILE = "actions.jsonl";
    static final String ENV = "STREAMJACK_ACTION_URL";
    static final String SOURCE = "action-counter";
    static final String VERSION = "streamjack.dev/action-log/v1alpha1";
    private static final int MAX_CALLS = 10_000;
    private static final int MAX_BODY = 4096;
    private static final ObjectMapper JSON = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    record Call(String at, String path, String correlation, String idempotencyKey) {
    }

    private final Path log;
    private final ConsumerConfig.Action config;
    private final HttpServer server;
    private final Set<String> allowed;
    private final Map<String, Long> publishOrder = new HashMap<>();
    private long order;
    private int count;
    private int inFlight;
    private boolean incomplete;
    private boolean premature;
    private boolean closed;

    ActionCounter(Path log, ConsumerConfig.Action config, Set<String> allowed) throws IOException {
        this.log = log;
        this.config = config;
        this.allowed = Set.copyOf(allowed);
        Files.writeString(log, JSON.writeValueAsString(Map.of("apiVersion", VERSION)) + "\n",
                StandardOpenOption.CREATE_NEW);
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 16);
        server.createContext("/", this::handle);
        server.start();
    }

    String url() {
        return "http://127.0.0.1:" + server.getAddress().getPort() + config.path();
    }

    synchronized void beginPublish(String correlation) {
        publishOrder.put(correlation, ++order);
    }

    synchronized boolean hadPrematureCall() {
        return premature;
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            long arrival;
            synchronized (this) {
                if (closed) {
                    return;
                }
                // Order receipt against publication before reading a possibly slow request body.
                arrival = ++order;
                inFlight++;
            }
            Call call;
            try {
                try {
                    call = parse(exchange);
                } catch (IllegalArgumentException | IOException invalid) {
                    markIncomplete();
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                exchange.sendResponseHeaders(record(call, arrival), -1);
            } finally {
                synchronized (this) {
                    inFlight--;
                }
            }
        }
    }

    private Call parse(HttpExchange request) throws IOException {
        if (!"POST".equals(request.getRequestMethod())
                || !config.path().equals(request.getRequestURI().toASCIIString())) {
            throw new IllegalArgumentException("Expected POST to the configured path");
        }
        String key = header(request, "Idempotency-Key");
        String correlation;
        if (config.correlationField() != null) {
            String contentType = header(request, "Content-Type");
            if (contentType == null || !contentType.split(";", 2)[0].strip().equalsIgnoreCase("application/json")) {
                throw new IllegalArgumentException("Expected application/json");
            }
            byte[] body = request.getRequestBody().readNBytes(MAX_BODY + 1);
            if (body.length > MAX_BODY) {
                throw new IllegalArgumentException("Action body too large");
            }
            var json = JSON.readTree(body);
            if (json == null || !json.isObject() || json.size() != 1
                    || !json.path(config.correlationField()).isTextual()) {
                throw new IllegalArgumentException("Expected exactly one string correlation field");
            }
            correlation = json.get(config.correlationField()).textValue();
        } else {
            correlation = header(request, config.correlationHeader());
            if (request.getRequestBody().read() != -1) {
                throw new IllegalArgumentException("Expected empty body with header correlation");
            }
        }
        if (!ConsumerConfig.identifier(correlation) || !allowed.contains(correlation) || !validIdempotencyKey(key)) {
            throw new IllegalArgumentException("Invalid action correlation or idempotency key");
        }
        return new Call(Instant.now().toString(), config.path(), correlation, key);
    }

    private static boolean validIdempotencyKey(String key) {
        return key == null || key.matches("[\\x21-\\x7e]{1,128}");
    }

    private static String header(HttpExchange exchange, String name) {
        var values = exchange.getRequestHeaders().get(name);
        if (values == null) {
            return null;
        }
        if (values.size() != 1) {
            throw new IllegalArgumentException("Repeated header");
        }
        return values.getFirst();
    }

    private synchronized int record(Call call, long arrival) {
        Long publishing = publishOrder.get(call.correlation());
        if (publishing == null || arrival < publishing) {
            premature = true;
            incomplete = true;
            return 409;
        }
        if (closed || count >= MAX_CALLS) {
            incomplete = true;
            return 503;
        }
        try {
            append(call);
            count++;
            return 204;
        } catch (IOException failed) {
            incomplete = true;
            return 503;
        }
    }

    private synchronized void markIncomplete() {
        incomplete = true;
    }

    @Override
    public void close() {
        synchronized (this) {
            closed = true;
            incomplete |= inFlight != 0;
        }
        server.stop(0);
        synchronized (this) {
            try {
                append(Map.of("count", count, "complete", !incomplete));
            } catch (IOException failed) {
                // Missing or malformed footer is partial evidence at read time.
            }
        }
    }

    private void append(Object value) throws IOException {
        Files.writeString(log, JSON.writeValueAsString(value) + "\n", StandardOpenOption.APPEND);
    }

    record Evidence(List<Call> calls, boolean complete) {
    }

    static Evidence read(Path log, String expectedPath) {
        var calls = new ArrayList<Call>();
        try {
            if (Files.size(log) > 6_000_000) {
                return new Evidence(List.of(), false);
            }
            try (var lines = Files.newBufferedReader(log)) {
                String first = lines.readLine();
                if (first == null || !JSON.valueToTree(Map.of("apiVersion", VERSION)).equals(JSON.readTree(first))) {
                    return new Evidence(List.of(), false);
                }
                for (String line; (line = lines.readLine()) != null;) {
                    var node = JSON.readTree(line);
                    if (node == null || !node.isObject()) {
                        break;
                    }
                    if (node.has("count")) {
                        boolean valid = node.size() == 2 && node.path("count").isIntegralNumber()
                                && node.path("count").canConvertToInt() && node.path("count").intValue() == calls.size()
                                && node.path("complete").isBoolean() && node.get("complete").booleanValue()
                                && lines.readLine() == null;
                        return new Evidence(List.copyOf(calls), valid);
                    }
                    if (calls.size() == MAX_CALLS || node.size() != 4
                            || !node.path("at").isTextual() || !node.path("path").isTextual()
                            || !node.path("correlation").isTextual()
                            || !(node.path("idempotencyKey").isNull() || node.path("idempotencyKey").isTextual())) {
                        break;
                    }
                    Call call = JSON.treeToValue(node, Call.class);
                    Instant.parse(call.at());
                    if (!ConsumerConfig.actionPath(call.path()) || !call.path().equals(expectedPath)
                            || !ConsumerConfig.identifier(call.correlation())
                            || !validIdempotencyKey(call.idempotencyKey())) {
                        break;
                    }
                    calls.add(call);
                }
            }
        } catch (IOException | DateTimeException invalid) {
            // Return any valid prefix as diagnostics, never as complete evidence.
        }
        return new Evidence(List.copyOf(calls), false);
    }
}
