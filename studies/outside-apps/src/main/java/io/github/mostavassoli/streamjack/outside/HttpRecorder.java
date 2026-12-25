package io.github.mostavassoli.streamjack.outside;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

/** Receives an app's HTTP calls. Prints every line of a complete request body before it answers 204. */
public final class HttpRecorder {
    private HttpRecorder() {
    }

    public static void main(String[] args) throws IOException {
        var server = HttpServer.create(new InetSocketAddress(8080), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                body.lines().forEach(line -> System.out.println("GOT " + line));
                System.out.flush();
                exchange.sendResponseHeaders(204, -1);
            }
        });
        server.start();
        System.out.println("READY");
    }
}
