package io.github.mdhedley.cloudmigrationbridges.oracles;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import software.amazon.event.ruler.Ruler;

/**
 * Minimal HTTP wrapper around official aws/event-ruler (software.amazon.event.ruler.Ruler)
 * used strictly for recording ground-truth EventBridge / SNS pattern match vectors.
 */
public final class EventRulerOracleServer {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(System.getenv().getOrDefault("EVENT_RULER_PORT", "18090"));
        HttpServer server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 0);
        server.createContext("/healthz", exchange -> {
            byte[] ok = "{\"status\":\"ok\"}\n".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, ok.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(ok);
            }
        });
        server.createContext("/match", EventRulerOracleServer::handleMatch);
        server.start();
        System.out.println("event-ruler oracle listening on :" + port);
        Thread.currentThread().join();
    }

    private static void handleMatch(HttpExchange exchange) throws IOException {
        if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(405, -1);
            return;
        }
        try (InputStream is = exchange.getRequestBody()) {
            JsonNode req = MAPPER.readTree(is);
            String ruleJson = MAPPER.writeValueAsString(req.get("rule"));
            String eventJson = MAPPER.writeValueAsString(req.get("event"));
            ObjectNode resp = MAPPER.createObjectNode();
            try {
                boolean matched = Ruler.matchesRule(eventJson, ruleJson);
                resp.put("status", 200);
                resp.put("matched", matched);
                resp.put("errorCode", "");
            } catch (Exception ex) {
                resp.put("status", 400);
                resp.put("matched", false);
                resp.put("errorCode", "InvalidEventPatternException");
                resp.put("errorMessage", ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage());
            }
            byte[] body = MAPPER.writeValueAsBytes(resp);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        }
    }
}
