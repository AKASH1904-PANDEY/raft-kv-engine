package com.raftlite.web;

import com.raftlite.core.ClientReadResult;
import com.raftlite.core.ClientWriteResult;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Lightweight embedded HTTP + SSE bridge using Java's built-in {@link HttpServer}.
 *
 * <p>Serves the single-page dashboard, streams snapshots every ~200ms over SSE, exposes
 * Prometheus {@code /metrics}, fault controls, and {@code PUT}/{@code GET}/{@code DELETE}/{@code CAS}/{@code INCR}.
 */
public final class VisualizerServer implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(VisualizerServer.class);
    public static final long DEFAULT_SSE_INTERVAL_MS = 200L;

    private final ClusterController controller;
    private final HttpServer server;
    private final ExecutorService executor;
    private final long sseIntervalMs;
    private volatile boolean closed = false;

    public VisualizerServer(int port, ClusterController controller) throws IOException {
        this(port, controller, DEFAULT_SSE_INTERVAL_MS);
    }

    public VisualizerServer(int port, ClusterController controller, long sseIntervalMs) throws IOException {
        this.controller = Objects.requireNonNull(controller, "controller must not be null");
        this.sseIntervalMs = sseIntervalMs;
        this.server = HttpServer.create(new InetSocketAddress(port), 0);

        AtomicInteger threadSeq = new AtomicInteger(1);
        this.executor = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "raft-web-" + threadSeq.getAndIncrement());
            t.setDaemon(true);
            return t;
        });
        this.server.setExecutor(executor);
        registerRoutes();
    }

    public void start() {
        server.start();
        log.info("Raft Visualizer started at http://localhost:{}", port());
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private void registerRoutes() {
        server.createContext("/", ex -> {
            String path = ex.getRequestURI().getPath();
            if ("/".equals(path) || "/index.html".equals(path)) {
                serveResource(ex, "/web/index.html", "text/html; charset=utf-8");
            } else if ("/styles.css".equals(path)) {
                serveResource(ex, "/web/styles.css", "text/css; charset=utf-8");
            } else if ("/app.js".equals(path)) {
                serveResource(ex, "/web/app.js", "application/javascript; charset=utf-8");
            } else {
                sendJson(ex, 404, "{\"error\":\"Not found\"}");
            }
        });

        server.createContext("/api/state", ex -> {
            if (!requireMethod(ex, "GET")) return;
            sendJson(ex, 200, controller.clusterSnapshotJson());
        });

        server.createContext("/api/events", this::handleSseStream);

        server.createContext("/metrics", ex -> {
            if (!requireMethod(ex, "GET")) return;
            byte[] bytes = controller.prometheusMetrics().getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
            ex.sendResponseHeaders(200, bytes.length);
            try (OutputStream out = ex.getResponseBody()) {
                out.write(bytes);
            }
        });

        server.createContext("/api/nodes/", this::handleNodeAction);

        server.createContext("/api/cluster/heal", ex -> {
            if (!requireMethod(ex, "POST")) return;
            controller.healAll();
            sendJson(ex, 200, "{\"ok\":true}");
        });

        server.createContext("/api/cluster/partition", ex -> {
            if (!requireMethod(ex, "POST")) return;
            try {
                Map<String, String> body = readJsonBody(ex);
                controller.partitionLink(requireField(body, "nodeA"), requireField(body, "nodeB"));
                sendJson(ex, 200, "{\"ok\":true}");
            } catch (IllegalArgumentException e) {
                sendJson(ex, 400, "{\"error\":" + JsonWriter.quote(e.getMessage()) + "}");
            }
        });

        server.createContext("/api/cluster/heal-link", ex -> {
            if (!requireMethod(ex, "POST")) return;
            try {
                Map<String, String> body = readJsonBody(ex);
                controller.healLink(requireField(body, "nodeA"), requireField(body, "nodeB"));
                sendJson(ex, 200, "{\"ok\":true}");
            } catch (IllegalArgumentException e) {
                sendJson(ex, 400, "{\"error\":" + JsonWriter.quote(e.getMessage()) + "}");
            }
        });

        server.createContext("/api/kv/put", this::handleKvPut);
        server.createContext("/api/kv/delete", this::handleKvDelete);
        server.createContext("/api/kv/cas", this::handleKvCas);
        server.createContext("/api/kv/incr", this::handleKvIncr);
        server.createContext("/api/kv/get", this::handleKvGet);
    }

    private void handleSseStream(HttpExchange ex) throws IOException {
        if (!requireMethod(ex, "GET")) return;
        ex.getResponseHeaders().set("Content-Type", "text/event-stream; charset=utf-8");
        ex.getResponseHeaders().set("Cache-Control", "no-cache");
        ex.getResponseHeaders().set("Connection", "keep-alive");
        ex.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        ex.sendResponseHeaders(200, 0);

        try (OutputStream out = ex.getResponseBody()) {
            while (!closed && !Thread.currentThread().isInterrupted()) {
                String payload = "event: state\ndata: " + controller.clusterSnapshotJson() + "\n\n";
                out.write(payload.getBytes(StandardCharsets.UTF_8));
                out.flush();
                Thread.sleep(sseIntervalMs);
            }
        } catch (IOException ignored) {
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void handleNodeAction(HttpExchange ex) throws IOException {
        if (!requireMethod(ex, "POST")) return;
        String path = ex.getRequestURI().getPath();
        String suffix = path.substring("/api/nodes/".length());
        String[] parts = suffix.split("/");
        if (parts.length != 2 || parts[0].isBlank() || parts[1].isBlank()) {
            sendJson(ex, 400, "{\"error\":\"Expected /api/nodes/{nodeId}/{action}\"}");
            return;
        }
        String nodeId = parts[0];
        String action = parts[1];
        try {
            switch (action) {
                case "kill" -> controller.killNode(nodeId);
                case "restart" -> controller.restartNode(nodeId);
                case "isolate" -> controller.isolateNode(nodeId);
                case "heal" -> controller.healNode(nodeId);
                default -> {
                    sendJson(ex, 404, "{\"error\":\"Unknown action: " + action + "\"}");
                    return;
                }
            }
            sendJson(ex, 200, "{\"ok\":true,\"nodeId\":" + JsonWriter.quote(nodeId)
                    + ",\"action\":" + JsonWriter.quote(action) + "}");
        } catch (IllegalArgumentException e) {
            sendJson(ex, 400, "{\"error\":" + JsonWriter.quote(e.getMessage()) + "}");
        } catch (Exception e) {
            log.error("Node action '{}' failed for {}", action, nodeId, e);
            sendJson(ex, 500, "{\"error\":" + JsonWriter.quote(e.getMessage()) + "}");
        }
    }

    private void handleKvPut(HttpExchange ex) throws IOException {
        if (!requireMethod(ex, "POST")) return;
        try {
            Map<String, String> body = readJsonBody(ex);
            String key = requireField(body, "key");
            String value = body.getOrDefault("value", "");
            long startNanos = System.nanoTime();
            ClientWriteResult res = controller.put(key, value);
            long latencyMs = (System.nanoTime() - startNanos) / 1_000_000L;
            sendJson(ex, res.success() ? 200 : 503, writeResultJson(res, latencyMs));
        } catch (IllegalArgumentException e) {
            sendJson(ex, 400, "{\"error\":" + JsonWriter.quote(e.getMessage()) + "}");
        }
    }

    private void handleKvDelete(HttpExchange ex) throws IOException {
        if (!requireMethod(ex, "POST")) return;
        try {
            Map<String, String> body = readJsonBody(ex);
            String key = requireField(body, "key");
            long startNanos = System.nanoTime();
            ClientWriteResult res = controller.delete(key);
            long latencyMs = (System.nanoTime() - startNanos) / 1_000_000L;
            sendJson(ex, res.success() ? 200 : 503, writeResultJson(res, latencyMs));
        } catch (IllegalArgumentException e) {
            sendJson(ex, 400, "{\"error\":" + JsonWriter.quote(e.getMessage()) + "}");
        }
    }

    private void handleKvCas(HttpExchange ex) throws IOException {
        if (!requireMethod(ex, "POST")) return;
        try {
            Map<String, String> body = readJsonBody(ex);
            String key = requireField(body, "key");
            String expected = body.getOrDefault("expected", "");
            String newValue = body.getOrDefault("value", "");
            long startNanos = System.nanoTime();
            ClientWriteResult res = controller.compareAndSwap(key, expected, newValue);
            long latencyMs = (System.nanoTime() - startNanos) / 1_000_000L;
            sendJson(ex, res.success() ? 200 : 503, writeResultJson(res, latencyMs));
        } catch (IllegalArgumentException e) {
            sendJson(ex, 400, "{\"error\":" + JsonWriter.quote(e.getMessage()) + "}");
        }
    }

    private void handleKvIncr(HttpExchange ex) throws IOException {
        if (!requireMethod(ex, "POST")) return;
        try {
            Map<String, String> body = readJsonBody(ex);
            String key = requireField(body, "key");
            long delta = Long.parseLong(body.getOrDefault("delta", "1"));
            long startNanos = System.nanoTime();
            ClientWriteResult res = controller.increment(key, delta);
            long latencyMs = (System.nanoTime() - startNanos) / 1_000_000L;
            sendJson(ex, res.success() ? 200 : 503, writeResultJson(res, latencyMs));
        } catch (IllegalArgumentException e) {
            sendJson(ex, 400, "{\"error\":" + JsonWriter.quote(e.getMessage()) + "}");
        }
    }

    private void handleKvGet(HttpExchange ex) throws IOException {
        if (!requireMethod(ex, "GET")) return;
        Map<String, String> params = parseQueryParams(ex.getRequestURI().getRawQuery());
        String key = params.get("key");
        if (key == null || key.isBlank()) {
            sendJson(ex, 400, "{\"error\":\"Missing query parameter 'key'\"}");
            return;
        }
        boolean linearizable = !"false".equalsIgnoreCase(params.getOrDefault("linearizable", "true"));
        long startNanos = System.nanoTime();
        ClientReadResult res = controller.get(key, linearizable);
        long latencyMs = (System.nanoTime() - startNanos) / 1_000_000L;

        String json = "{"
                + "\"found\":" + res.found() + ","
                + "\"key\":" + JsonWriter.quote(key) + ","
                + "\"value\":" + JsonWriter.quote(res.value()) + ","
                + "\"error\":" + JsonWriter.quote(res.error()) + ","
                + "\"leaderHint\":" + JsonWriter.quote(res.leaderHint()) + ","
                + "\"commitIndex\":" + res.commitIndex() + ","
                + "\"term\":" + res.term() + ","
                + "\"latencyMs\":" + latencyMs
                + "}";
        sendJson(ex, res.error().isEmpty() ? 200 : 503, json);
    }

    private static String writeResultJson(ClientWriteResult res, long latencyMs) {
        return "{"
                + "\"success\":" + res.success() + ","
                + "\"conditionMatched\":" + res.conditionMatched() + ","
                + "\"resultValue\":" + JsonWriter.quote(res.resultValue()) + ","
                + "\"error\":" + JsonWriter.quote(res.error()) + ","
                + "\"leaderHint\":" + JsonWriter.quote(res.leaderHint()) + ","
                + "\"commitIndex\":" + res.commitIndex() + ","
                + "\"term\":" + res.term() + ","
                + "\"latencyMs\":" + latencyMs
                + "}";
    }

    private void serveResource(HttpExchange ex, String resourcePath, String contentType) throws IOException {
        if (!requireMethod(ex, "GET")) return;
        try (InputStream in = VisualizerServer.class.getResourceAsStream(resourcePath)) {
            if (in == null) {
                sendJson(ex, 404, "{\"error\":\"Missing resource: " + resourcePath + "\"}");
                return;
            }
            byte[] bytes = in.readAllBytes();
            ex.getResponseHeaders().set("Content-Type", contentType);
            ex.getResponseHeaders().set("Cache-Control", "no-store");
            ex.sendResponseHeaders(200, bytes.length);
            try (OutputStream out = ex.getResponseBody()) {
                out.write(bytes);
            }
        }
    }

    private static boolean requireMethod(HttpExchange ex, String expected) throws IOException {
        if (expected.equalsIgnoreCase(ex.getRequestMethod())) {
            return true;
        }
        ex.getResponseHeaders().set("Allow", expected);
        sendJson(ex, 405, "{\"error\":\"Method not allowed\"}");
        return false;
    }

    private static void sendJson(HttpExchange ex, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static Map<String, String> readJsonBody(HttpExchange ex) throws IOException {
        String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        return JsonWriter.parseFlatObject(body);
    }

    private static String requireField(Map<String, String> map, String field) {
        String val = map.get(field);
        if (val == null || val.isBlank()) {
            throw new IllegalArgumentException("Missing required field '" + field + "'");
        }
        return val;
    }

    private static Map<String, String> parseQueryParams(String rawQuery) {
        Map<String, String> result = new LinkedHashMap<>();
        if (rawQuery == null || rawQuery.isBlank()) {
            return result;
        }
        for (String pair : rawQuery.split("&")) {
            int eq = pair.indexOf('=');
            if (eq > 0) {
                String k = URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8);
                String v = URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
                result.put(k, v);
            }
        }
        return result;
    }

    @Override
    public void close() {
        closed = true;
        server.stop(0);
        executor.shutdownNow();
        log.info("Raft Visualizer stopped");
    }
}
