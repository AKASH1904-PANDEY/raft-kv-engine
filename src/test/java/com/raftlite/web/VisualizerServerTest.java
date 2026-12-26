package com.raftlite.web;

import com.raftlite.core.ClusterConfig;
import com.raftlite.core.NodeRole;
import com.raftlite.core.NodeRuntime;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class VisualizerServerTest {

    @TempDir
    Path tempDir;

    @Test
    void jsonWriterEscapesAndParsesFlatObjects() {
        String quoted = JsonWriter.quote("a\"b\\c\nd");
        assertEquals("\"a\\\"b\\\\c\\nd\"", quoted);
        Map<String, String> parsed = JsonWriter.parseFlatObject("{\"key\":\"user:1\",\"value\":\"hi\\nthere\"}");
        assertEquals("user:1", parsed.get("key"));
        assertEquals("hi\nthere", parsed.get("value"));
    }

    @Test
    void servesStaticUiStreamsSseAndExecutesKvAndFaultControls() throws Exception {
        List<ClusterConfig.PeerAddress> members = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            members.add(new ClusterConfig.PeerAddress("node-" + i, "127.0.0.1", freePort()));
        }
        Map<String, ClusterConfig.PeerAddress> indexed = ClusterConfig.indexMembers(members);
        List<NodeRuntime> runtimes = new ArrayList<>();
        for (ClusterConfig.PeerAddress self : members) {
            ClusterConfig config = new ClusterConfig(
                    self.nodeId(), indexed, 180, 340, 50, 120, tempDir.resolve(self.nodeId()), 0);
            runtimes.add(new NodeRuntime(config));
        }
        for (NodeRuntime r : runtimes) {
            r.start();
        }

        try (ClusterController controller = new ClusterController(runtimes);
             VisualizerServer server = new VisualizerServer(0, controller, 100L)) {
            server.start();
            awaitCondition(() -> runtimes.stream().anyMatch(r -> r.snapshot().role() == NodeRole.LEADER),
                    5_000, "Cluster must elect a leader");

            String baseUrl = "http://127.0.0.1:" + server.port();
            HttpClient http = HttpClient.newHttpClient();

            // 1. Static dashboard assets served cleanly
            assertEquals(200, http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode());
            assertEquals(200, http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/styles.css")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode());
            assertEquals(200, http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/app.js")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode());

            // 2. Live KV PUT / GET / DELETE via REST bridge
            HttpResponse<String> putResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/api/kv/put"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString("{\"key\":\"demo\",\"value\":\"live\"}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, putResp.statusCode());
            assertTrue(putResp.body().contains("\"success\":true"));

            HttpResponse<String> getResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/api/kv/get?key=demo&linearizable=true")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, getResp.statusCode());
            assertTrue(getResp.body().contains("\"found\":true"));
            assertTrue(getResp.body().contains("\"value\":\"live\""));

            // 3. SSE endpoint streams real-time state snapshots
            HttpResponse<java.io.InputStream> sseResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/api/events")).GET().build(),
                    HttpResponse.BodyHandlers.ofInputStream());
            assertEquals(200, sseResp.statusCode());
            assertTrue(sseResp.headers().firstValue("Content-Type").orElse("").contains("text/event-stream"));
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(sseResp.body(), StandardCharsets.UTF_8))) {
                String eventLine = reader.readLine();
                String dataLine = reader.readLine();
                assertEquals("event: state", eventLine);
                assertTrue(dataLine != null && dataLine.startsWith("data: {\"timestampMs\":"));
                assertTrue(dataLine.contains("\"demo\":\"live\""));
            }

            // 4. Fault-injection endpoints: isolate, heal, kill, restart
            assertEquals(200, http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/api/nodes/node-3/isolate"))
                            .POST(HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode());
            assertTrue(runtimes.get(2).node().isPartitionedFrom("node-1"));

            assertEquals(200, http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/api/nodes/node-3/heal"))
                            .POST(HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode());
            assertTrue(!runtimes.get(2).node().isPartitionedFrom("node-1"));

            assertEquals(200, http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/api/nodes/node-3/kill"))
                            .POST(HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode());
            assertTrue(!runtimes.get(2).isRunning());

            assertEquals(200, http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/api/nodes/node-3/restart"))
                            .POST(HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode());
            assertTrue(runtimes.get(2).isRunning());

            // 5. Delete via REST bridge
            HttpResponse<String> delResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/api/kv/delete"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString("{\"key\":\"demo\"}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, delResp.statusCode());
            assertTrue(delResp.body().contains("\"success\":true"));
        } finally {
            for (NodeRuntime r : runtimes) {
                r.close();
            }
        }
    }

    private static void awaitCondition(BooleanSupplier condition, long timeoutMs, String message)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(25);
        }
        throw new AssertionError("Timed out: " + message);
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
