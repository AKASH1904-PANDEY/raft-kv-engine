package com.raftlite.core;

import com.raftlite.proto.RequestVoteRequest;
import com.raftlite.proto.RequestVoteResponse;
import com.raftlite.rpc.RaftKvClient;
import com.raftlite.web.ClusterController;
import com.raftlite.web.VisualizerServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AdvancedRaftFeaturesTest {

    @TempDir
    Path tempDir;

    @Test
    void preVotePreventsDisruptiveTermBumpWhenLeaderIsHealthy() throws Exception {
        List<ClusterConfig.PeerAddress> members = allocateMembers(3);
        List<NodeRuntime> cluster = createRuntimes(members, 1000);
        startAll(cluster);

        try {
            NodeRuntime leader = awaitSingleLeader(cluster, 5_000);
            NodeRuntime follower = cluster.stream()
                    .filter(r -> !r.nodeId().equals(leader.nodeId()))
                    .findFirst().orElseThrow();
            awaitCondition(() -> leader.nodeId().equals(follower.snapshot().leaderId()),
                    2_000, "Follower learns active leader");

            long stableTerm = leader.snapshot().currentTerm();

            // Disruptive PreVote from a partitioned node claiming higher term must be denied
            // without bumping follower's currentTerm.
            RequestVoteResponse preVote = follower.node().handlePreVote(
                    RequestVoteRequest.newBuilder()
                            .setTerm(stableTerm + 1)
                            .setCandidateId("node-ghost")
                            .setLastLogIndex(100)
                            .setLastLogTerm(stableTerm)
                            .build());
            assertFalse(preVote.getVoteGranted());
            assertEquals(stableTerm, follower.snapshot().currentTerm());
        } finally {
            closeAll(cluster);
        }
    }

    @Test
    void readIndexRejectsStaleLinearizableReadOnIsolatedOldLeader() throws Exception {
        List<ClusterConfig.PeerAddress> members = allocateMembers(3);
        List<NodeRuntime> cluster = createRuntimes(members, 1000);
        startAll(cluster);

        try (RaftKvClient client = new RaftKvClient(members)) {
            NodeRuntime oldLeader = awaitSingleLeader(cluster, 5_000);
            assertTrue(client.put("color", "blue").success());

            List<NodeRuntime> majority = cluster.stream()
                    .filter(r -> !r.nodeId().equals(oldLeader.nodeId()))
                    .toList();
            for (NodeRuntime peer : majority) {
                oldLeader.node().partitionFrom(peer.nodeId());
                peer.node().partitionFrom(oldLeader.nodeId());
            }

            // Old leader still thinks it is LEADER briefly, but ReadIndex must FAIL quorum check!
            ClientReadResult staleAttempt = oldLeader.node().read("color", true);
            assertFalse(staleAttempt.error().isEmpty(),
                    "Isolated old leader must fail ReadIndex linearizable read");
            assertTrue(oldLeader.node().readIndexChecks() >= 1L);

            // Majority elects new leader and commits color=green.
            NodeRuntime newLeader = awaitSingleLeader(majority, 5_000);
            client.hintNode(newLeader.nodeId());
            assertTrue(client.put("color", "green").success());
            assertEquals("green", client.get("color", true).value());
        } finally {
            closeAll(cluster);
        }
    }

    @Test
    void exactlyOnceDeduplicationAndConditionalWritesWork() throws Exception {
        List<ClusterConfig.PeerAddress> members = allocateMembers(3);
        List<NodeRuntime> cluster = createRuntimes(members, 1000);
        startAll(cluster);

        try (RaftKvClient client = new RaftKvClient(members)) {
            awaitSingleLeader(cluster, 5_000);

            // Retry the exact same INCR request_id twice -> counter must increment ONLY ONCE (+5).
            ClientWriteResult first = client.increment("hits", 5L, "req-fixed-1");
            assertTrue(first.success());
            assertEquals("5", first.resultValue());

            ClientWriteResult dup = client.increment("hits", 5L, "req-fixed-1");
            assertTrue(dup.success());
            assertEquals("5", client.get("hits", true).value(), "Duplicate request_id must not double-apply");

            // Fresh request_id increments normally.
            ClientWriteResult second = client.increment("hits", 3L, "req-fixed-2");
            assertTrue(second.success());
            assertEquals("8", second.resultValue());

            // Atomic CAS transitions.
            ClientWriteResult casMiss = client.compareAndSwap("lock", "wrong", "owner-A");
            assertTrue(casMiss.success());
            assertFalse(casMiss.conditionMatched());

            ClientWriteResult casCreate = client.compareAndSwap("lock", "", "owner-A");
            assertTrue(casCreate.success());
            assertTrue(casCreate.conditionMatched());
            assertEquals("owner-A", client.get("lock", true).value());

            ClientWriteResult casFail = client.compareAndSwap("lock", "owner-B", "owner-C");
            assertTrue(casFail.success());
            assertFalse(casFail.conditionMatched());
            assertEquals("owner-A", casFail.resultValue());

            ClientWriteResult casSwap = client.compareAndSwap("lock", "owner-A", "owner-B");
            assertTrue(casSwap.success());
            assertTrue(casSwap.conditionMatched());
            assertEquals("owner-B", client.get("lock", true).value());
        } finally {
            closeAll(cluster);
        }
    }

    @Test
    void logCompactionAndInstallSnapshotCatchUpLaggingFollower() throws Exception {
        List<ClusterConfig.PeerAddress> members = allocateMembers(3);
        List<NodeRuntime> cluster = createRuntimes(members, 5); // Auto-snapshot every 5 entries!
        startAll(cluster);

        try (RaftKvClient client = new RaftKvClient(members)) {
            NodeRuntime leader = awaitSingleLeader(cluster, 5_000);
            NodeRuntime lagging = cluster.stream()
                    .filter(r -> !r.nodeId().equals(leader.nodeId()))
                    .findFirst().orElseThrow();

            // Isolate lagging follower BEFORE writes so it misses compacted entries.
            for (NodeRuntime other : cluster) {
                if (other != lagging) {
                    other.node().partitionFrom(lagging.nodeId());
                    lagging.node().partitionFrom(other.nodeId());
                }
            }

            // Write 14 entries -> triggers multiple snapshots & WAL compactions on leader + quorum follower.
            for (int i = 1; i <= 14; i++) {
                assertTrue(client.put("k" + i, "v" + i).success());
            }

            awaitCondition(() -> leader.node().walBaseIndex() >= 5L && leader.node().snapshotsTaken() >= 1L,
                    3_000, "Leader must auto-snapshot and compact WAL");

            // Heal lagging follower -> must catch up via InstallSnapshot RPC!
            for (NodeRuntime r : cluster) {
                r.node().healAllPartitions();
            }

            awaitCondition(() ->
                    "v1".equals(lagging.kvSnapshot().get("k1"))
                            && "v14".equals(lagging.kvSnapshot().get("k14"))
                            && lagging.node().snapshotsTaken() >= 1L,
                    6_000, "Lagging follower must install snapshot and converge on all 14 keys");
        } finally {
            closeAll(cluster);
        }
    }

    @Test
    void groupCommitAndPrometheusMetricsAndLinkEndpointsWork() throws Exception {
        List<ClusterConfig.PeerAddress> members = allocateMembers(3);
        List<NodeRuntime> cluster = createRuntimes(members, 1000);
        startAll(cluster);

        try (ClusterController controller = new ClusterController(cluster);
             VisualizerServer server = new VisualizerServer(0, controller, 100L)) {
            server.start();
            NodeRuntime leader = awaitSingleLeader(cluster, 5_000);

            // Fire 10 concurrent proposals straight into group commit.
            List<CompletableFuture<ClientWriteResult>> futures = new ArrayList<>();
            for (int i = 1; i <= 10; i++) {
                futures.add(leader.node().propose(Command.put("g" + i, "val" + i)));
            }
            for (CompletableFuture<ClientWriteResult> f : futures) {
                assertTrue(f.get(4, TimeUnit.SECONDS).success());
            }
            assertTrue(leader.node().groupCommitEntries() >= 10L);

            String baseUrl = "http://127.0.0.1:" + server.port();
            HttpClient http = HttpClient.newHttpClient();

            // Prometheus /metrics endpoint
            HttpResponse<String> metrics = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/metrics")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, metrics.statusCode());
            assertTrue(metrics.body().contains("raft_term{node=\"node-1\"}"));
            assertTrue(metrics.body().contains("raft_group_commit_batches_total"));
            assertTrue(metrics.body().contains("raft_prevotes_total"));

            // Pairwise link partition & heal endpoints
            assertEquals(200, http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/api/cluster/partition"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString("{\"nodeA\":\"node-1\",\"nodeB\":\"node-2\"}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode());
            assertTrue(cluster.get(0).node().isPartitionedFrom("node-2"));

            assertEquals(200, http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/api/cluster/heal-link"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString("{\"nodeA\":\"node-1\",\"nodeB\":\"node-2\"}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode());
            assertFalse(cluster.get(0).node().isPartitionedFrom("node-2"));

            // REST CAS & INCR endpoints
            assertEquals(200, http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/api/kv/incr"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString("{\"key\":\"visits\",\"delta\":\"7\"}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode());
            HttpResponse<String> casResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/api/kv/cas"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString("{\"key\":\"visits\",\"expected\":\"7\",\"value\":\"10\"}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, casResp.statusCode());
            assertTrue(casResp.body().contains("\"conditionMatched\":true"));
        } finally {
            closeAll(cluster);
        }
    }

    private List<ClusterConfig.PeerAddress> allocateMembers(int count) throws IOException {
        List<ClusterConfig.PeerAddress> members = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            members.add(new ClusterConfig.PeerAddress("node-" + i, "127.0.0.1", freePort()));
        }
        return members;
    }

    private List<NodeRuntime> createRuntimes(List<ClusterConfig.PeerAddress> members, int snapshotThreshold) {
        Map<String, ClusterConfig.PeerAddress> indexed = ClusterConfig.indexMembers(members);
        List<NodeRuntime> runtimes = new ArrayList<>();
        for (ClusterConfig.PeerAddress self : members) {
            Path dir = tempDir.resolve(self.nodeId());
            ClusterConfig config = new ClusterConfig(
                    self.nodeId(), indexed, 180, 340, 50, 120, dir, 0, snapshotThreshold);
            runtimes.add(new NodeRuntime(config));
        }
        return runtimes;
    }

    private static void startAll(List<NodeRuntime> cluster) throws IOException {
        for (NodeRuntime r : cluster) r.start();
    }

    private static void closeAll(List<NodeRuntime> cluster) {
        for (NodeRuntime r : cluster) r.close();
    }

    private static NodeRuntime awaitSingleLeader(List<NodeRuntime> runtimes, long timeoutMs)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            List<NodeRuntime> leaders = runtimes.stream()
                    .filter(r -> r.isRunning() && r.snapshot().role() == NodeRole.LEADER)
                    .toList();
            if (leaders.size() == 1) return leaders.get(0);
            Thread.sleep(25);
        }
        throw new AssertionError("Timed out waiting for leader");
    }

    private static void awaitCondition(BooleanSupplier cond, long timeoutMs, String msg)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (cond.getAsBoolean()) return;
            Thread.sleep(25);
        }
        throw new AssertionError("Timed out: " + msg);
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
