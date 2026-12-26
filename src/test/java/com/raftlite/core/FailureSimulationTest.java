package com.raftlite.core;

import com.raftlite.rpc.RaftKvClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FailureSimulationTest {

    @TempDir
    Path tempDir;

    @Test
    void clientRedirectsToLeaderAndSurvivesLeaderCrash() throws Exception {
        List<ClusterConfig.PeerAddress> members = allocateMembers(3);
        List<NodeRuntime> cluster = createRuntimes(members);
        startAll(cluster);

        try (RaftKvClient client = new RaftKvClient(members)) {
            NodeRuntime initialLeader = awaitSingleLeader(cluster, 5_000);
            NodeRuntime follower = cluster.stream()
                    .filter(r -> !r.nodeId().equals(initialLeader.nodeId()))
                    .findFirst().orElseThrow();

            // Point client deliberately at a follower to exercise leaderHint redirection.
            awaitCondition(() -> initialLeader.nodeId().equals(follower.snapshot().leaderId()),
                    2_000, "Follower should learn leader");
            client.hintNode(follower.nodeId());

            ClientWriteResult put1 = client.put("phase", "five");
            assertTrue(put1.success());
            assertEquals(initialLeader.nodeId(), client.cachedLeaderId());
            assertEquals("five", client.get("phase").value());

            // Kill the current leader and verify the same client transparently fails over.
            String deadLeaderId = initialLeader.nodeId();
            initialLeader.kill();

            ClientWriteResult put2 = client.put("after", "failover");
            assertTrue(put2.success(), "Client must transparently retry and succeed on new leader");
            assertTrue(!deadLeaderId.equals(client.cachedLeaderId()));
            assertEquals("five", client.get("phase").value());
            assertEquals("failover", client.get("after").value());

            // Restart old leader and confirm it recovers, catches up, and matches state.
            initialLeader.restart();
            awaitCondition(() ->
                    "five".equals(initialLeader.kvSnapshot().get("phase"))
                            && "failover".equals(initialLeader.kvSnapshot().get("after")),
                    5_000, "Restarted former leader must catch up with new writes");
        } finally {
            closeAll(cluster);
        }
    }

    @Test
    void fullClusterRestartRecoversAllCommittedDataFromDisk() throws Exception {
        List<ClusterConfig.PeerAddress> members = allocateMembers(3);
        List<NodeRuntime> cluster = createRuntimes(members);
        startAll(cluster);

        try (RaftKvClient client = new RaftKvClient(members)) {
            awaitSingleLeader(cluster, 5_000);
            for (int i = 1; i <= 15; i++) {
                assertTrue(client.put("key-" + i, "val-" + i).success());
            }
            assertTrue(client.delete("key-3").success());

            long termBeforeReboot = cluster.stream()
                    .mapToLong(r -> r.snapshot().currentTerm()).max().orElse(0L);

            // Kill EVERY node (total cluster outage), preserving disk directories.
            for (NodeRuntime runtime : cluster) {
                runtime.kill();
            }

            // Bring all nodes back up from disk.
            for (NodeRuntime runtime : cluster) {
                runtime.start();
            }

            NodeRuntime newLeader = awaitSingleLeader(cluster, 5_000);
            assertTrue(newLeader.snapshot().currentTerm() > termBeforeReboot);

            for (int i = 1; i <= 15; i++) {
                ClientReadResult res = client.get("key-" + i);
                if (i == 3) {
                    assertFalse(res.found(), "Deleted key-3 must stay deleted after reboot");
                } else {
                    assertTrue(res.found(), "Expected key-" + i + " to survive full reboot");
                    assertEquals("val-" + i, res.value());
                }
            }
        } finally {
            closeAll(cluster);
        }
    }

    @Test
    void fiveNodeClusterToleratesTwoSimultaneousFailuresAndConverges() throws Exception {
        List<ClusterConfig.PeerAddress> members = allocateMembers(5);
        List<NodeRuntime> cluster = createRuntimes(members);
        startAll(cluster);

        try (RaftKvClient client = new RaftKvClient(members)) {
            NodeRuntime leader = awaitSingleLeader(cluster, 5_000);
            assertTrue(client.put("cluster", "5-node").success());

            // Kill the leader + one follower (2/5 down; quorum 3/5 remains healthy).
            NodeRuntime victimFollower = cluster.stream()
                    .filter(r -> !r.nodeId().equals(leader.nodeId()))
                    .findFirst().orElseThrow();
            leader.kill();
            victimFollower.kill();

            assertTrue(client.put("survivors", "three").success());
            assertTrue(client.put("status", "available").success());

            // Bring both failed nodes back and verify all 5 nodes converge identically.
            leader.restart();
            victimFollower.restart();

            Map<String, String> expected = Map.of(
                    "cluster", "5-node",
                    "survivors", "three",
                    "status", "available");
            awaitCondition(() -> cluster.stream().allMatch(r -> expected.equals(r.kvSnapshot())),
                    6_000, "All 5 nodes must converge on identical KV state");
        } finally {
            closeAll(cluster);
        }
    }

    @Test
    void crashedFollowerWithTornWalTailRecoversAndCatchesUp() throws Exception {
        List<ClusterConfig.PeerAddress> members = allocateMembers(3);
        List<NodeRuntime> cluster = createRuntimes(members);
        startAll(cluster);

        try (RaftKvClient client = new RaftKvClient(members)) {
            NodeRuntime leader = awaitSingleLeader(cluster, 5_000);
            assertTrue(client.put("before", "crash").success());

            NodeRuntime follower = cluster.stream()
                    .filter(r -> !r.nodeId().equals(leader.nodeId()))
                    .findFirst().orElseThrow();
            awaitCondition(() -> "crash".equals(follower.kvSnapshot().get("before")),
                    3_000, "Follower should receive initial write");

            // Kill follower and simulate a torn partial frame at the tail of its WAL file.
            follower.kill();
            try (RandomAccessFile raf = new RandomAccessFile(follower.walPath().toFile(), "rw")) {
                raf.seek(raf.length());
                raf.write(new byte[]{0x00, 0x00, 0x00, 0x10, 0x12, 0x34}); // Incomplete frame
            }

            // Write more committed entries while the follower is down.
            assertTrue(client.put("during", "outage").success());
            assertTrue(client.put("final", "consistent").success());

            // Restart follower: WAL must truncate torn tail and catch up cleanly from leader.
            follower.restart();
            awaitCondition(() ->
                    "crash".equals(follower.kvSnapshot().get("before"))
                            && "outage".equals(follower.kvSnapshot().get("during"))
                            && "consistent".equals(follower.kvSnapshot().get("final")),
                    5_000, "Follower with torn WAL tail must recover and catch up completely");
        } finally {
            closeAll(cluster);
        }
    }

    @Test
    void uncommittedEntryOnIsolatedOldLeaderIsTruncatedAndNeverLeaks() throws Exception {
        List<ClusterConfig.PeerAddress> members = allocateMembers(3);
        List<NodeRuntime> cluster = createRuntimes(members);
        startAll(cluster);

        try (RaftKvClient client = new RaftKvClient(members)) {
            NodeRuntime oldLeader = awaitSingleLeader(cluster, 5_000);
            assertTrue(client.put("x", "v1").success());

            List<NodeRuntime> majority = cluster.stream()
                    .filter(r -> !r.nodeId().equals(oldLeader.nodeId()))
                    .toList();
            awaitCondition(() -> majority.stream().allMatch(r -> "v1".equals(r.kvSnapshot().get("x"))),
                    3_000, "Majority should have committed x=v1");

            // Isolate old leader from majority.
            for (NodeRuntime peer : majority) {
                oldLeader.node().partitionFrom(peer.nodeId());
                peer.node().partitionFrom(oldLeader.nodeId());
            }

            // Write to isolated old leader: appended to its WAL, but must NEVER commit!
            var uncommittedFuture = oldLeader.node().propose(Command.put("x", "STALE_SPLIT_BRAIN"));
            Thread.sleep(200);
            assertFalse(uncommittedFuture.isDone(), "Minority write must remain uncommitted");
            assertEquals("v1", oldLeader.kvSnapshot().get("x"));

            // Majority elects a new leader and commits x=v2 in a higher term.
            NodeRuntime newLeader = awaitSingleLeader(majority, 5_000);
            client.hintNode(newLeader.nodeId());
            ClientWriteResult committed = client.put("x", "v2");
            assertTrue(committed.success());

            // Heal partition: old leader must step down, truncate x=STALE_SPLIT_BRAIN, and adopt x=v2.
            for (NodeRuntime r : cluster) {
                r.node().healAllPartitions();
            }

            awaitCondition(() -> cluster.stream().allMatch(r -> "v2".equals(r.kvSnapshot().get("x"))),
                    5_000, "All nodes must converge on committed x=v2");

            assertTrue(!uncommittedFuture.isDone() || !uncommittedFuture.get(1, TimeUnit.SECONDS).success(),
                    "Isolated uncommitted write must never report success");
            assertEquals(NodeRole.FOLLOWER, oldLeader.snapshot().role());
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

    private List<NodeRuntime> createRuntimes(List<ClusterConfig.PeerAddress> members) {
        Map<String, ClusterConfig.PeerAddress> indexed = ClusterConfig.indexMembers(members);
        List<NodeRuntime> runtimes = new ArrayList<>();
        for (ClusterConfig.PeerAddress self : members) {
            Path dir = tempDir.resolve(self.nodeId());
            ClusterConfig config = new ClusterConfig(
                    self.nodeId(), indexed, 180, 340, 50, 120, dir, 0);
            runtimes.add(new NodeRuntime(config));
        }
        return runtimes;
    }

    private static void startAll(List<NodeRuntime> cluster) throws IOException {
        for (NodeRuntime runtime : cluster) {
            runtime.start();
        }
    }

    private static void closeAll(List<NodeRuntime> cluster) {
        for (NodeRuntime runtime : cluster) {
            runtime.close();
        }
    }

    private static NodeRuntime awaitSingleLeader(List<NodeRuntime> runtimes, long timeoutMs)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            List<NodeRuntime> leaders = runtimes.stream()
                    .filter(r -> r.isRunning() && r.snapshot().role() == NodeRole.LEADER)
                    .toList();
            if (leaders.size() == 1) {
                return leaders.get(0);
            }
            Thread.sleep(25);
        }
        throw new AssertionError("Timed out waiting for a single leader. States: "
                + runtimes.stream().map(NodeRuntime::snapshot).toList());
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
