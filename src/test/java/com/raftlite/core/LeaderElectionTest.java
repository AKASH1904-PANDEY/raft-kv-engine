package com.raftlite.core;

import com.raftlite.kv.KvStateMachine;
import com.raftlite.proto.AppendEntriesRequest;
import com.raftlite.proto.AppendEntriesResponse;
import com.raftlite.proto.RequestVoteRequest;
import com.raftlite.proto.RequestVoteResponse;
import com.raftlite.rpc.GrpcRaftTransport;
import com.raftlite.rpc.RaftGrpcService;
import com.raftlite.rpc.RaftRpcServer;
import com.raftlite.rpc.RaftTransport;
import com.raftlite.wal.MetadataStore;
import com.raftlite.wal.WriteAheadLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LeaderElectionTest {

    @TempDir
    Path tempDir;

    private record NodeHarness(
            RaftNode node,
            RaftRpcServer server,
            RaftTransport transport,
            MetadataStore metadataStore,
            WriteAheadLog wal
    ) implements AutoCloseable {
        @Override
        public void close() throws IOException {
            node.stop();
            server.close();
            transport.close();
            wal.close();
        }
    }

    @Test
    void threeNodeClusterElectsSingleStableLeader() throws Exception {
        List<NodeHarness> cluster = startCluster(3);
        try {
            RaftNode leader = awaitSingleLeader(cluster, 5_000);
            long electedTerm = leader.snapshot().currentTerm();
            assertTrue(electedTerm >= 1L);

            // All followers should recognize the leader in the same term.
            awaitCondition(() -> cluster.stream().allMatch(h -> {
                NodeSnapshot s = h.node().snapshot();
                return s.currentTerm() == electedTerm && leader.nodeId().equals(s.leaderId());
            }), 3_000, "All nodes should converge on leader " + leader.nodeId());

            // Wait several heartbeat intervals and verify leadership stays stable.
            Thread.sleep(450);
            List<NodeSnapshot> after = cluster.stream().map(h -> h.node().snapshot()).toList();
            assertEquals(1, after.stream().filter(s -> s.role() == NodeRole.LEADER).count());
            assertTrue(after.stream().allMatch(s -> s.currentTerm() == electedTerm));
        } finally {
            closeAll(cluster);
        }
    }

    @Test
    void clusterElectsNewLeaderWhenOldLeaderStops() throws Exception {
        List<NodeHarness> cluster = startCluster(3);
        try {
            RaftNode firstLeader = awaitSingleLeader(cluster, 5_000);
            long firstTerm = firstLeader.snapshot().currentTerm();
            String firstLeaderId = firstLeader.nodeId();

            NodeHarness stopped = cluster.stream()
                    .filter(h -> h.node().nodeId().equals(firstLeaderId))
                    .findFirst().orElseThrow();
            stopped.node().stop();

            List<NodeHarness> survivors = cluster.stream()
                    .filter(h -> !h.node().nodeId().equals(firstLeaderId))
                    .toList();

            RaftNode secondLeader = awaitSingleLeader(survivors, 5_000);
            assertTrue(!secondLeader.nodeId().equals(firstLeaderId));
            assertTrue(secondLeader.snapshot().currentTerm() > firstTerm,
                    "New leader term must be strictly higher than previous leader term");
        } finally {
            closeAll(cluster);
        }
    }

    @Test
    void networkPartitionPreventsSplitBrainAndHealsCleanly() throws Exception {
        List<NodeHarness> cluster = startCluster(3);
        try {
            RaftNode initialLeader = awaitSingleLeader(cluster, 5_000);
            long initialTerm = initialLeader.snapshot().currentTerm();
            String isolatedId = initialLeader.nodeId();

            List<NodeHarness> majority = cluster.stream()
                    .filter(h -> !h.node().nodeId().equals(isolatedId))
                    .toList();

            // Isolate the old leader symmetrically from the majority.
            for (NodeHarness peer : majority) {
                initialLeader.partitionFrom(peer.node().nodeId());
                peer.node().partitionFrom(isolatedId);
            }

            // Majority must elect a new leader at a strictly higher term.
            RaftNode newLeader = awaitSingleLeader(majority, 5_000);
            long newTerm = newLeader.snapshot().currentTerm();
            assertTrue(newTerm > initialTerm);

            // Heal the partition; old leader must step down to FOLLOWER upon seeing higher term.
            for (NodeHarness h : cluster) {
                h.node().healAllPartitions();
            }

            awaitCondition(() -> {
                List<NodeSnapshot> snaps = cluster.stream().map(h -> h.node().snapshot()).toList();
                long leaders = snaps.stream().filter(s -> s.role() == NodeRole.LEADER).count();
                long targetTerm = snaps.stream().mapToLong(NodeSnapshot::currentTerm).max().orElse(0);
                return leaders == 1
                        && targetTerm >= newTerm
                        && snaps.stream().allMatch(s -> s.currentTerm() == targetTerm);
            }, 5_000, "Cluster should converge to a single leader and term after partition heal");

            assertEquals(NodeRole.FOLLOWER, initialLeader.snapshot().role());
        } finally {
            closeAll(cluster);
        }
    }

    @Test
    void followerRejectsCandidateWithStaleLogButAdvancesTerm() throws Exception {
        NodeHarness harness = createSingleNodeHarness("node-1", tempDir.resolve("stale-log"));
        try {
            harness.wal().append(new LogEntry(1L, 2L, Command.put("k", "v1")));
            harness.wal().append(new LogEntry(2L, 2L, Command.put("k2", "v2")));

            // Higher candidate term (5), but lower lastLogTerm (1 < 2) -> must deny vote & advance term.
            RequestVoteResponse lowerTermLog = harness.node().handleRequestVote(
                    RequestVoteRequest.newBuilder()
                            .setTerm(5).setCandidateId("node-2").setLastLogIndex(10).setLastLogTerm(1).build());
            assertFalse(lowerTermLog.getVoteGranted());
            assertEquals(5L, lowerTermLog.getTerm());
            assertEquals(5L, harness.metadataStore().load().currentTerm());

            // Same lastLogTerm (2), but shorter log (1 < 2) -> must deny vote.
            RequestVoteResponse shorterLog = harness.node().handleRequestVote(
                    RequestVoteRequest.newBuilder()
                            .setTerm(5).setCandidateId("node-2").setLastLogIndex(1).setLastLogTerm(2).build());
            assertFalse(shorterLog.getVoteGranted());

            // Equally up-to-date log (term 2, index 2) -> must grant vote.
            RequestVoteResponse upToDate = harness.node().handleRequestVote(
                    RequestVoteRequest.newBuilder()
                            .setTerm(5).setCandidateId("node-2").setLastLogIndex(2).setLastLogTerm(2).build());
            assertTrue(upToDate.getVoteGranted());
        } finally {
            harness.close();
        }
    }

    @Test
    void votePerTermIsPersistedAcrossRestart() throws Exception {
        Path nodeDir = tempDir.resolve("persist-vote");
        ClusterConfig config = singleNodeConfig("node-1", freePort(), nodeDir);

        try (WriteAheadLog wal = WriteAheadLog.open(nodeDir.resolve("raft.wal"));
             RaftTransport transport = new GrpcRaftTransport()) {
            MetadataStore store = new MetadataStore(nodeDir.resolve("metadata.state"));
            RaftNode node = new RaftNode(config, store, wal, new KvStateMachine(), transport);

            RequestVoteResponse granted = node.handleRequestVote(
                    RequestVoteRequest.newBuilder()
                            .setTerm(2).setCandidateId("node-2").setLastLogIndex(0).setLastLogTerm(0).build());
            assertTrue(granted.getVoteGranted());

            RequestVoteResponse deniedSameTerm = node.handleRequestVote(
                    RequestVoteRequest.newBuilder()
                            .setTerm(2).setCandidateId("node-3").setLastLogIndex(0).setLastLogTerm(0).build());
            assertFalse(deniedSameTerm.getVoteGranted());
        }

        // Simulate restart on the exact same data directory.
        try (WriteAheadLog wal = WriteAheadLog.open(nodeDir.resolve("raft.wal"));
             RaftTransport transport = new GrpcRaftTransport()) {
            MetadataStore reloadedStore = new MetadataStore(nodeDir.resolve("metadata.state"));
            RaftNode restarted = new RaftNode(config, reloadedStore, wal, new KvStateMachine(), transport);

            // Still rejects node-3 in term 2.
            assertFalse(restarted.handleRequestVote(
                    RequestVoteRequest.newBuilder()
                            .setTerm(2).setCandidateId("node-3").setLastLogIndex(0).setLastLogTerm(0).build())
                    .getVoteGranted());

            // Idempotently grants again to node-2 in term 2.
            assertTrue(restarted.handleRequestVote(
                    RequestVoteRequest.newBuilder()
                            .setTerm(2).setCandidateId("node-2").setLastLogIndex(0).setLastLogTerm(0).build())
                    .getVoteGranted());
        }
    }

    @Test
    void singleNodeClusterElectsItselfImmediately() throws Exception {
        NodeHarness single = createSingleNodeHarness("solo", tempDir.resolve("solo"));
        try {
            single.node().start();
            awaitCondition(() -> single.node().snapshot().role() == NodeRole.LEADER,
                    2_000, "Single node should elect itself leader");
            assertEquals(1L, single.node().snapshot().currentTerm());
        } finally {
            single.close();
        }
    }

    @Test
    void appendEntriesRejectsStaleTermAndChecksPrevLogMatch() throws Exception {
        NodeHarness harness = createSingleNodeHarness("node-1", tempDir.resolve("ae-check"));
        try {
            harness.wal().append(new LogEntry(1L, 1L, Command.put("a", "1")));
            harness.node().handleRequestVote(RequestVoteRequest.newBuilder()
                    .setTerm(3L).setCandidateId("node-2").setLastLogIndex(1L).setLastLogTerm(1L).build());

            AppendEntriesResponse staleTerm = harness.node().handleAppendEntries(
                    AppendEntriesRequest.newBuilder().setTerm(2L).setLeaderId("node-2").build());
            assertFalse(staleTerm.getSuccess());
            assertEquals(3L, staleTerm.getTerm());

            AppendEntriesResponse mismatchedPrevTerm = harness.node().handleAppendEntries(
                    AppendEntriesRequest.newBuilder()
                            .setTerm(3L).setLeaderId("node-2").setPrevLogIndex(1L).setPrevLogTerm(2L).build());
            assertFalse(mismatchedPrevTerm.getSuccess());
            assertEquals(1L, mismatchedPrevTerm.getConflictIndex());
            assertEquals(1L, mismatchedPrevTerm.getConflictTerm());

            AppendEntriesResponse matchingHeartbeat = harness.node().handleAppendEntries(
                    AppendEntriesRequest.newBuilder()
                            .setTerm(3L).setLeaderId("node-2").setPrevLogIndex(1L).setPrevLogTerm(1L).build());
            assertTrue(matchingHeartbeat.getSuccess());
            assertEquals("node-2", harness.node().snapshot().leaderId());
        } finally {
            harness.close();
        }
    }

    private List<NodeHarness> startCluster(int size) throws IOException {
        List<ClusterConfig.PeerAddress> members = new ArrayList<>();
        for (int i = 1; i <= size; i++) {
            members.add(new ClusterConfig.PeerAddress("node-" + i, "127.0.0.1", freePort()));
        }
        Map<String, ClusterConfig.PeerAddress> indexed = ClusterConfig.indexMembers(members);

        List<NodeHarness> harnesses = new ArrayList<>();
        for (ClusterConfig.PeerAddress self : members) {
            Path dir = tempDir.resolve(self.nodeId());
            ClusterConfig config = new ClusterConfig(
                    self.nodeId(), indexed, 180, 340, 50, 120, dir, 0);
            MetadataStore store = new MetadataStore(dir.resolve("metadata.state"));
            WriteAheadLog wal = WriteAheadLog.open(dir.resolve("raft.wal"));
            RaftTransport transport = new GrpcRaftTransport();
            RaftNode node = new RaftNode(config, store, wal, new KvStateMachine(), transport);
            RaftRpcServer server = new RaftRpcServer(self.port(), new RaftGrpcService(node));
            server.start();
            harnesses.add(new NodeHarness(node, server, transport, store, wal));
        }
        for (NodeHarness h : harnesses) {
            h.node().start();
        }
        return harnesses;
    }

    private NodeHarness createSingleNodeHarness(String nodeId, Path dir) throws IOException {
        int port = freePort();
        ClusterConfig config = singleNodeConfig(nodeId, port, dir);
        MetadataStore store = new MetadataStore(dir.resolve("metadata.state"));
        WriteAheadLog wal = WriteAheadLog.open(dir.resolve("raft.wal"));
        RaftTransport transport = new GrpcRaftTransport();
        RaftNode node = new RaftNode(config, store, wal, new KvStateMachine(), transport);
        RaftRpcServer server = new RaftRpcServer(port, new RaftGrpcService(node));
        return new NodeHarness(node, server, transport, store, wal);
    }

    private static ClusterConfig singleNodeConfig(String nodeId, int port, Path dir) {
        var self = new ClusterConfig.PeerAddress(nodeId, "127.0.0.1", port);
        return new ClusterConfig(
                nodeId, ClusterConfig.indexMembers(List.of(self)), 150, 260, 50, 100, dir, 0);
    }

    private static RaftNode awaitSingleLeader(List<NodeHarness> nodes, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            List<RaftNode> leaders = nodes.stream()
                    .map(NodeHarness::node)
                    .filter(n -> n.isAlive() && n.snapshot().role() == NodeRole.LEADER)
                    .toList();
            if (leaders.size() == 1) {
                return leaders.get(0);
            }
            Thread.sleep(25);
        }
        throw new AssertionError("Timed out waiting for a single leader. States: "
                + nodes.stream().map(h -> h.node().snapshot()).toList());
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

    private static void closeAll(List<NodeHarness> harnesses) {
        for (NodeHarness h : harnesses) {
            try {
                h.close();
            } catch (IOException ignored) {
                // Best-effort cleanup.
            }
        }
    }
}
