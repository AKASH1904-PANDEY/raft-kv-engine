package com.raftlite.core;

import com.raftlite.kv.KvStateMachine;
import com.raftlite.proto.AppendEntriesRequest;
import com.raftlite.proto.AppendEntriesResponse;
import com.raftlite.proto.DeleteRequest;
import com.raftlite.proto.DeleteResponse;
import com.raftlite.proto.GetRequest;
import com.raftlite.proto.GetResponse;
import com.raftlite.proto.KvServiceGrpc;
import com.raftlite.proto.PutRequest;
import com.raftlite.proto.PutResponse;
import com.raftlite.proto.RequestVoteRequest;
import com.raftlite.rpc.GrpcRaftTransport;
import com.raftlite.rpc.KvGrpcService;
import com.raftlite.rpc.RaftGrpcService;
import com.raftlite.rpc.RaftRpcServer;
import com.raftlite.rpc.RaftTransport;
import com.raftlite.wal.MetadataStore;
import com.raftlite.wal.WriteAheadLog;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LogReplicationTest {

    @TempDir
    Path tempDir;

    private record NodeHarness(
            RaftNode node,
            RaftRpcServer server,
            RaftTransport transport,
            MetadataStore metadataStore,
            WriteAheadLog wal,
            KvStateMachine kv,
            int port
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
    void threeNodeClusterReplicatesAndCommitsPutsAndDeletes() throws Exception {
        List<NodeHarness> cluster = startCluster(3);
        try {
            RaftNode leader = awaitSingleLeader(cluster, 5_000);

            assertTrue(leader.propose(Command.put("k1", "v1")).get(3, TimeUnit.SECONDS).success());
            assertTrue(leader.propose(Command.put("k2", "v2")).get(3, TimeUnit.SECONDS).success());
            assertTrue(leader.propose(Command.delete("k1")).get(3, TimeUnit.SECONDS).success());
            assertTrue(leader.propose(Command.put("k3", "v3")).get(3, TimeUnit.SECONDS).success());

            long leaderLastIndex = leader.snapshot().lastLogIndex();
            assertTrue(leaderLastIndex >= 5L, "Expected NOOP + 4 commands");

            awaitCondition(() -> cluster.stream().allMatch(h ->
                    h.node().snapshot().commitIndex() >= leaderLastIndex
                            && h.node().snapshot().lastApplied() >= leaderLastIndex
                            && h.kv().get("k1").isEmpty()
                            && Optional.of("v2").equals(h.kv().get("k2"))
                            && Optional.of("v3").equals(h.kv().get("k3"))
            ), 5_000, "All replicas must converge on committed WAL and KV state");
        } finally {
            closeAll(cluster);
        }
    }

    @Test
    void writesCommitWithMinorityDownAndLaggingFollowerCatchesUp() throws Exception {
        List<NodeHarness> cluster = startCluster(3);
        try {
            RaftNode leader = awaitSingleLeader(cluster, 5_000);
            NodeHarness isolated = cluster.stream()
                    .filter(h -> !h.node().nodeId().equals(leader.nodeId()))
                    .findFirst().orElseThrow();

            // Partition one follower (quorum 2/3 remains healthy).
            leader.partitionFrom(isolated.node().nodeId());
            isolated.node().partitionFrom(leader.nodeId());
            for (NodeHarness other : cluster) {
                if (other != isolated && !other.node().nodeId().equals(leader.nodeId())) {
                    other.node().partitionFrom(isolated.node().nodeId());
                    isolated.node().partitionFrom(other.node().nodeId());
                }
            }

            // Writes must still commit via majority quorum.
            for (int i = 1; i <= 5; i++) {
                ClientWriteResult res = leader.propose(Command.put("item:" + i, "val-" + i))
                        .get(3, TimeUnit.SECONDS);
                assertTrue(res.success(), "Expected quorum write " + i + " to succeed");
            }
            assertTrue(isolated.kv().get("item:5").isEmpty(), "Isolated follower should lag behind");

            // Heal partition and verify automatic catch-up.
            for (NodeHarness h : cluster) {
                h.node().healAllPartitions();
            }

            awaitCondition(() ->
                    Optional.of("val-1").equals(isolated.kv().get("item:1"))
                            && Optional.of("val-5").equals(isolated.kv().get("item:5"))
                            && isolated.node().snapshot().lastLogIndex() == leader.snapshot().lastLogIndex(),
                    5_000, "Lagging follower must catch up with all committed entries after partition heal");
        } finally {
            closeAll(cluster);
        }
    }

    @Test
    void leaderWithoutQuorumCannotCommitWrite() throws Exception {
        List<NodeHarness> cluster = startCluster(3);
        try {
            RaftNode leader = awaitSingleLeader(cluster, 5_000);
            List<NodeHarness> followers = cluster.stream()
                    .filter(h -> !h.node().nodeId().equals(leader.nodeId()))
                    .toList();

            // Isolate the leader from BOTH followers (1/3 reachable -> no quorum).
            for (NodeHarness f : followers) {
                leader.partitionFrom(f.node().nodeId());
                f.node().partitionFrom(leader.nodeId());
            }

            CompletableFuture<ClientWriteResult> pending = leader.propose(Command.put("uncommitted", "nope"));
            assertThrows(TimeoutException.class, () -> pending.get(350, TimeUnit.MILLISECONDS));

            // The uncommitted entry must NOT be applied on the isolated leader's state machine.
            assertTrue(leader.read("uncommitted", false).found() == false);

            // Heal and confirm leader steps down cleanly (followers elected a higher-term leader).
            for (NodeHarness h : cluster) {
                h.node().healAllPartitions();
            }
            awaitCondition(() -> !pending.isDone() || !pending.join().success(),
                    2_000, "Isolated write must not falsely succeed after losing leadership");
        } finally {
            closeAll(cluster);
        }
    }

    @Test
    void followerTruncatesConflictingSuffixAndPreservesMatchingPrefix() throws Exception {
        NodeHarness follower = createSingleNodeHarness("f1", tempDir.resolve("conflict"));
        try {
            // Follower has: [1:T1, 2:T1, 3:T1, 4:T2]
            follower.wal().appendAll(List.of(
                    new LogEntry(1L, 1L, Command.put("a", "1")),
                    new LogEntry(2L, 1L, Command.put("b", "stale")),
                    new LogEntry(3L, 1L, Command.put("c", "stale")),
                    new LogEntry(4L, 2L, Command.put("d", "stale"))
            ));
            // Advance follower term to 3.
            follower.node().handleRequestVote(RequestVoteRequest.newBuilder()
                    .setTerm(3L).setCandidateId("leader").setLastLogIndex(4L).setLastLogTerm(2L).build());

            // Leader probes at prevLogIndex=4, prevLogTerm=3 -> mismatch! Fast backtrack hint points to index 4 (term 2).
            AppendEntriesResponse mismatch = follower.node().handleAppendEntries(
                    AppendEntriesRequest.newBuilder()
                            .setTerm(3L).setLeaderId("leader").setPrevLogIndex(4L).setPrevLogTerm(3L).build());
            assertFalse(mismatch.getSuccess());
            assertEquals(4L, mismatch.getConflictIndex());
            assertEquals(2L, mismatch.getConflictTerm());

            // Leader sends matching prevLogIndex=1 (T1) and overwrites from index 2 with term 3 entries.
            LogEntry new2 = new LogEntry(2L, 3L, Command.put("b", "fresh"));
            LogEntry new3 = new LogEntry(3L, 3L, Command.put("c", "fresh"));
            AppendEntriesResponse repaired = follower.node().handleAppendEntries(
                    AppendEntriesRequest.newBuilder()
                            .setTerm(3L)
                            .setLeaderId("leader")
                            .setPrevLogIndex(1L)
                            .setPrevLogTerm(1L)
                            .addEntries(new2.toProto())
                            .addEntries(new3.toProto())
                            .setLeaderCommit(3L)
                            .build());
            assertTrue(repaired.getSuccess());
            assertEquals(3L, follower.wal().lastIndex());
            assertEquals(3L, follower.wal().lastTerm());
            assertEquals(Optional.of("1"), follower.kv().get("a"));
            assertEquals(Optional.of("fresh"), follower.kv().get("b"));
            assertEquals(Optional.of("fresh"), follower.kv().get("c"));
            assertTrue(follower.kv().get("d").isEmpty());
        } finally {
            follower.close();
        }
    }

    @Test
    void duplicateOlderAppendEntriesDoesNotTruncateMatchingSuffix() throws Exception {
        NodeHarness follower = createSingleNodeHarness("f1", tempDir.resolve("dup-ae"));
        try {
            LogEntry e1 = new LogEntry(1L, 1L, Command.put("k1", "v1"));
            LogEntry e2 = new LogEntry(2L, 1L, Command.put("k2", "v2"));
            LogEntry e3 = new LogEntry(3L, 1L, Command.put("k3", "v3"));

            // First receive [1, 2, 3].
            assertTrue(follower.node().handleAppendEntries(
                    AppendEntriesRequest.newBuilder()
                            .setTerm(1L).setLeaderId("leader")
                            .setPrevLogIndex(0L).setPrevLogTerm(0L)
                            .addEntries(e1.toProto()).addEntries(e2.toProto()).addEntries(e3.toProto())
                            .setLeaderCommit(3L).build()).getSuccess());

            // Delayed duplicate containing only [1, 2] must NOT truncate entry 3.
            assertTrue(follower.node().handleAppendEntries(
                    AppendEntriesRequest.newBuilder()
                            .setTerm(1L).setLeaderId("leader")
                            .setPrevLogIndex(0L).setPrevLogTerm(0L)
                            .addEntries(e1.toProto()).addEntries(e2.toProto())
                            .setLeaderCommit(2L).build()).getSuccess());

            assertEquals(3L, follower.wal().lastIndex());
            assertEquals(Optional.of("v3"), follower.kv().get("k3"));
            assertEquals(3L, follower.node().snapshot().commitIndex());
        } finally {
            follower.close();
        }
    }

    @Test
    void endToEndKvGrpcServiceSupportsWritesReadsDeletesAndLeaderHint() throws Exception {
        List<NodeHarness> cluster = startCluster(3);
        try {
            RaftNode leader = awaitSingleLeader(cluster, 5_000);
            NodeHarness leaderHarness = cluster.stream()
                    .filter(h -> h.node().nodeId().equals(leader.nodeId()))
                    .findFirst().orElseThrow();
            NodeHarness followerHarness = cluster.stream()
                    .filter(h -> !h.node().nodeId().equals(leader.nodeId()))
                    .findFirst().orElseThrow();

            ManagedChannel leaderCh = ManagedChannelBuilder.forAddress("127.0.0.1", leaderHarness.port()).usePlaintext().build();
            ManagedChannel followerCh = ManagedChannelBuilder.forAddress("127.0.0.1", followerHarness.port()).usePlaintext().build();
            try {
                KvServiceGrpc.KvServiceBlockingStub leaderKv = KvServiceGrpc.newBlockingStub(leaderCh);
                KvServiceGrpc.KvServiceBlockingStub followerKv = KvServiceGrpc.newBlockingStub(followerCh);

                // Writing to a follower must fail cleanly and return leaderHint.
                awaitCondition(() -> leader.nodeId().equals(followerHarness.node().snapshot().leaderId()),
                        2_000, "Follower should know current leader");
                PutResponse redirected = followerKv.put(PutRequest.newBuilder().setKey("x").setValue("1").build());
                assertFalse(redirected.getSuccess());
                assertEquals(leader.nodeId(), redirected.getLeaderHint());

                // Writing to the leader succeeds and commits.
                PutResponse putResp = leaderKv.put(PutRequest.newBuilder().setKey("lang").setValue("java17").build());
                assertTrue(putResp.getSuccess());
                assertTrue(putResp.getCommitIndex() >= 2L);

                GetResponse getResp = leaderKv.get(GetRequest.newBuilder().setKey("lang").setLinearizable(true).build());
                assertTrue(getResp.getFound());
                assertEquals("java17", getResp.getValue());

                DeleteResponse delResp = leaderKv.delete(DeleteRequest.newBuilder().setKey("lang").build());
                assertTrue(delResp.getSuccess());

                GetResponse missing = leaderKv.get(GetRequest.newBuilder().setKey("lang").setLinearizable(true).build());
                assertFalse(missing.getFound());
            } finally {
                leaderCh.shutdownNow();
                followerCh.shutdownNow();
            }
        } finally {
            closeAll(cluster);
        }
    }

    @Test
    void singleNodeClusterCommitsImmediately() throws Exception {
        NodeHarness single = createSingleNodeHarness("solo", tempDir.resolve("solo"));
        try {
            single.node().start();
            awaitCondition(() -> single.node().snapshot().role() == NodeRole.LEADER,
                    2_000, "Single node should elect itself");
            ClientWriteResult res = single.node().propose(Command.put("hello", "raft")).get(1, TimeUnit.SECONDS);
            assertTrue(res.success());
            assertEquals(Optional.of("raft"), single.kv().get("hello"));
        } finally {
            single.close();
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
            KvStateMachine kv = new KvStateMachine();
            RaftTransport transport = new GrpcRaftTransport();
            RaftNode node = new RaftNode(config, store, wal, kv, transport);
            RaftRpcServer server = new RaftRpcServer(
                    self.port(), List.of(new RaftGrpcService(node), new KvGrpcService(node)));
            server.start();
            harnesses.add(new NodeHarness(node, server, transport, store, wal, kv, self.port()));
        }
        for (NodeHarness h : harnesses) {
            h.node().start();
        }
        return harnesses;
    }

    private NodeHarness createSingleNodeHarness(String nodeId, Path dir) throws IOException {
        int port = freePort();
        var self = new ClusterConfig.PeerAddress(nodeId, "127.0.0.1", port);
        ClusterConfig config = new ClusterConfig(
                nodeId, ClusterConfig.indexMembers(List.of(self)), 150, 260, 50, 100, dir, 0);
        MetadataStore store = new MetadataStore(dir.resolve("metadata.state"));
        WriteAheadLog wal = WriteAheadLog.open(dir.resolve("raft.wal"));
        KvStateMachine kv = new KvStateMachine();
        RaftTransport transport = new GrpcRaftTransport();
        RaftNode node = new RaftNode(config, store, wal, kv, transport);
        RaftRpcServer server = new RaftRpcServer(
                port, List.of(new RaftGrpcService(node), new KvGrpcService(node)));
        return new NodeHarness(node, server, transport, store, wal, kv, port);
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
