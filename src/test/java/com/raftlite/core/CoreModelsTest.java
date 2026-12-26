package com.raftlite.core;

import com.raftlite.proto.AppendEntriesRequest;
import com.raftlite.proto.AppendEntriesResponse;
import com.raftlite.proto.LogEntryProto;
import com.raftlite.proto.PutRequest;
import com.raftlite.proto.RequestVoteRequest;
import com.raftlite.proto.RequestVoteResponse;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CoreModelsTest {

    @Test
    void persistentMetadataEnforcesMonotonicTermAndSingleVotePerTerm() {
        PersistentMetadata meta = PersistentMetadata.initial();
        assertEquals(0L, meta.currentTerm());
        assertNull(meta.votedFor());
        assertTrue(meta.canVoteFor("node-1"));

        PersistentMetadata term1 = meta.forNewTerm(1L);
        assertEquals(1L, term1.currentTerm());
        assertNull(term1.votedFor());

        // Cannot move backwards or stay on the same term via forNewTerm.
        assertThrows(IllegalArgumentException.class, () -> term1.forNewTerm(1L));
        assertThrows(IllegalArgumentException.class, () -> term1.forNewTerm(0L));

        // Can vote once, and idempotently confirm the same vote.
        PersistentMetadata voted = term1.withVote("node-1");
        assertEquals("node-1", voted.votedFor());
        assertTrue(voted.canVoteFor("node-1"));
        assertFalse(voted.canVoteFor("node-2"));
        assertEquals("node-1", voted.withVote("node-1").votedFor());

        // Cannot change vote within the same term.
        assertThrows(IllegalStateException.class, () -> voted.withVote("node-2"));

        // Advancing term clears the previous vote.
        PersistentMetadata term2 = voted.forNewTerm(2L);
        assertEquals(2L, term2.currentTerm());
        assertNull(term2.votedFor());
        assertTrue(term2.canVoteFor("node-2"));
    }

    @Test
    void commandAndLogEntryValidateAndRoundTripProtobuf() {
        Command put = Command.put("user:1", "alice", "req-101");
        assertEquals(put, Command.fromProto(put.toProto()));

        Command del = Command.delete("user:1", "req-102");
        assertEquals(del, Command.fromProto(del.toProto()));

        Command noop = Command.noop();
        assertEquals(noop, Command.fromProto(noop.toProto()));

        assertThrows(IllegalArgumentException.class, () -> Command.put("  ", "v"));
        assertThrows(NullPointerException.class, () -> Command.put("k", null));
        assertThrows(IllegalArgumentException.class, () -> new LogEntry(0, 1, put));
        assertThrows(IllegalArgumentException.class, () -> new LogEntry(1, 0, put));

        LogEntry entry = new LogEntry(1L, 2L, put);
        LogEntryProto proto = entry.toProto();
        assertEquals(entry, LogEntry.fromProto(proto));
    }

    @Test
    void clusterConfigComputesQuorumAndValidatesTimeouts() {
        var n1 = new ClusterConfig.PeerAddress("node-1", "localhost", 50051);
        var n2 = new ClusterConfig.PeerAddress("node-2", "localhost", 50052);
        var n3 = new ClusterConfig.PeerAddress("node-3", "localhost", 50053);
        var n4 = new ClusterConfig.PeerAddress("node-4", "localhost", 50054);
        var n5 = new ClusterConfig.PeerAddress("node-5", "localhost", 50055);

        ClusterConfig single = new ClusterConfig(
                "node-1", ClusterConfig.indexMembers(List.of(n1)),
                150, 300, 50, 100, Path.of("data/node-1"), 8081);
        assertEquals(1, single.quorumSize());
        assertTrue(single.remotePeers().isEmpty());

        ClusterConfig three = new ClusterConfig(
                "node-1", ClusterConfig.indexMembers(List.of(n1, n2, n3)),
                150, 300, 50, 100, Path.of("data/node-1"), 8081);
        assertEquals(3, three.clusterSize());
        assertEquals(2, three.quorumSize());
        assertEquals(2, three.remotePeers().size());

        ClusterConfig five = new ClusterConfig(
                "node-1", ClusterConfig.indexMembers(List.of(n1, n2, n3, n4, n5)),
                150, 300, 50, 100, Path.of("data/node-1"), 8081);
        assertEquals(5, five.clusterSize());
        assertEquals(3, five.quorumSize());

        assertThrows(IllegalArgumentException.class, () -> new ClusterConfig(
                "node-1", ClusterConfig.indexMembers(List.of(n1, n2, n3)),
                50, 300, 50, 100, Path.of("data/node-1"), 8081));
        assertThrows(IllegalArgumentException.class, () -> new ClusterConfig(
                "node-9", ClusterConfig.indexMembers(List.of(n1, n2, n3)),
                150, 300, 50, 100, Path.of("data/node-1"), 8081));
    }

    @Test
    void nodeSnapshotCopiesCollectionsDefensively() {
        List<LogEntry> mutableEntries = new ArrayList<>();
        mutableEntries.add(new LogEntry(1L, 1L, Command.put("k", "v")));
        Set<String> mutablePartitions = new HashSet<>();
        mutablePartitions.add("node-3");

        NodeSnapshot snapshot = new NodeSnapshot(
                "node-1", NodeRole.LEADER, 1L, "node-1", "node-1",
                1L, 1L, 1L, 1L, true, mutableEntries, mutablePartitions, 123456L);

        mutableEntries.clear();
        mutablePartitions.clear();

        assertEquals(1, snapshot.recentEntries().size());
        assertEquals(Set.of("node-3"), snapshot.partitionedFrom());
        assertThrows(UnsupportedOperationException.class, () -> snapshot.recentEntries().clear());
        assertThrows(UnsupportedOperationException.class, () -> snapshot.partitionedFrom().add("node-2"));
    }

    @Test
    void generatedRpcMessagesSerializeAndDeserialize() throws Exception {
        RequestVoteRequest rvReq = RequestVoteRequest.newBuilder()
                .setTerm(3).setCandidateId("node-2").setLastLogIndex(5).setLastLogTerm(2).build();
        assertEquals(rvReq, RequestVoteRequest.parseFrom(rvReq.toByteArray()));

        RequestVoteResponse rvResp = RequestVoteResponse.newBuilder()
                .setTerm(3).setVoteGranted(true).build();
        assertEquals(rvResp, RequestVoteResponse.parseFrom(rvResp.toByteArray()));

        LogEntry entry = new LogEntry(6L, 3L, Command.put("alpha", "beta", "r1"));
        AppendEntriesRequest aeReq = AppendEntriesRequest.newBuilder()
                .setTerm(3).setLeaderId("node-2").setPrevLogIndex(5).setPrevLogTerm(2)
                .addEntries(entry.toProto()).setLeaderCommit(5).build();
        assertEquals(aeReq, AppendEntriesRequest.parseFrom(aeReq.toByteArray()));

        AppendEntriesResponse aeResp = AppendEntriesResponse.newBuilder()
                .setTerm(3).setSuccess(false).setConflictIndex(4).setConflictTerm(2).build();
        assertEquals(aeResp, AppendEntriesResponse.parseFrom(aeResp.toByteArray()));

        PutRequest putReq = PutRequest.newBuilder().setKey("k").setValue("v").setRequestId("id-1").build();
        assertEquals(putReq, PutRequest.parseFrom(putReq.toByteArray()));
    }
}
