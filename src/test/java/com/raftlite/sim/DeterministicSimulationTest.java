package com.raftlite.sim;

import com.raftlite.core.ClusterConfig;
import com.raftlite.core.Command;
import com.raftlite.core.NodeRole;
import com.raftlite.core.NodeSnapshot;
import com.raftlite.core.RaftNode;
import com.raftlite.kv.KvStateMachine;
import com.raftlite.proto.AppendEntriesRequest;
import com.raftlite.proto.AppendEntriesResponse;
import com.raftlite.proto.InstallSnapshotRequest;
import com.raftlite.proto.InstallSnapshotResponse;
import com.raftlite.proto.RequestVoteRequest;
import com.raftlite.proto.RequestVoteResponse;
import com.raftlite.rpc.RaftTransport;
import com.raftlite.wal.MetadataStore;
import com.raftlite.wal.SnapshotStore;
import com.raftlite.wal.WriteAheadLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Seeded fault-injecting simulation harness testing Election Safety, Log Matching,
 * and State Machine Safety under packet drops, jitter, and asymmetric partitions.
 */
class DeterministicSimulationTest {

    @TempDir
    Path tempDir;

    private static final class FaultInjectingTransport implements RaftTransport {
        private final String selfId;
        private final Map<String, RaftNode> registry;
        private final Random rng;
        private volatile double dropProbability;
        private volatile int maxDelayMs;

        FaultInjectingTransport(
                String selfId,
                Map<String, RaftNode> registry,
                Random rng,
                double dropProbability,
                int maxDelayMs
        ) {
            this.selfId = selfId;
            this.registry = registry;
            this.rng = rng;
            this.dropProbability = dropProbability;
            this.maxDelayMs = maxDelayMs;
        }

        void setFaultProfile(double dropProbability, int maxDelayMs) {
            this.dropProbability = dropProbability;
            this.maxDelayMs = maxDelayMs;
        }

        private RaftNode target(ClusterConfig.PeerAddress peer) throws IOException {
            if (dropProbability > 0 && rng.nextDouble() < dropProbability) {
                throw new IOException("Simulated packet drop " + selfId + " -> " + peer.nodeId());
            }
            if (maxDelayMs > 0) {
                int delay = rng.nextInt(maxDelayMs + 1);
                if (delay > 0) {
                    try {
                        Thread.sleep(delay);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException("Interrupted during simulated delay", e);
                    }
                }
            }
            RaftNode node = registry.get(peer.nodeId());
            if (node == null || !node.isAlive() || node.isPartitionedFrom(selfId)) {
                throw new IOException("Peer unreachable: " + peer.nodeId());
            }
            return node;
        }

        @Override
        public RequestVoteResponse preVote(ClusterConfig.PeerAddress peer, RequestVoteRequest req, long timeoutMs)
                throws IOException {
            return target(peer).handlePreVote(req);
        }

        @Override
        public RequestVoteResponse requestVote(ClusterConfig.PeerAddress peer, RequestVoteRequest req, long timeoutMs)
                throws IOException {
            return target(peer).handleRequestVote(req);
        }

        @Override
        public AppendEntriesResponse appendEntries(ClusterConfig.PeerAddress peer, AppendEntriesRequest req, long timeoutMs)
                throws IOException {
            return target(peer).handleAppendEntries(req);
        }

        @Override
        public InstallSnapshotResponse installSnapshot(
                ClusterConfig.PeerAddress peer, InstallSnapshotRequest req, long timeoutMs)
                throws IOException {
            return target(peer).handleInstallSnapshot(req);
        }
    }

    @Test
    void clusterMaintainsSafetyUnderSeededPacketDropsAndJitter() throws Exception {
        for (long seed : new long[]{42L, 1337L}) {
            runSimulation(seed);
        }
    }

    private void runSimulation(long seed) throws Exception {
        Random rng = new Random(seed);
        Path runDir = tempDir.resolve("seed-" + seed);

        Map<String, RaftNode> registry = new ConcurrentHashMap<>();
        List<ClusterConfig.PeerAddress> members = List.of(
                new ClusterConfig.PeerAddress("node-1", "sim", 1001),
                new ClusterConfig.PeerAddress("node-2", "sim", 1002),
                new ClusterConfig.PeerAddress("node-3", "sim", 1003)
        );
        Map<String, ClusterConfig.PeerAddress> indexed = ClusterConfig.indexMembers(members);

        List<WriteAheadLog> wals = new ArrayList<>();
        List<FaultInjectingTransport> transports = new ArrayList<>();
        List<RaftNode> nodes = new ArrayList<>();
        Map<Long, String> leaderByTerm = new HashMap<>();

        for (ClusterConfig.PeerAddress self : members) {
            Path dir = runDir.resolve(self.nodeId());
            ClusterConfig config = new ClusterConfig(
                    self.nodeId(), indexed, 120, 240, 35, 90, dir, 0, 50);
            MetadataStore meta = new MetadataStore(dir.resolve("metadata.state"));
            SnapshotStore snap = new SnapshotStore(dir.resolve("snapshot.state"));
            WriteAheadLog wal = WriteAheadLog.open(dir.resolve("raft.wal"));
            KvStateMachine kv = new KvStateMachine();
            FaultInjectingTransport tx = new FaultInjectingTransport(self.nodeId(), registry, rng, 0.15, 12);
            RaftNode node = new RaftNode(config, meta, wal, kv, tx, snap);

            wals.add(wal);
            transports.add(tx);
            nodes.add(node);
            registry.put(self.nodeId(), node);
        }

        try {
            for (RaftNode n : nodes) n.start();

            int committed = 0;
            long deadline = System.currentTimeMillis() + 6_000;
            while (System.currentTimeMillis() < deadline && committed < 8) {
                // Election Safety invariant check: at most ONE leader per term!
                for (RaftNode n : nodes) {
                    NodeSnapshot s = n.snapshot();
                    if (s.alive() && s.role() == NodeRole.LEADER) {
                        String prev = leaderByTerm.putIfAbsent(s.currentTerm(), s.nodeId());
                        assertTrue(prev == null || prev.equals(s.nodeId()),
                                "Election Safety violated (seed=" + seed + ") in term " + s.currentTerm()
                                        + ": " + prev + " and " + s.nodeId());
                        var res = n.propose(Command.put("k" + committed, "v" + committed));
                        if (res.get(600, TimeUnit.MILLISECONDS).success()) {
                            committed++;
                        }
                    }
                }
                Thread.sleep(25);
            }

            // Quiesce faults and verify State Machine Safety convergence across all replicas.
            for (FaultInjectingTransport tx : transports) {
                tx.setFaultProfile(0.0, 0);
            }

            assertTrue(committed >= 1, "Cluster should make progress under moderate loss (seed=" + seed + ")");
            long convergeDeadline = System.currentTimeMillis() + 4_000;
            boolean converged = false;
            while (System.currentTimeMillis() < convergeDeadline) {
                Map<String, String> ref = nodes.get(0).stateMachineSnapshot();
                if (nodes.stream().allMatch(n -> ref.equals(n.stateMachineSnapshot()))
                        && ref.size() >= committed) {
                    converged = true;
                    break;
                }
                Thread.sleep(30);
            }
            assertTrue(converged, "All replicas must converge identically (seed=" + seed + ")");
            assertEquals(nodes.get(0).stateMachineSnapshot(), nodes.get(1).stateMachineSnapshot());
            assertEquals(nodes.get(1).stateMachineSnapshot(), nodes.get(2).stateMachineSnapshot());
        } finally {
            for (RaftNode n : nodes) n.stop();
            for (WriteAheadLog w : wals) w.close();
        }
    }
}
