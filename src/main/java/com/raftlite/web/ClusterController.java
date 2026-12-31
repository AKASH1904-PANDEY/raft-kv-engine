package com.raftlite.web;

import com.raftlite.core.ClientReadResult;
import com.raftlite.core.ClientWriteResult;
import com.raftlite.core.ClusterConfig;
import com.raftlite.core.LogEntry;
import com.raftlite.core.NodeRole;
import com.raftlite.core.NodeRuntime;
import com.raftlite.core.NodeSnapshot;
import com.raftlite.core.RaftNode;
import com.raftlite.rpc.RaftKvClient;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Decoupled observability, metrics, and fault-injection facade for the web visualizer.
 */
public final class ClusterController implements Closeable {

    private static final int MAX_EVENTS = 40;
    private static final int MAX_LATENCY_SAMPLES = 24;

    private final Map<String, NodeRuntime> runtimes;
    private final List<String> nodeOrder;
    private final RaftKvClient kvClient;
    private final int quorumSize;

    private final ReentrantLock eventLock = new ReentrantLock();
    private final Deque<ClusterEvent> events = new ArrayDeque<>();
    private final Deque<Long> recentLatenciesMs = new ArrayDeque<>();
    private final Map<String, NodeRole> lastObservedRoles = new ConcurrentHashMap<>();
    private final Map<String, Long> lastObservedTerms = new ConcurrentHashMap<>();

    private record ClusterEvent(long timestampMs, String kind, String message) {
    }

    public ClusterController(List<NodeRuntime> nodeRuntimes) {
        Objects.requireNonNull(nodeRuntimes, "nodeRuntimes must not be null");
        if (nodeRuntimes.isEmpty()) {
            throw new IllegalArgumentException("ClusterController requires at least one node");
        }
        Map<String, NodeRuntime> map = new LinkedHashMap<>();
        List<ClusterConfig.PeerAddress> members = new ArrayList<>();
        for (NodeRuntime runtime : nodeRuntimes) {
            map.put(runtime.nodeId(), runtime);
            members.add(runtime.config().self());
        }
        this.runtimes = Map.copyOf(map);
        this.nodeOrder = List.copyOf(map.keySet());
        this.kvClient = new RaftKvClient(members);
        this.quorumSize = (nodeRuntimes.size() / 2) + 1;
        recordEvent("SYSTEM", "Visualizer attached to " + nodeRuntimes.size() + "-node cluster (quorum=" + quorumSize + ")");
    }

    public String clusterSnapshotJson() {
        List<NodeSnapshot> snapshots = new ArrayList<>(nodeOrder.size());
        NodeRuntime kvSource = null;
        long bestApplied = -1L;
        String currentLeaderId = null;

        for (String id : nodeOrder) {
            NodeRuntime runtime = runtimes.get(id);
            NodeSnapshot snap = runtime.snapshot();
            snapshots.add(snap);
            observeTransitions(snap);

            if (snap.alive() && snap.role() == NodeRole.LEADER) {
                currentLeaderId = id;
                kvSource = runtime;
                bestApplied = Long.MAX_VALUE;
            } else if (snap.alive() && snap.lastApplied() > bestApplied) {
                bestApplied = snap.lastApplied();
                kvSource = runtime;
            }
        }

        Map<String, String> kvState = (kvSource != null) ? kvSource.kvSnapshot() : Map.of();

        StringBuilder sb = new StringBuilder(2048);
        sb.append('{');
        sb.append("\"timestampMs\":").append(System.currentTimeMillis()).append(',');
        sb.append("\"clusterSize\":").append(nodeOrder.size()).append(',');
        sb.append("\"quorumSize\":").append(quorumSize).append(',');
        sb.append("\"leaderId\":").append(JsonWriter.quote(currentLeaderId)).append(',');

        sb.append("\"nodes\":[");
        for (int i = 0; i < snapshots.size(); i++) {
            if (i > 0) sb.append(',');
            NodeSnapshot s = snapshots.get(i);
            NodeRuntime r = runtimes.get(s.nodeId());
            RaftNode node = r.node();
            long baseIndex = (node != null && r.isRunning()) ? node.walBaseIndex() : 0L;
            long snaps = (node != null) ? node.snapshotsTaken() : 0L;

            sb.append('{');
            sb.append("\"nodeId\":").append(JsonWriter.quote(s.nodeId())).append(',');
            sb.append("\"address\":").append(JsonWriter.quote(r.config().self().target())).append(',');
            sb.append("\"role\":").append(JsonWriter.quote(s.role().name())).append(',');
            sb.append("\"alive\":").append(s.alive()).append(',');
            sb.append("\"currentTerm\":").append(s.currentTerm()).append(',');
            sb.append("\"votedFor\":").append(JsonWriter.quote(s.votedFor())).append(',');
            sb.append("\"leaderId\":").append(JsonWriter.quote(s.leaderId())).append(',');
            sb.append("\"commitIndex\":").append(s.commitIndex()).append(',');
            sb.append("\"lastApplied\":").append(s.lastApplied()).append(',');
            sb.append("\"lastLogIndex\":").append(s.lastLogIndex()).append(',');
            sb.append("\"lastLogTerm\":").append(s.lastLogTerm()).append(',');
            sb.append("\"baseIndex\":").append(baseIndex).append(',');
            sb.append("\"snapshots\":").append(snaps).append(',');
            sb.append("\"walBytes\":").append(r.walFileSizeBytes()).append(',');
            sb.append("\"kvSize\":").append(r.kvSnapshot().size()).append(',');

            sb.append("\"partitionedFrom\":[");
            int pIdx = 0;
            for (String peerId : s.partitionedFrom()) {
                if (pIdx++ > 0) sb.append(',');
                sb.append(JsonWriter.quote(peerId));
            }
            sb.append("],");

            sb.append("\"recentEntries\":[");
            List<LogEntry> entries = s.recentEntries();
            for (int e = 0; e < entries.size(); e++) {
                if (e > 0) sb.append(',');
                LogEntry entry = entries.get(e);
                sb.append('{');
                sb.append("\"index\":").append(entry.index()).append(',');
                sb.append("\"term\":").append(entry.term()).append(',');
                sb.append("\"type\":").append(JsonWriter.quote(entry.command().type().name())).append(',');
                sb.append("\"key\":").append(JsonWriter.quote(entry.command().key())).append(',');
                sb.append("\"value\":").append(JsonWriter.quote(entry.command().value())).append(',');
                sb.append("\"committed\":").append(entry.index() <= s.commitIndex());
                sb.append('}');
            }
            sb.append(']');
            sb.append('}');
        }
        sb.append("],");

        sb.append("\"kv\":{");
        int kvIdx = 0;
        for (Map.Entry<String, String> entry : kvState.entrySet()) {
            if (kvIdx++ > 0) sb.append(',');
            sb.append(JsonWriter.quote(entry.getKey())).append(':').append(JsonWriter.quote(entry.getValue()));
        }
        sb.append("},");

        sb.append("\"latenciesMs\":[");
        eventLock.lock();
        try {
            int lIdx = 0;
            for (Long lat : recentLatenciesMs) {
                if (lIdx++ > 0) sb.append(',');
                sb.append(lat);
            }
            sb.append("],\"events\":[");
            int evIdx = 0;
            for (ClusterEvent ev : events) {
                if (evIdx++ > 0) sb.append(',');
                sb.append('{');
                sb.append("\"timestampMs\":").append(ev.timestampMs()).append(',');
                sb.append("\"kind\":").append(JsonWriter.quote(ev.kind())).append(',');
                sb.append("\"message\":").append(JsonWriter.quote(ev.message()));
                sb.append('}');
            }
        } finally {
            eventLock.unlock();
        }
        sb.append("]}");
        return sb.toString();
    }

    /**
     * Renders cluster metrics in Prometheus text exposition format.
     */
    public String prometheusMetrics() {
        StringBuilder sb = new StringBuilder(1024);
        sb.append("# HELP raft_node_up Whether the Raft node is running (1) or stopped (0).\n");
        sb.append("# TYPE raft_node_up gauge\n");
        sb.append("# HELP raft_term Current monotonic Raft term.\n");
        sb.append("# TYPE raft_term gauge\n");
        sb.append("# HELP raft_commit_index Highest committed log index.\n");
        sb.append("# TYPE raft_commit_index gauge\n");
        sb.append("# HELP raft_last_applied Highest log index applied to KV state machine.\n");
        sb.append("# TYPE raft_last_applied gauge\n");
        sb.append("# HELP raft_wal_bytes WAL file size in bytes.\n");
        sb.append("# TYPE raft_wal_bytes gauge\n");
        sb.append("# HELP raft_kv_keys Number of keys in local KV state machine.\n");
        sb.append("# TYPE raft_kv_keys gauge\n");
        sb.append("# HELP raft_elections_total Total real elections started.\n");
        sb.append("# TYPE raft_elections_total counter\n");
        sb.append("# HELP raft_prevotes_total Total PreVote rounds started.\n");
        sb.append("# TYPE raft_prevotes_total counter\n");
        sb.append("# HELP raft_readindex_checks_total Total linearizable ReadIndex quorum checks.\n");
        sb.append("# TYPE raft_readindex_checks_total counter\n");
        sb.append("# HELP raft_snapshots_total Total snapshots created or installed.\n");
        sb.append("# TYPE raft_snapshots_total counter\n");
        sb.append("# HELP raft_group_commit_batches_total Total WAL group-commit batches.\n");
        sb.append("# TYPE raft_group_commit_batches_total counter\n");

        for (String id : nodeOrder) {
            NodeRuntime r = runtimes.get(id);
            NodeSnapshot s = r.snapshot();
            RaftNode node = r.node();
            String label = "{node=\"" + id + "\"}";
            sb.append("raft_node_up").append(label).append(' ').append(s.alive() ? 1 : 0).append('\n');
            sb.append("raft_term").append(label).append(' ').append(s.currentTerm()).append('\n');
            sb.append("raft_commit_index").append(label).append(' ').append(s.commitIndex()).append('\n');
            sb.append("raft_last_applied").append(label).append(' ').append(s.lastApplied()).append('\n');
            sb.append("raft_wal_bytes").append(label).append(' ').append(r.walFileSizeBytes()).append('\n');
            sb.append("raft_kv_keys").append(label).append(' ').append(r.kvSnapshot().size()).append('\n');
            if (node != null) {
                sb.append("raft_elections_total").append(label).append(' ').append(node.electionsStarted()).append('\n');
                sb.append("raft_prevotes_total").append(label).append(' ').append(node.preVotesStarted()).append('\n');
                sb.append("raft_readindex_checks_total").append(label).append(' ').append(node.readIndexChecks()).append('\n');
                sb.append("raft_snapshots_total").append(label).append(' ').append(node.snapshotsTaken()).append('\n');
                sb.append("raft_group_commit_batches_total").append(label).append(' ').append(node.groupCommitBatches()).append('\n');
            }
        }
        return sb.toString();
    }

    public void killNode(String nodeId) {
        NodeRuntime runtime = requireRuntime(nodeId);
        runtime.kill();
        recordEvent("FAULT", "Killed " + nodeId + " (WAL & metadata preserved on disk)");
    }

    public void restartNode(String nodeId) throws IOException {
        NodeRuntime runtime = requireRuntime(nodeId);
        runtime.restart();
        recordEvent("RECOVERY", "Restarted " + nodeId + " from durable WAL & snapshot");
    }

    public void isolateNode(String nodeId) {
        NodeRuntime target = requireRuntime(nodeId);
        for (String otherId : nodeOrder) {
            if (otherId.equals(nodeId)) {
                continue;
            }
            NodeRuntime other = runtimes.get(otherId);
            if (target.node() != null) {
                target.node().partitionFrom(otherId);
            }
            if (other.node() != null) {
                other.node().partitionFrom(nodeId);
            }
        }
        recordEvent("PARTITION", "Isolated " + nodeId + " from all peers");
    }

    public void partitionLink(String nodeA, String nodeB) {
        NodeRuntime a = requireRuntime(nodeA);
        NodeRuntime b = requireRuntime(nodeB);
        if (a.node() != null) a.node().partitionFrom(nodeB);
        if (b.node() != null) b.node().partitionFrom(nodeA);
        recordEvent("PARTITION", "Partitioned link " + nodeA + " <-> " + nodeB);
    }

    public void healLink(String nodeA, String nodeB) {
        NodeRuntime a = requireRuntime(nodeA);
        NodeRuntime b = requireRuntime(nodeB);
        if (a.node() != null) a.node().healPartition(nodeB);
        if (b.node() != null) b.node().healPartition(nodeA);
        recordEvent("HEAL", "Healed link " + nodeA + " <-> " + nodeB);
    }

    public void healNode(String nodeId) {
        NodeRuntime target = requireRuntime(nodeId);
        if (target.node() != null) {
            target.node().healAllPartitions();
        }
        for (NodeRuntime other : runtimes.values()) {
            if (other.node() != null) {
                other.node().healPartition(nodeId);
            }
        }
        recordEvent("HEAL", "Healed all partitions involving " + nodeId);
    }

    public void healAll() {
        for (NodeRuntime runtime : runtimes.values()) {
            if (runtime.node() != null) {
                runtime.node().healAllPartitions();
            }
        }
        recordEvent("HEAL", "Healed all network partitions across cluster");
    }

    public ClientWriteResult put(String key, String value) {
        long t0 = System.nanoTime();
        ClientWriteResult res = kvClient.put(key, value);
        long ms = (System.nanoTime() - t0) / 1_000_000L;
        if (res.success()) {
            recordLatency(ms);
            recordEvent("WRITE", "PUT " + key + "=" + value + " committed (idx=" + res.commitIndex()
                    + ", T" + res.term() + ", " + ms + "ms via " + res.leaderHint() + ")");
        } else {
            recordEvent("ERROR", "PUT " + key + " failed: " + res.error());
        }
        return res;
    }

    public ClientWriteResult delete(String key) {
        long t0 = System.nanoTime();
        ClientWriteResult res = kvClient.delete(key);
        long ms = (System.nanoTime() - t0) / 1_000_000L;
        if (res.success()) {
            recordLatency(ms);
            recordEvent("WRITE", "DELETE " + key + " committed (idx=" + res.commitIndex()
                    + ", T" + res.term() + ", " + ms + "ms via " + res.leaderHint() + ")");
        } else {
            recordEvent("ERROR", "DELETE " + key + " failed: " + res.error());
        }
        return res;
    }

    public ClientWriteResult compareAndSwap(String key, String expectedValue, String newValue) {
        long t0 = System.nanoTime();
        ClientWriteResult res = kvClient.compareAndSwap(key, expectedValue, newValue);
        long ms = (System.nanoTime() - t0) / 1_000_000L;
        if (res.success()) {
            recordLatency(ms);
            recordEvent("WRITE", "CAS " + key + " (" + (res.conditionMatched() ? "SWAPPED" : "MISS")
                    + ", idx=" + res.commitIndex() + ", " + ms + "ms)");
        } else {
            recordEvent("ERROR", "CAS " + key + " failed: " + res.error());
        }
        return res;
    }

    public ClientWriteResult increment(String key, long delta) {
        long t0 = System.nanoTime();
        ClientWriteResult res = kvClient.increment(key, delta);
        long ms = (System.nanoTime() - t0) / 1_000_000L;
        if (res.success()) {
            recordLatency(ms);
            recordEvent("WRITE", "INCR " + key + " (" + (delta >= 0 ? "+" : "") + delta
                    + " -> " + res.resultValue() + ", idx=" + res.commitIndex() + ", " + ms + "ms)");
        } else {
            recordEvent("ERROR", "INCR " + key + " failed: " + res.error());
        }
        return res;
    }

    public ClientReadResult get(String key, boolean linearizable) {
        return kvClient.get(key, linearizable);
    }

    public Collection<NodeRuntime> runtimes() {
        return runtimes.values();
    }

    private NodeRuntime requireRuntime(String nodeId) {
        NodeRuntime runtime = runtimes.get(nodeId);
        if (runtime == null) {
            throw new IllegalArgumentException("Unknown nodeId: " + nodeId);
        }
        return runtime;
    }

    private void observeTransitions(NodeSnapshot snap) {
        NodeRole prevRole = lastObservedRoles.put(snap.nodeId(), snap.role());
        Long prevTerm = lastObservedTerms.put(snap.nodeId(), snap.currentTerm());

        if (prevRole != null && prevRole != snap.role() && snap.alive()) {
            if (snap.role() == NodeRole.LEADER) {
                recordEvent("ELECTION", snap.nodeId() + " elected LEADER for term " + snap.currentTerm());
            } else if (snap.role() == NodeRole.CANDIDATE) {
                recordEvent("ELECTION", snap.nodeId() + " started election (term " + snap.currentTerm() + ")");
            } else if (prevRole == NodeRole.LEADER) {
                recordEvent("ELECTION", snap.nodeId() + " stepped down to FOLLOWER (term " + snap.currentTerm() + ")");
            }
        } else if (prevTerm != null && snap.currentTerm() > prevTerm && snap.alive()) {
            recordEvent("TERM", snap.nodeId() + " advanced term " + prevTerm + " -> " + snap.currentTerm());
        }
    }

    private void recordLatency(long ms) {
        eventLock.lock();
        try {
            recentLatenciesMs.addLast(ms);
            while (recentLatenciesMs.size() > MAX_LATENCY_SAMPLES) {
                recentLatenciesMs.removeFirst();
            }
        } finally {
            eventLock.unlock();
        }
    }

    private void recordEvent(String kind, String message) {
        eventLock.lock();
        try {
            events.addFirst(new ClusterEvent(System.currentTimeMillis(), kind, message));
            while (events.size() > MAX_EVENTS) {
                events.removeLast();
            }
        } finally {
            eventLock.unlock();
        }
    }

    @Override
    public void close() {
        kvClient.close();
    }
}
