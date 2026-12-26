package com.raftlite.web;

import com.raftlite.core.ClientReadResult;
import com.raftlite.core.ClientWriteResult;
import com.raftlite.core.ClusterConfig;
import com.raftlite.core.LogEntry;
import com.raftlite.core.NodeRole;
import com.raftlite.core.NodeRuntime;
import com.raftlite.core.NodeSnapshot;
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
 * Decoupled observability and fault-injection facade for the web visualizer.
 *
 * <p>Reads only immutable {@link NodeSnapshot} instances and interacts with nodes strictly
 * through {@link NodeRuntime} lifecycle/partition controls and {@link RaftKvClient}.
 */
public final class ClusterController implements Closeable {

    private static final int MAX_EVENTS = 40;

    private final Map<String, NodeRuntime> runtimes;
    private final List<String> nodeOrder;
    private final RaftKvClient kvClient;
    private final int quorumSize;

    private final ReentrantLock eventLock = new ReentrantLock();
    private final Deque<ClusterEvent> events = new ArrayDeque<>();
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

        sb.append("\"events\":[");
        eventLock.lock();
        try {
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

    public void killNode(String nodeId) {
        NodeRuntime runtime = requireRuntime(nodeId);
        runtime.kill();
        recordEvent("FAULT", "Killed " + nodeId + " (WAL & metadata preserved on disk)");
    }

    public void restartNode(String nodeId) throws IOException {
        NodeRuntime runtime = requireRuntime(nodeId);
        runtime.restart();
        recordEvent("RECOVERY", "Restarted " + nodeId + " from durable WAL & metadata");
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
        if (a.node() != null) {
            a.node().partitionFrom(nodeB);
        }
        if (b.node() != null) {
            b.node().partitionFrom(nodeA);
        }
        recordEvent("PARTITION", "Partitioned link " + nodeA + " <-> " + nodeB);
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
        ClientWriteResult res = kvClient.put(key, value);
        if (res.success()) {
            recordEvent("WRITE", "PUT " + key + "=" + value + " committed (idx=" + res.commitIndex() + ", T" + res.term() + ", via " + res.leaderHint() + ")");
        } else {
            recordEvent("ERROR", "PUT " + key + " failed: " + res.error());
        }
        return res;
    }

    public ClientWriteResult delete(String key) {
        ClientWriteResult res = kvClient.delete(key);
        if (res.success()) {
            recordEvent("WRITE", "DELETE " + key + " committed (idx=" + res.commitIndex() + ", T" + res.term() + ", via " + res.leaderHint() + ")");
        } else {
            recordEvent("ERROR", "DELETE " + key + " failed: " + res.error());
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
