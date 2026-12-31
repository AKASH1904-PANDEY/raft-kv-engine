package com.raftlite.core;

import java.nio.file.Path;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable cluster topology and timing configuration for a single Raft node.
 *
 * <p>{@code clusterMembers} contains every node in the cluster including this node ({@code nodeId}),
 * which avoids off-by-one errors when calculating quorum size ({@code N / 2 + 1}).
 */
public record ClusterConfig(
        String nodeId,
        Map<String, PeerAddress> clusterMembers,
        int minElectionTimeoutMs,
        int maxElectionTimeoutMs,
        int heartbeatIntervalMs,
        int rpcTimeoutMs,
        Path dataDir,
        int webPort,
        int snapshotThreshold
) {

    public static final int DEFAULT_MIN_ELECTION_TIMEOUT_MS = 150;
    public static final int DEFAULT_MAX_ELECTION_TIMEOUT_MS = 300;
    public static final int DEFAULT_HEARTBEAT_INTERVAL_MS = 50;
    public static final int DEFAULT_RPC_TIMEOUT_MS = 100;
    public static final int DEFAULT_SNAPSHOT_THRESHOLD = 1000;

    /**
     * Backwards-compatible 8-arg constructor using {@link #DEFAULT_SNAPSHOT_THRESHOLD}.
     */
    public ClusterConfig(
            String nodeId,
            Map<String, PeerAddress> clusterMembers,
            int minElectionTimeoutMs,
            int maxElectionTimeoutMs,
            int heartbeatIntervalMs,
            int rpcTimeoutMs,
            Path dataDir,
            int webPort
    ) {
        this(nodeId, clusterMembers, minElectionTimeoutMs, maxElectionTimeoutMs,
                heartbeatIntervalMs, rpcTimeoutMs, dataDir, webPort, DEFAULT_SNAPSHOT_THRESHOLD);
    }

    /**
     * Network endpoint for a cluster node.
     */
    public record PeerAddress(String nodeId, String host, int port) {
        public PeerAddress {
            if (nodeId == null || nodeId.isBlank()) {
                throw new IllegalArgumentException("nodeId must be non-blank");
            }
            if (host == null || host.isBlank()) {
                throw new IllegalArgumentException("host must be non-blank");
            }
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException("port must be in [1, 65535], got: " + port);
            }
        }

        public String target() {
            return host + ":" + port;
        }
    }

    public ClusterConfig {
        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("nodeId must be non-blank");
        }
        Objects.requireNonNull(clusterMembers, "clusterMembers must not be null");
        if (!clusterMembers.containsKey(nodeId)) {
            throw new IllegalArgumentException("clusterMembers must include self nodeId: " + nodeId);
        }
        if (heartbeatIntervalMs <= 0) {
            throw new IllegalArgumentException("heartbeatIntervalMs must be > 0");
        }
        if (minElectionTimeoutMs <= heartbeatIntervalMs) {
            throw new IllegalArgumentException(
                    "minElectionTimeoutMs (" + minElectionTimeoutMs
                            + ") must be > heartbeatIntervalMs (" + heartbeatIntervalMs + ")");
        }
        if (maxElectionTimeoutMs < minElectionTimeoutMs) {
            throw new IllegalArgumentException(
                    "maxElectionTimeoutMs (" + maxElectionTimeoutMs
                            + ") must be >= minElectionTimeoutMs (" + minElectionTimeoutMs + ")");
        }
        if (rpcTimeoutMs <= 0) {
            throw new IllegalArgumentException("rpcTimeoutMs must be > 0");
        }
        Objects.requireNonNull(dataDir, "dataDir must not be null");
        if (webPort < 0 || webPort > 65535) {
            throw new IllegalArgumentException("webPort must be in [0, 65535], got: " + webPort);
        }
        if (snapshotThreshold < 0) {
            throw new IllegalArgumentException("snapshotThreshold must be >= 0 (0 disables auto-snapshotting)");
        }

        Map<String, PeerAddress> copy = new LinkedHashMap<>();
        for (Map.Entry<String, PeerAddress> entry : clusterMembers.entrySet()) {
            PeerAddress addr = Objects.requireNonNull(entry.getValue(), "PeerAddress must not be null");
            if (!Objects.equals(entry.getKey(), addr.nodeId())) {
                throw new IllegalArgumentException(
                        "Map key '" + entry.getKey() + "' does not match PeerAddress.nodeId '" + addr.nodeId() + "'");
            }
            copy.put(entry.getKey(), addr);
        }
        clusterMembers = Collections.unmodifiableMap(copy);
    }

    public PeerAddress self() {
        return clusterMembers.get(nodeId);
    }

    public int clusterSize() {
        return clusterMembers.size();
    }

    /**
     * Majority quorum required for elections and commits: {@code floor(N / 2) + 1}.
     */
    public int quorumSize() {
        return (clusterMembers.size() / 2) + 1;
    }

    /**
     * All cluster peers excluding this node.
     */
    public List<PeerAddress> remotePeers() {
        return clusterMembers.values().stream()
                .filter(p -> !p.nodeId().equals(nodeId))
                .toList();
    }

    public static Map<String, PeerAddress> indexMembers(Collection<PeerAddress> members) {
        Map<String, PeerAddress> map = new LinkedHashMap<>();
        for (PeerAddress member : members) {
            map.put(member.nodeId(), member);
        }
        return map;
    }
}
