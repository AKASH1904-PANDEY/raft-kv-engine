package com.raftlite.cli;

import com.raftlite.core.ClusterConfig;
import com.raftlite.core.NodeRuntime;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/**
 * Standalone Raft node process entrypoint (used for multi-terminal runs and Docker Compose).
 *
 * <p>Example:
 * <pre>
 *   --id node-1 --peers node-1=127.0.0.1:50051,node-2=127.0.0.1:50052,node-3=127.0.0.1:50053 --data-dir data/node-1
 * </pre>
 */
public final class RaftNodeMain {

    private static final Logger log = LoggerFactory.getLogger(RaftNodeMain.class);

    private RaftNodeMain() {
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        String nodeId = null;
        String peersArg = null;
        Path dataDir = null;
        int minElectionMs = 250;
        int maxElectionMs = 500;
        int heartbeatMs = 80;
        int rpcTimeoutMs = 150;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--id" -> nodeId = args[++i];
                case "--peers" -> peersArg = args[++i];
                case "--data-dir" -> dataDir = Path.of(args[++i]);
                case "--min-election-ms" -> minElectionMs = Integer.parseInt(args[++i]);
                case "--max-election-ms" -> maxElectionMs = Integer.parseInt(args[++i]);
                case "--heartbeat-ms" -> heartbeatMs = Integer.parseInt(args[++i]);
                case "--rpc-timeout-ms" -> rpcTimeoutMs = Integer.parseInt(args[++i]);
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
            }
        }

        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("Missing required argument: --id");
        }
        if (peersArg == null || peersArg.isBlank()) {
            throw new IllegalArgumentException("Missing required argument: --peers");
        }
        if (dataDir == null) {
            dataDir = Path.of("data", nodeId);
        }

        List<ClusterConfig.PeerAddress> peers = parsePeers(peersArg);
        Map<String, ClusterConfig.PeerAddress> indexed = ClusterConfig.indexMembers(peers);
        ClusterConfig config = new ClusterConfig(
                nodeId, indexed, minElectionMs, maxElectionMs, heartbeatMs, rpcTimeoutMs, dataDir, 0);

        NodeRuntime runtime = new NodeRuntime(config);
        runtime.start();

        CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down Raft node {}", config.nodeId());
            runtime.close();
            latch.countDown();
        }, "raft-node-shutdown"));

        log.info("Raft node {} listening on {} (peers={}, dataDir={})",
                nodeId, config.self().target(), peers.size(), dataDir);
        latch.await();
    }

    /**
     * Parses a comma-separated peer spec: {@code node-1=host1:50051,node-2=host2:50052}.
     */
    public static List<ClusterConfig.PeerAddress> parsePeers(String spec) {
        if (spec == null || spec.isBlank()) {
            throw new IllegalArgumentException("Peer specification must not be blank");
        }
        List<ClusterConfig.PeerAddress> result = new ArrayList<>();
        for (String token : spec.split(",")) {
            String trimmed = token.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            int eq = trimmed.indexOf('=');
            if (eq <= 0 || eq == trimmed.length() - 1) {
                throw new IllegalArgumentException(
                        "Invalid peer entry '" + trimmed + "'. Expected format: id=host:port");
            }
            String id = trimmed.substring(0, eq).trim();
            String addr = trimmed.substring(eq + 1).trim();
            int colon = addr.lastIndexOf(':');
            if (colon <= 0 || colon == addr.length() - 1) {
                throw new IllegalArgumentException(
                        "Invalid host:port in peer entry '" + trimmed + "'. Expected format: id=host:port");
            }
            String host = addr.substring(0, colon).trim();
            int port = Integer.parseInt(addr.substring(colon + 1).trim());
            result.add(new ClusterConfig.PeerAddress(id, host, port));
        }
        if (result.isEmpty()) {
            throw new IllegalArgumentException("No peers found in specification: " + spec);
        }
        return result;
    }
}
