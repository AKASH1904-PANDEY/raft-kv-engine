package com.raftlite.web;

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
 * Local demo launcher spinning up a multi-node Raft cluster + real-time Web Visualizer.
 *
 * <p>Usage arguments (all optional):
 * {@code [--nodes 3|5] [--base-port 50051] [--web-port 8080] [--data-dir data/demo]}
 */
public final class ClusterVisualizerMain {

    private static final Logger log = LoggerFactory.getLogger(ClusterVisualizerMain.class);

    private ClusterVisualizerMain() {
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        int nodeCount = 3;
        int basePort = 50051;
        int webPort = 8080;
        Path dataDir = Path.of("data", "demo");

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--nodes" -> nodeCount = Integer.parseInt(args[++i]);
                case "--base-port" -> basePort = Integer.parseInt(args[++i]);
                case "--web-port" -> webPort = Integer.parseInt(args[++i]);
                case "--data-dir" -> dataDir = Path.of(args[++i]);
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
            }
        }

        List<ClusterConfig.PeerAddress> members = new ArrayList<>();
        for (int i = 1; i <= nodeCount; i++) {
            members.add(new ClusterConfig.PeerAddress("node-" + i, "127.0.0.1", basePort + i - 1));
        }
        Map<String, ClusterConfig.PeerAddress> indexed = ClusterConfig.indexMembers(members);

        List<NodeRuntime> runtimes = new ArrayList<>();
        for (ClusterConfig.PeerAddress self : members) {
            ClusterConfig config = new ClusterConfig(
                    self.nodeId(),
                    indexed,
                    250,
                    500,
                    80,
                    150,
                    dataDir.resolve(self.nodeId()),
                    webPort
            );
            runtimes.add(new NodeRuntime(config));
        }

        for (NodeRuntime runtime : runtimes) {
            runtime.start();
        }

        ClusterController controller = new ClusterController(runtimes);
        VisualizerServer visualizer = new VisualizerServer(webPort, controller);
        visualizer.start();

        CountDownLatch shutdownLatch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down Raft demo cluster and visualizer...");
            visualizer.close();
            controller.close();
            for (NodeRuntime runtime : runtimes) {
                runtime.close();
            }
            shutdownLatch.countDown();
        }, "raft-shutdown"));

        log.info("=================================================================");
        log.info(" Raft-Lite {}-Node Cluster running! Open http://localhost:{}", nodeCount, webPort);
        log.info(" Press Ctrl+C to stop cleanly.");
        log.info("=================================================================");

        shutdownLatch.await();
    }
}
