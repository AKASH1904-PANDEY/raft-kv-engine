package com.raftlite.cli;

import com.raftlite.core.ClientWriteResult;
import com.raftlite.core.ClusterConfig;
import com.raftlite.core.NodeRole;
import com.raftlite.core.NodeRuntime;
import com.raftlite.rpc.RaftKvClient;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Local benchmark runner measuring Raft write throughput, p50/p95/p99 commit latency,
 * group-commit batching efficiency, and leader failover recovery time.
 */
public final class RaftBenchmarkMain {

    private RaftBenchmarkMain() {
    }

    public static void main(String[] args) throws Exception {
        int nodeCount = 3;
        int totalWrites = 150;
        int concurrency = 6;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--nodes" -> nodeCount = Integer.parseInt(args[++i]);
                case "--writes" -> totalWrites = Integer.parseInt(args[++i]);
                case "--concurrency" -> concurrency = Integer.parseInt(args[++i]);
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
            }
        }

        Path tempRoot = Files.createTempDirectory("raft-bench-");
        List<ClusterConfig.PeerAddress> members = new ArrayList<>();
        for (int i = 1; i <= nodeCount; i++) {
            members.add(new ClusterConfig.PeerAddress("node-" + i, "127.0.0.1", freePort()));
        }
        Map<String, ClusterConfig.PeerAddress> indexed = ClusterConfig.indexMembers(members);

        List<NodeRuntime> runtimes = new ArrayList<>();
        for (ClusterConfig.PeerAddress self : members) {
            ClusterConfig config = new ClusterConfig(
                    self.nodeId(), indexed, 180, 340, 50, 120, tempRoot.resolve(self.nodeId()), 0, 500);
            runtimes.add(new NodeRuntime(config));
        }

        for (NodeRuntime r : runtimes) r.start();

        try (RaftKvClient client = new RaftKvClient(members)) {
            NodeRuntime leader = awaitLeader(runtimes, 5_000);
            client.hintNode(leader.nodeId());

            // Warm-up writes
            for (int i = 0; i < 5; i++) {
                client.put("warmup:" + i, "ok");
            }

            List<Long> latenciesUs = new CopyOnWriteArrayList<>();
            AtomicInteger successCount = new AtomicInteger();
            ExecutorService pool = Executors.newFixedThreadPool(concurrency);

            long benchStart = System.nanoTime();
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < totalWrites; i++) {
                final int idx = i;
                futures.add(pool.submit(() -> {
                    long t0 = System.nanoTime();
                    ClientWriteResult res = client.put("bench:" + idx, "payload-" + idx);
                    long elapsedUs = (System.nanoTime() - t0) / 1_000L;
                    if (res.success()) {
                        successCount.incrementAndGet();
                        latenciesUs.add(elapsedUs);
                    }
                }));
            }
            for (Future<?> f : futures) f.get(30, TimeUnit.SECONDS);
            long benchElapsedNanos = System.nanoTime() - benchStart;
            pool.shutdownNow();

            List<Long> sorted = new ArrayList<>(latenciesUs);
            Collections.sort(sorted);

            double elapsedSec = benchElapsedNanos / 1_000_000_000.0;
            double throughput = successCount.get() / Math.max(0.001, elapsedSec);

            // Measure leader failover recovery time
            NodeRuntime oldLeader = awaitLeader(runtimes, 3_000);
            long failoverStart = System.nanoTime();
            oldLeader.kill();
            NodeRuntime newLeader = awaitLeaderExcluding(runtimes, oldLeader.nodeId(), 5_000);
            long failoverMs = (System.nanoTime() - failoverStart) / 1_000_000L;

            long batches = oldLeader.node() != null ? oldLeader.node().groupCommitBatches() : 0L;
            long entries = oldLeader.node() != null ? oldLeader.node().groupCommitEntries() : 0L;

            System.out.println("=== Raft-Lite Benchmark Results ===");
            System.out.printf("Cluster:          %d nodes (quorum %d)%n", nodeCount, (nodeCount / 2) + 1);
            System.out.printf("Committed writes: %d / %d (concurrency=%d)%n", successCount.get(), totalWrites, concurrency);
            System.out.printf("Total duration:   %.2f s%n", elapsedSec);
            System.out.printf("Throughput:       %.1f committed writes/sec%n", throughput);
            System.out.printf("Latency p50:      %.2f ms%n", percentile(sorted, 50) / 1000.0);
            System.out.printf("Latency p95:      %.2f ms%n", percentile(sorted, 95) / 1000.0);
            System.out.printf("Latency p99:      %.2f ms%n", percentile(sorted, 99) / 1000.0);
            System.out.printf("Group commit:     %d batches for %d entries (avg %.2f/batch)%n",
                    batches, entries, batches > 0 ? (double) entries / batches : 1.0);
            System.out.printf("Leader failover:  %d ms (%s -> %s)%n",
                    failoverMs, oldLeader.nodeId(), newLeader.nodeId());
        } finally {
            for (NodeRuntime r : runtimes) r.close();
            deleteRecursively(tempRoot);
        }
    }

    private static long percentile(List<Long> sorted, int pct) {
        if (sorted.isEmpty()) return 0L;
        int idx = (int) Math.ceil((pct / 100.0) * sorted.size()) - 1;
        return sorted.get(Math.max(0, Math.min(idx, sorted.size() - 1)));
    }

    private static NodeRuntime awaitLeader(List<NodeRuntime> runtimes, long timeoutMs) throws InterruptedException {
        return awaitLeaderExcluding(runtimes, "", timeoutMs);
    }

    private static NodeRuntime awaitLeaderExcluding(
            List<NodeRuntime> runtimes,
            String excludeId,
            long timeoutMs
    ) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            for (NodeRuntime r : runtimes) {
                if (r.isRunning() && !r.nodeId().equals(excludeId) && r.snapshot().role() == NodeRole.LEADER) {
                    return r;
                }
            }
            Thread.sleep(15);
        }
        throw new IllegalStateException("Timed out waiting for leader");
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static void deleteRecursively(Path root) {
        try (var stream = Files.walk(root)) {
            stream.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            });
        } catch (IOException ignored) {
        }
    }
}
