package com.raftlite.core;

import com.raftlite.rpc.RaftKvClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Mini-Jepsen chaos linearizability test hammering a live 3-node gRPC cluster with
 * concurrent atomic increments and ReadIndex reads across a mid-flight leader crash.
 */
class LinearizabilityTest {

    @TempDir
    Path tempDir;

    private record ReadEvent(long invokeNanos, long completeNanos, long value) {
    }

    @Test
    void concurrentIncrementsAndReadsStayLinearizableAcrossLeaderCrash() throws Exception {
        List<ClusterConfig.PeerAddress> members = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            members.add(new ClusterConfig.PeerAddress("node-" + i, "127.0.0.1", freePort()));
        }
        Map<String, ClusterConfig.PeerAddress> indexed = ClusterConfig.indexMembers(members);
        List<NodeRuntime> cluster = new ArrayList<>();
        for (ClusterConfig.PeerAddress self : members) {
            ClusterConfig config = new ClusterConfig(
                    self.nodeId(), indexed, 180, 340, 50, 120, tempDir.resolve(self.nodeId()), 0, 500);
            cluster.add(new NodeRuntime(config));
        }
        for (NodeRuntime r : cluster) r.start();

        try (RaftKvClient adminClient = new RaftKvClient(members)) {
            NodeRuntime initialLeader = awaitLeader(cluster, 5_000);
            assertTrue(adminClient.put("counter", "0").success());

            int workers = 4;
            int opsPerWorker = 8;
            ExecutorService pool = Executors.newFixedThreadPool(workers);
            AtomicInteger acknowledgedIncrements = new AtomicInteger();
            List<ReadEvent> readHistory = new CopyOnWriteArrayList<>();
            List<Future<?>> futures = new ArrayList<>();

            for (int w = 0; w < workers; w++) {
                final int workerId = w;
                futures.add(pool.submit(() -> {
                    try (RaftKvClient c = new RaftKvClient(members)) {
                        for (int i = 0; i < opsPerWorker; i++) {
                            String reqId = "lin-w" + workerId + "-i" + i;
                            ClientWriteResult res = c.increment("counter", 1L, reqId);
                            if (res.success()) {
                                acknowledgedIncrements.incrementAndGet();
                            }
                            long inv = System.nanoTime();
                            ClientReadResult read = c.get("counter", true);
                            long done = System.nanoTime();
                            if (read.error().isEmpty() && read.found()) {
                                readHistory.add(new ReadEvent(inv, done, Long.parseLong(read.value())));
                            }
                        }
                    }
                }));
            }

            // Inject leader crash + recovery right in the middle of concurrent load.
            Thread.sleep(120);
            initialLeader.kill();
            Thread.sleep(250);
            initialLeader.restart();

            for (Future<?> f : futures) {
                f.get(20, TimeUnit.SECONDS);
            }
            pool.shutdownNow();

            // Verify real-time monotonic linearizability: if r1 finishes strictly before r2 starts,
            // r2 must observe a value >= r1.
            for (ReadEvent r1 : readHistory) {
                for (ReadEvent r2 : readHistory) {
                    if (r1.completeNanos() < r2.invokeNanos()) {
                        assertTrue(r2.value() >= r1.value(),
                                "Linearizability violated: " + r1 + " completed before " + r2 + " started");
                    }
                }
            }

            assertEquals(workers * opsPerWorker, acknowledgedIncrements.get(),
                    "Every retried increment with unique request_id should succeed");
            awaitCondition(() -> {
                String expected = Integer.toString(workers * opsPerWorker);
                return cluster.stream().allMatch(r -> expected.equals(r.kvSnapshot().get("counter")));
            }, 6_000, "All replicas must converge to exact counter sum with zero lost updates");
        } finally {
            for (NodeRuntime r : cluster) r.close();
        }
    }

    private static NodeRuntime awaitLeader(List<NodeRuntime> runtimes, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            for (NodeRuntime r : runtimes) {
                if (r.isRunning() && r.snapshot().role() == NodeRole.LEADER) return r;
            }
            Thread.sleep(25);
        }
        throw new AssertionError("Timed out waiting for leader");
    }

    private static void awaitCondition(BooleanSupplier cond, long timeoutMs, String msg)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (cond.getAsBoolean()) return;
            Thread.sleep(25);
        }
        throw new AssertionError("Timed out: " + msg);
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
