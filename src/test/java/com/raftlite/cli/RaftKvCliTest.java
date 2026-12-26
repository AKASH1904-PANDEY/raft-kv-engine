package com.raftlite.cli;

import com.raftlite.core.ClusterConfig;
import com.raftlite.core.NodeRole;
import com.raftlite.core.NodeRuntime;
import com.raftlite.rpc.RaftKvClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.List;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RaftKvCliTest {

    @TempDir
    Path tempDir;

    @Test
    void parsesValidPeersAndRejectsMalformedSpecs() {
        List<ClusterConfig.PeerAddress> peers = RaftNodeMain.parsePeers(
                "node-1=127.0.0.1:50051, node-2=node-2:50052");
        assertEquals(2, peers.size());
        assertEquals("node-1", peers.get(0).nodeId());
        assertEquals("127.0.0.1:50051", peers.get(0).target());
        assertEquals("node-2", peers.get(1).nodeId());
        assertEquals(50052, peers.get(1).port());

        assertThrows(IllegalArgumentException.class, () -> RaftNodeMain.parsePeers("bad-format"));
        assertThrows(IllegalArgumentException.class, () -> RaftNodeMain.parsePeers("node-1=localhost"));
    }

    @Test
    void executesReplCommandsEndToEnd() throws Exception {
        int port = freePort();
        var self = new ClusterConfig.PeerAddress("solo", "127.0.0.1", port);
        ClusterConfig config = new ClusterConfig(
                "solo", ClusterConfig.indexMembers(List.of(self)),
                150, 260, 50, 100, tempDir.resolve("solo"), 0);

        try (NodeRuntime runtime = new NodeRuntime(config);
             RaftKvClient client = new RaftKvClient(List.of(self))) {
            runtime.start();
            awaitCondition(() -> runtime.snapshot().role() == NodeRole.LEADER, 2_000, "Leader elected");

            var putRes = RaftKvCli.executeLine("put greeting hello raft world", client);
            assertTrue(putRes.output().startsWith("OK"));
            assertFalse(putRes.shouldExit());

            var getRes = RaftKvCli.executeLine("get greeting", client);
            assertTrue(getRes.output().startsWith("hello raft world"));

            var staleRes = RaftKvCli.executeLine("get-stale greeting", client);
            assertTrue(staleRes.output().contains("stale-ok"));

            var delRes = RaftKvCli.executeLine("del greeting", client);
            assertTrue(delRes.output().startsWith("OK"));

            var missRes = RaftKvCli.executeLine("get greeting", client);
            assertTrue(missRes.output().startsWith("(nil)"));

            assertTrue(RaftKvCli.executeLine("leader", client).output().contains("solo"));
            assertTrue(RaftKvCli.executeLine("help", client).output().contains("put <key> <value>"));
            assertTrue(RaftKvCli.executeLine("hint solo", client).output().contains("solo"));
            assertTrue(RaftKvCli.executeLine("exit", client).shouldExit());
        }
    }

    private static void awaitCondition(BooleanSupplier condition, long timeoutMs, String message)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(20);
        }
        throw new AssertionError("Timed out: " + message);
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
