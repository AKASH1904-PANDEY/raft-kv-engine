package com.raftlite.cli;

import com.raftlite.core.ClientReadResult;
import com.raftlite.core.ClientWriteResult;
import com.raftlite.core.ClusterConfig;
import com.raftlite.rpc.RaftKvClient;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Interactive REPL client for a running Raft-Lite cluster.
 *
 * <p>Automatically caches and follows {@code leaderHint} redirects and fails over across crashes.
 */
public final class RaftKvCli {

    private static final String DEFAULT_PEERS =
            "node-1=127.0.0.1:50051,node-2=127.0.0.1:50052,node-3=127.0.0.1:50053";

    private RaftKvCli() {
    }

    public static void main(String[] args) throws IOException {
        String peersSpec = DEFAULT_PEERS;
        String oneShotCmd = null;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--peers" -> peersSpec = args[++i];
                case "--cmd" -> oneShotCmd = args[++i];
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
            }
        }

        List<ClusterConfig.PeerAddress> peers = RaftNodeMain.parsePeers(peersSpec);
        try (RaftKvClient client = new RaftKvClient(peers)) {
            if (oneShotCmd != null) {
                CommandResult res = executeLine(oneShotCmd, client);
                System.out.println(res.output());
                return;
            }

            printBanner(peers);
            BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            while (true) {
                String leaderLabel = client.cachedLeaderId() == null ? "?" : client.cachedLeaderId();
                System.out.print("raft-kv [" + leaderLabel + "]> ");
                String line = reader.readLine();
                if (line == null) {
                    break;
                }
                CommandResult res = executeLine(line, client);
                if (!res.output().isEmpty()) {
                    System.out.println(res.output());
                }
                if (res.shouldExit()) {
                    break;
                }
            }
        }
    }

    public record CommandResult(String output, boolean shouldExit) {
    }

    public static CommandResult executeLine(String rawLine, RaftKvClient client) {
        String line = (rawLine == null) ? "" : rawLine.trim();
        if (line.isEmpty()) {
            return new CommandResult("", false);
        }

        String[] parts = line.split("\\s+", 3);
        String cmd = parts[0].toLowerCase();

        return switch (cmd) {
            case "put" -> {
                if (parts.length < 3) {
                    yield new CommandResult("Usage: put <key> <value>", false);
                }
                long start = System.nanoTime();
                ClientWriteResult res = client.put(parts[1], parts[2]);
                long ms = (System.nanoTime() - start) / 1_000_000L;
                String msg = res.success()
                        ? "OK (leader=" + res.leaderHint() + ", commitIndex=" + res.commitIndex()
                                + ", term=" + res.term() + ", " + ms + "ms)"
                        : "ERR: " + res.error();
                yield new CommandResult(msg, false);
            }
            case "get" -> handleGet(parts, true, client);
            case "get-stale" -> handleGet(parts, false, client);
            case "del", "delete" -> {
                if (parts.length < 2) {
                    yield new CommandResult("Usage: del <key>", false);
                }
                long start = System.nanoTime();
                ClientWriteResult res = client.delete(parts[1]);
                long ms = (System.nanoTime() - start) / 1_000_000L;
                String msg = res.success()
                        ? "OK (deleted '" + parts[1] + "', leader=" + res.leaderHint()
                                + ", commitIndex=" + res.commitIndex() + ", term=" + res.term() + ", " + ms + "ms)"
                        : "ERR: " + res.error();
                yield new CommandResult(msg, false);
            }
            case "hint" -> {
                if (parts.length < 2) {
                    yield new CommandResult("Usage: hint <nodeId>", false);
                }
                client.hintNode(parts[1]);
                yield new CommandResult("Cached leader hint set to: " + parts[1], false);
            }
            case "leader" -> new CommandResult(
                    "Cached leader: " + (client.cachedLeaderId() == null ? "(unknown)" : client.cachedLeaderId()), false);
            case "help", "?" -> new CommandResult(helpText(), false);
            case "exit", "quit" -> new CommandResult("Bye.", true);
            default -> new CommandResult("Unknown command '" + parts[0] + "'. Type 'help' for usage.", false);
        };
    }

    private static CommandResult handleGet(String[] parts, boolean linearizable, RaftKvClient client) {
        if (parts.length < 2) {
            return new CommandResult("Usage: " + (linearizable ? "get" : "get-stale") + " <key>", false);
        }
        long start = System.nanoTime();
        ClientReadResult res = client.get(parts[1], linearizable);
        long ms = (System.nanoTime() - start) / 1_000_000L;
        if (!res.error().isEmpty()) {
            return new CommandResult("ERR: " + res.error(), false);
        }
        String mode = linearizable ? "linearizable" : "stale-ok";
        String msg = res.found()
                ? res.value() + " (" + mode + ", commitIndex=" + res.commitIndex()
                        + ", term=" + res.term() + ", " + ms + "ms)"
                : "(nil) (" + mode + ", commitIndex=" + res.commitIndex() + ", " + ms + "ms)";
        return new CommandResult(msg, false);
    }

    private static String helpText() {
        return String.join("\n",
                "Commands:",
                "  put <key> <value>   Replicate and commit a key-value pair (value may contain spaces)",
                "  get <key>           Linearizable read from the current Raft leader",
                "  get-stale <key>     Local read from any reachable node (may lag behind leader)",
                "  del <key>           Delete a key across the cluster",
                "  hint <nodeId>       Point client cache at a specific node to test redirection",
                "  leader              Show currently cached leader node ID",
                "  help                Show this help text",
                "  exit                Quit CLI"
        );
    }

    private static void printBanner(List<ClusterConfig.PeerAddress> peers) {
        System.out.println("==========================================");
        System.out.println("  Raft-Lite Interactive KV Client (gRPC)");
        System.out.println("  Peers: " + peers.stream().map(p -> p.nodeId() + "@" + p.target()).toList());
        System.out.println("  Type 'help' for commands, 'exit' to quit.");
        System.out.println("==========================================");
    }
}
