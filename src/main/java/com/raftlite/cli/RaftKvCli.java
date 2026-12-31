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
 * <p>Supports {@code put}, {@code get}, {@code get-stale}, {@code del}, {@code cas},
 * {@code incr}, {@code hint}, {@code leader}, {@code help}, and {@code exit}.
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
            case "cas" -> {
                String[] casParts = line.split("\\s+", 4);
                if (casParts.length < 4) {
                    yield new CommandResult("Usage: cas <key> <expected> <newValue>", false);
                }
                String expected = "-".equals(casParts[2]) ? "" : casParts[2];
                long start = System.nanoTime();
                ClientWriteResult res = client.compareAndSwap(casParts[1], expected, casParts[3]);
                long ms = (System.nanoTime() - start) / 1_000_000L;
                String msg = res.success()
                        ? (res.conditionMatched() ? "SWAPPED" : "NOT_SWAPPED")
                                + " (value='" + res.resultValue() + "', leader=" + res.leaderHint()
                                + ", commitIndex=" + res.commitIndex() + ", " + ms + "ms)"
                        : "ERR: " + res.error();
                yield new CommandResult(msg, false);
            }
            case "incr" -> {
                if (parts.length < 2) {
                    yield new CommandResult("Usage: incr <key> [delta]", false);
                }
                long delta = 1L;
                if (parts.length == 3) {
                    try {
                        delta = Long.parseLong(parts[2].trim());
                    } catch (NumberFormatException e) {
                        yield new CommandResult("ERR: delta must be a valid integer", false);
                    }
                }
                long start = System.nanoTime();
                ClientWriteResult res = client.increment(parts[1], delta);
                long ms = (System.nanoTime() - start) / 1_000_000L;
                String msg = res.success()
                        ? res.resultValue() + " (leader=" + res.leaderHint()
                                + ", commitIndex=" + res.commitIndex() + ", " + ms + "ms)"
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
                "  put <key> <value>              Replicate and commit a key-value pair",
                "  get <key>                      Linearizable ReadIndex read from current leader",
                "  get-stale <key>                Local read from any reachable node",
                "  del <key>                      Delete a key across the cluster",
                "  cas <key> <expected> <new>     Atomic compare-and-swap (use '-' for absent)",
                "  incr <key> [delta]             Atomic signed counter increment (default delta=1)",
                "  hint <nodeId>                  Point client cache at a node to test redirection",
                "  leader                         Show currently cached leader node ID",
                "  help                           Show this help text",
                "  exit                           Quit CLI"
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
