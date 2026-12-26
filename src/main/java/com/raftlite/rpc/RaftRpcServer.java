package com.raftlite.rpc;

import io.grpc.BindableService;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Thin lifecycle wrapper around an embedded gRPC {@link Server} for a Raft node.
 */
public final class RaftRpcServer implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(RaftRpcServer.class);

    private final Server server;
    private final int requestedPort;

    public RaftRpcServer(int port, List<BindableService> services) {
        this.requestedPort = port;
        ServerBuilder<?> builder = ServerBuilder.forPort(port);
        for (BindableService service : services) {
            builder.addService(service);
        }
        this.server = builder.build();
    }

    public RaftRpcServer(int port, BindableService service) {
        this(port, List.of(service));
    }

    public void start() throws IOException {
        server.start();
        log.info("gRPC server started on port {}", server.getPort());
    }

    public int port() {
        return server.isShutdown() ? requestedPort : server.getPort();
    }

    @Override
    public void close() {
        server.shutdown();
        try {
            if (!server.awaitTermination(2, TimeUnit.SECONDS)) {
                server.shutdownNow();
            }
        } catch (InterruptedException e) {
            server.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("gRPC server stopped (port {})", requestedPort);
    }
}
