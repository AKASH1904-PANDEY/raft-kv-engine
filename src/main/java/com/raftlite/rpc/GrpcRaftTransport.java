package com.raftlite.rpc;

import com.raftlite.core.ClusterConfig;
import com.raftlite.proto.AppendEntriesRequest;
import com.raftlite.proto.AppendEntriesResponse;
import com.raftlite.proto.InstallSnapshotRequest;
import com.raftlite.proto.InstallSnapshotResponse;
import com.raftlite.proto.RaftServiceGrpc;
import com.raftlite.proto.RequestVoteRequest;
import com.raftlite.proto.RequestVoteResponse;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * gRPC-backed {@link RaftTransport} reusing {@link ManagedChannel}s per peer with optional TLS.
 */
public final class GrpcRaftTransport implements RaftTransport {

    private static final Logger log = LoggerFactory.getLogger(GrpcRaftTransport.class);

    private final Path tlsTrustCertPath;
    private final ConcurrentHashMap<String, PeerChannel> channels = new ConcurrentHashMap<>();

    private record PeerChannel(ManagedChannel channel, RaftServiceGrpc.RaftServiceBlockingStub stub) {
    }

    public GrpcRaftTransport() {
        this(null);
    }

    public GrpcRaftTransport(Path tlsTrustCertPath) {
        this.tlsTrustCertPath = tlsTrustCertPath;
    }

    @Override
    public RequestVoteResponse preVote(
            ClusterConfig.PeerAddress peer,
            RequestVoteRequest request,
            long timeoutMs
    ) throws IOException {
        try {
            return channelFor(peer)
                    .stub()
                    .withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS)
                    .preVote(request);
        } catch (StatusRuntimeException e) {
            throw new IOException("PreVote RPC to " + peer.nodeId() + " failed: " + e.getStatus(), e);
        }
    }

    @Override
    public RequestVoteResponse requestVote(
            ClusterConfig.PeerAddress peer,
            RequestVoteRequest request,
            long timeoutMs
    ) throws IOException {
        try {
            return channelFor(peer)
                    .stub()
                    .withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS)
                    .requestVote(request);
        } catch (StatusRuntimeException e) {
            throw new IOException("RequestVote RPC to " + peer.nodeId() + " failed: " + e.getStatus(), e);
        }
    }

    @Override
    public AppendEntriesResponse appendEntries(
            ClusterConfig.PeerAddress peer,
            AppendEntriesRequest request,
            long timeoutMs
    ) throws IOException {
        try {
            return channelFor(peer)
                    .stub()
                    .withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS)
                    .appendEntries(request);
        } catch (StatusRuntimeException e) {
            throw new IOException("AppendEntries RPC to " + peer.nodeId() + " failed: " + e.getStatus(), e);
        }
    }

    @Override
    public InstallSnapshotResponse installSnapshot(
            ClusterConfig.PeerAddress peer,
            InstallSnapshotRequest request,
            long timeoutMs
    ) throws IOException {
        try {
            return channelFor(peer)
                    .stub()
                    .withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS)
                    .installSnapshot(request);
        } catch (StatusRuntimeException e) {
            throw new IOException("InstallSnapshot RPC to " + peer.nodeId() + " failed: " + e.getStatus(), e);
        }
    }

    private PeerChannel channelFor(ClusterConfig.PeerAddress peer) throws IOException {
        try {
            return channels.computeIfAbsent(peer.target(), target -> {
                ManagedChannel channel;
                if (tlsTrustCertPath != null) {
                    try {
                        channel = NettyChannelBuilder.forAddress(peer.host(), peer.port())
                                .sslContext(GrpcSslContexts.forClient()
                                        .trustManager(tlsTrustCertPath.toFile())
                                        .build())
                                .build();
                    } catch (IOException e) {
                        throw new RuntimeException("Failed configuring TLS channel for " + target, e);
                    }
                } else {
                    channel = ManagedChannelBuilder
                            .forAddress(peer.host(), peer.port())
                            .usePlaintext()
                            .build();
                }
                RaftServiceGrpc.RaftServiceBlockingStub stub = RaftServiceGrpc.newBlockingStub(channel);
                log.debug("Opened gRPC channel to peer {} at {} (tls={})",
                        peer.nodeId(), target, tlsTrustCertPath != null);
                return new PeerChannel(channel, stub);
            });
        } catch (RuntimeException e) {
            if (e.getCause() instanceof IOException io) {
                throw io;
            }
            throw e;
        }
    }

    @Override
    public void close() {
        for (PeerChannel pc : channels.values()) {
            pc.channel().shutdown();
            try {
                if (!pc.channel().awaitTermination(2, TimeUnit.SECONDS)) {
                    pc.channel().shutdownNow();
                }
            } catch (InterruptedException e) {
                pc.channel().shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        channels.clear();
    }
}
