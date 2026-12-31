package com.raftlite.rpc;

import com.raftlite.core.RaftNode;
import com.raftlite.proto.AppendEntriesRequest;
import com.raftlite.proto.AppendEntriesResponse;
import com.raftlite.proto.InstallSnapshotRequest;
import com.raftlite.proto.InstallSnapshotResponse;
import com.raftlite.proto.RaftServiceGrpc;
import com.raftlite.proto.RequestVoteRequest;
import com.raftlite.proto.RequestVoteResponse;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/**
 * gRPC server adapter delegating peer-to-peer Raft RPCs to a {@link RaftNode}.
 */
public final class RaftGrpcService extends RaftServiceGrpc.RaftServiceImplBase {

    private static final Logger log = LoggerFactory.getLogger(RaftGrpcService.class);

    private final RaftNode node;

    public RaftGrpcService(RaftNode node) {
        this.node = node;
    }

    @Override
    public void preVote(
            RequestVoteRequest request,
            StreamObserver<RequestVoteResponse> responseObserver
    ) {
        MDC.put("nodeId", node.nodeId());
        try {
            if (!node.isAlive() || node.isPartitionedFrom(request.getCandidateId())) {
                responseObserver.onError(
                        Status.UNAVAILABLE.withDescription("Node unreachable or partitioned").asRuntimeException());
                return;
            }
            RequestVoteResponse response = node.handlePreVote(request);
            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("Failed handling PreVote from {}", request.getCandidateId(), e);
            responseObserver.onError(
                    Status.INTERNAL.withDescription(e.getMessage()).withCause(e).asRuntimeException());
        } finally {
            MDC.remove("nodeId");
        }
    }

    @Override
    public void requestVote(
            RequestVoteRequest request,
            StreamObserver<RequestVoteResponse> responseObserver
    ) {
        MDC.put("nodeId", node.nodeId());
        try {
            if (!node.isAlive() || node.isPartitionedFrom(request.getCandidateId())) {
                responseObserver.onError(
                        Status.UNAVAILABLE.withDescription("Node unreachable or partitioned").asRuntimeException());
                return;
            }
            RequestVoteResponse response = node.handleRequestVote(request);
            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("Failed handling RequestVote from {}", request.getCandidateId(), e);
            responseObserver.onError(
                    Status.INTERNAL.withDescription(e.getMessage()).withCause(e).asRuntimeException());
        } finally {
            MDC.remove("nodeId");
        }
    }

    @Override
    public void appendEntries(
            AppendEntriesRequest request,
            StreamObserver<AppendEntriesResponse> responseObserver
    ) {
        MDC.put("nodeId", node.nodeId());
        try {
            if (!node.isAlive() || node.isPartitionedFrom(request.getLeaderId())) {
                responseObserver.onError(
                        Status.UNAVAILABLE.withDescription("Node unreachable or partitioned").asRuntimeException());
                return;
            }
            AppendEntriesResponse response = node.handleAppendEntries(request);
            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("Failed handling AppendEntries from {}", request.getLeaderId(), e);
            responseObserver.onError(
                    Status.INTERNAL.withDescription(e.getMessage()).withCause(e).asRuntimeException());
        } finally {
            MDC.remove("nodeId");
        }
    }

    @Override
    public void installSnapshot(
            InstallSnapshotRequest request,
            StreamObserver<InstallSnapshotResponse> responseObserver
    ) {
        MDC.put("nodeId", node.nodeId());
        try {
            if (!node.isAlive() || node.isPartitionedFrom(request.getLeaderId())) {
                responseObserver.onError(
                        Status.UNAVAILABLE.withDescription("Node unreachable or partitioned").asRuntimeException());
                return;
            }
            InstallSnapshotResponse response = node.handleInstallSnapshot(request);
            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("Failed handling InstallSnapshot from {}", request.getLeaderId(), e);
            responseObserver.onError(
                    Status.INTERNAL.withDescription(e.getMessage()).withCause(e).asRuntimeException());
        } finally {
            MDC.remove("nodeId");
        }
    }
}
