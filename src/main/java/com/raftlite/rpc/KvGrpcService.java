package com.raftlite.rpc;

import com.raftlite.core.ClientReadResult;
import com.raftlite.core.ClientWriteResult;
import com.raftlite.core.Command;
import com.raftlite.core.RaftNode;
import com.raftlite.proto.CompareAndSwapRequest;
import com.raftlite.proto.CompareAndSwapResponse;
import com.raftlite.proto.DeleteRequest;
import com.raftlite.proto.DeleteResponse;
import com.raftlite.proto.GetRequest;
import com.raftlite.proto.GetResponse;
import com.raftlite.proto.IncrementRequest;
import com.raftlite.proto.IncrementResponse;
import com.raftlite.proto.KvServiceGrpc;
import com.raftlite.proto.PutRequest;
import com.raftlite.proto.PutResponse;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * gRPC adapter exposing client {@code Put}, {@code Delete}, {@code Get}, {@code CompareAndSwap},
 * and {@code Increment} RPCs backed by a {@link RaftNode}.
 */
public final class KvGrpcService extends KvServiceGrpc.KvServiceImplBase {

    private static final Logger log = LoggerFactory.getLogger(KvGrpcService.class);
    private static final long DEFAULT_WRITE_TIMEOUT_MS = 3_000L;

    private final RaftNode node;
    private final long writeTimeoutMs;

    public KvGrpcService(RaftNode node) {
        this(node, DEFAULT_WRITE_TIMEOUT_MS);
    }

    public KvGrpcService(RaftNode node, long writeTimeoutMs) {
        this.node = node;
        this.writeTimeoutMs = writeTimeoutMs;
    }

    @Override
    public void put(PutRequest request, StreamObserver<PutResponse> responseObserver) {
        MDC.put("nodeId", node.nodeId());
        try {
            if (!node.isAlive()) {
                responseObserver.onError(Status.UNAVAILABLE.withDescription("Node stopped").asRuntimeException());
                return;
            }
            Command command = Command.put(request.getKey(), request.getValue(), request.getRequestId());
            ClientWriteResult result = awaitWrite(command);
            responseObserver.onNext(PutResponse.newBuilder()
                    .setSuccess(result.success())
                    .setError(result.error())
                    .setLeaderHint(result.leaderHint())
                    .setCommitIndex(result.commitIndex())
                    .setTerm(result.term())
                    .build());
            responseObserver.onCompleted();
        } catch (IllegalArgumentException e) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Exception e) {
            log.error("Put failed for key={}", request.getKey(), e);
            responseObserver.onError(Status.INTERNAL.withDescription(e.getMessage()).withCause(e).asRuntimeException());
        } finally {
            MDC.remove("nodeId");
        }
    }

    @Override
    public void delete(DeleteRequest request, StreamObserver<DeleteResponse> responseObserver) {
        MDC.put("nodeId", node.nodeId());
        try {
            if (!node.isAlive()) {
                responseObserver.onError(Status.UNAVAILABLE.withDescription("Node stopped").asRuntimeException());
                return;
            }
            Command command = Command.delete(request.getKey(), request.getRequestId());
            ClientWriteResult result = awaitWrite(command);
            responseObserver.onNext(DeleteResponse.newBuilder()
                    .setSuccess(result.success())
                    .setError(result.error())
                    .setLeaderHint(result.leaderHint())
                    .setCommitIndex(result.commitIndex())
                    .setTerm(result.term())
                    .build());
            responseObserver.onCompleted();
        } catch (IllegalArgumentException e) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Exception e) {
            log.error("Delete failed for key={}", request.getKey(), e);
            responseObserver.onError(Status.INTERNAL.withDescription(e.getMessage()).withCause(e).asRuntimeException());
        } finally {
            MDC.remove("nodeId");
        }
    }

    @Override
    public void get(GetRequest request, StreamObserver<GetResponse> responseObserver) {
        MDC.put("nodeId", node.nodeId());
        try {
            if (!node.isAlive()) {
                responseObserver.onError(Status.UNAVAILABLE.withDescription("Node stopped").asRuntimeException());
                return;
            }
            ClientReadResult result = node.read(request.getKey(), request.getLinearizable());
            responseObserver.onNext(GetResponse.newBuilder()
                    .setFound(result.found())
                    .setValue(result.value())
                    .setError(result.error())
                    .setLeaderHint(result.leaderHint())
                    .setCommitIndex(result.commitIndex())
                    .setTerm(result.term())
                    .build());
            responseObserver.onCompleted();
        } catch (IllegalArgumentException e) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Exception e) {
            log.error("Get failed for key={}", request.getKey(), e);
            responseObserver.onError(Status.INTERNAL.withDescription(e.getMessage()).withCause(e).asRuntimeException());
        } finally {
            MDC.remove("nodeId");
        }
    }

    @Override
    public void compareAndSwap(
            CompareAndSwapRequest request,
            StreamObserver<CompareAndSwapResponse> responseObserver
    ) {
        MDC.put("nodeId", node.nodeId());
        try {
            if (!node.isAlive()) {
                responseObserver.onError(Status.UNAVAILABLE.withDescription("Node stopped").asRuntimeException());
                return;
            }
            Command command = Command.cas(
                    request.getKey(),
                    request.getExpectedValue(),
                    request.getNewValue(),
                    request.getRequestId());
            ClientWriteResult result = awaitWrite(command);
            responseObserver.onNext(CompareAndSwapResponse.newBuilder()
                    .setSuccess(result.success())
                    .setSwapped(result.conditionMatched())
                    .setCurrentValue(result.resultValue())
                    .setError(result.error())
                    .setLeaderHint(result.leaderHint())
                    .setCommitIndex(result.commitIndex())
                    .setTerm(result.term())
                    .build());
            responseObserver.onCompleted();
        } catch (IllegalArgumentException e) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Exception e) {
            log.error("CompareAndSwap failed for key={}", request.getKey(), e);
            responseObserver.onError(Status.INTERNAL.withDescription(e.getMessage()).withCause(e).asRuntimeException());
        } finally {
            MDC.remove("nodeId");
        }
    }

    @Override
    public void increment(
            IncrementRequest request,
            StreamObserver<IncrementResponse> responseObserver
    ) {
        MDC.put("nodeId", node.nodeId());
        try {
            if (!node.isAlive()) {
                responseObserver.onError(Status.UNAVAILABLE.withDescription("Node stopped").asRuntimeException());
                return;
            }
            Command command = Command.incr(request.getKey(), request.getDelta(), request.getRequestId());
            ClientWriteResult result = awaitWrite(command);
            long newVal = 0L;
            if (result.success() && !result.resultValue().isBlank()) {
                newVal = Long.parseLong(result.resultValue());
            }
            responseObserver.onNext(IncrementResponse.newBuilder()
                    .setSuccess(result.success())
                    .setNewValue(newVal)
                    .setError(result.error())
                    .setLeaderHint(result.leaderHint())
                    .setCommitIndex(result.commitIndex())
                    .setTerm(result.term())
                    .build());
            responseObserver.onCompleted();
        } catch (IllegalArgumentException e) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Exception e) {
            log.error("Increment failed for key={}", request.getKey(), e);
            responseObserver.onError(Status.INTERNAL.withDescription(e.getMessage()).withCause(e).asRuntimeException());
        } finally {
            MDC.remove("nodeId");
        }
    }

    private ClientWriteResult awaitWrite(Command command) {
        try {
            return node.propose(command).get(writeTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            var snap = node.snapshot();
            return ClientWriteResult.failure(
                    "Timed out waiting for quorum commit", snap.leaderId(), snap.commitIndex(), snap.currentTerm());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            var snap = node.snapshot();
            return ClientWriteResult.failure(
                    "Interrupted waiting for commit", snap.leaderId(), snap.commitIndex(), snap.currentTerm());
        } catch (ExecutionException e) {
            var snap = node.snapshot();
            return ClientWriteResult.failure(
                    e.getCause() != null ? e.getCause().getMessage() : e.getMessage(),
                    snap.leaderId(), snap.commitIndex(), snap.currentTerm());
        }
    }
}
