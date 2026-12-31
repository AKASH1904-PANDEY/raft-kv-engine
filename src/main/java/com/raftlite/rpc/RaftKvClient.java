package com.raftlite.rpc;

import com.raftlite.core.ClientReadResult;
import com.raftlite.core.ClientWriteResult;
import com.raftlite.core.ClusterConfig;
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
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Smart Raft-aware KV gRPC client with automatic leader caching, {@code leaderHint} redirects,
 * failover retries, and per-request UUID correlation IDs for exactly-once retries.
 */
public final class RaftKvClient implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(RaftKvClient.class);

    private final Map<String, ClusterConfig.PeerAddress> members;
    private final List<String> memberOrder;
    private final long rpcTimeoutMs;
    private final int maxAttempts;
    private final long retryBackoffMs;
    private final ConcurrentHashMap<String, KvChannel> channels = new ConcurrentHashMap<>();

    private volatile String cachedLeaderId;

    private record KvChannel(ManagedChannel channel, KvServiceGrpc.KvServiceBlockingStub stub) {
    }

    public RaftKvClient(Collection<ClusterConfig.PeerAddress> members) {
        this(members, 1_500L, 12, 120L);
    }

    public RaftKvClient(
            Collection<ClusterConfig.PeerAddress> members,
            long rpcTimeoutMs,
            int maxAttempts,
            long retryBackoffMs
    ) {
        Objects.requireNonNull(members, "members must not be null");
        if (members.isEmpty()) {
            throw new IllegalArgumentException("Cluster member list must not be empty");
        }
        Map<String, ClusterConfig.PeerAddress> copy = new LinkedHashMap<>();
        for (ClusterConfig.PeerAddress m : members) {
            copy.put(m.nodeId(), m);
        }
        this.members = Map.copyOf(copy);
        this.memberOrder = new ArrayList<>(copy.keySet());
        this.rpcTimeoutMs = rpcTimeoutMs;
        this.maxAttempts = maxAttempts;
        this.retryBackoffMs = retryBackoffMs;
        this.cachedLeaderId = memberOrder.get(0);
    }

    public void hintNode(String nodeId) {
        if (members.containsKey(nodeId)) {
            this.cachedLeaderId = nodeId;
        }
    }

    public String cachedLeaderId() {
        return cachedLeaderId;
    }

    public ClientWriteResult put(String key, String value) {
        return put(key, value, UUID.randomUUID().toString());
    }

    public ClientWriteResult put(String key, String value, String requestId) {
        PutRequest request = PutRequest.newBuilder()
                .setKey(key)
                .setValue(value)
                .setRequestId(requestId == null ? "" : requestId)
                .build();

        String lastError = "No attempts executed";
        String targetId = pickStartingNode();

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            ClusterConfig.PeerAddress target = members.get(targetId);
            try {
                PutResponse resp = stubFor(target)
                        .withDeadlineAfter(rpcTimeoutMs, TimeUnit.MILLISECONDS)
                        .put(request);
                if (resp.getSuccess()) {
                    cachedLeaderId = targetId;
                    return ClientWriteResult.ok(targetId, resp.getCommitIndex(), resp.getTerm());
                }
                lastError = resp.getError();
                targetId = nextTargetAfterRejection(targetId, resp.getLeaderHint());
                sleepBriefly(attempt);
            } catch (StatusRuntimeException e) {
                lastError = targetId + ": " + e.getStatus().getCode();
                log.debug("PUT key={} to {} failed (attempt {}/{}): {}",
                        key, targetId, attempt, maxAttempts, lastError);
                clearLeaderCacheIfMatches(targetId);
                targetId = nextRoundRobin(targetId);
                sleepBriefly(attempt);
            }
        }
        return ClientWriteResult.failure("PUT failed after " + maxAttempts + " attempts: " + lastError, "", 0L, 0L);
    }

    public ClientWriteResult delete(String key) {
        return delete(key, UUID.randomUUID().toString());
    }

    public ClientWriteResult delete(String key, String requestId) {
        DeleteRequest request = DeleteRequest.newBuilder()
                .setKey(key)
                .setRequestId(requestId == null ? "" : requestId)
                .build();

        String lastError = "No attempts executed";
        String targetId = pickStartingNode();

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            ClusterConfig.PeerAddress target = members.get(targetId);
            try {
                DeleteResponse resp = stubFor(target)
                        .withDeadlineAfter(rpcTimeoutMs, TimeUnit.MILLISECONDS)
                        .delete(request);
                if (resp.getSuccess()) {
                    cachedLeaderId = targetId;
                    return ClientWriteResult.ok(targetId, resp.getCommitIndex(), resp.getTerm());
                }
                lastError = resp.getError();
                targetId = nextTargetAfterRejection(targetId, resp.getLeaderHint());
                sleepBriefly(attempt);
            } catch (StatusRuntimeException e) {
                lastError = targetId + ": " + e.getStatus().getCode();
                log.debug("DELETE key={} to {} failed (attempt {}/{}): {}",
                        key, targetId, attempt, maxAttempts, lastError);
                clearLeaderCacheIfMatches(targetId);
                targetId = nextRoundRobin(targetId);
                sleepBriefly(attempt);
            }
        }
        return ClientWriteResult.failure("DELETE failed after " + maxAttempts + " attempts: " + lastError, "", 0L, 0L);
    }

    public ClientWriteResult compareAndSwap(String key, String expectedValue, String newValue) {
        return compareAndSwap(key, expectedValue, newValue, UUID.randomUUID().toString());
    }

    public ClientWriteResult compareAndSwap(
            String key,
            String expectedValue,
            String newValue,
            String requestId
    ) {
        CompareAndSwapRequest request = CompareAndSwapRequest.newBuilder()
                .setKey(key)
                .setExpectedValue(expectedValue == null ? "" : expectedValue)
                .setNewValue(newValue == null ? "" : newValue)
                .setRequestId(requestId == null ? "" : requestId)
                .build();

        String lastError = "No attempts executed";
        String targetId = pickStartingNode();

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            ClusterConfig.PeerAddress target = members.get(targetId);
            try {
                CompareAndSwapResponse resp = stubFor(target)
                        .withDeadlineAfter(rpcTimeoutMs, TimeUnit.MILLISECONDS)
                        .compareAndSwap(request);
                if (resp.getSuccess()) {
                    cachedLeaderId = targetId;
                    return ClientWriteResult.ok(
                            targetId, resp.getCommitIndex(), resp.getTerm(),
                            resp.getSwapped(), resp.getCurrentValue());
                }
                lastError = resp.getError();
                targetId = nextTargetAfterRejection(targetId, resp.getLeaderHint());
                sleepBriefly(attempt);
            } catch (StatusRuntimeException e) {
                lastError = targetId + ": " + e.getStatus().getCode();
                clearLeaderCacheIfMatches(targetId);
                targetId = nextRoundRobin(targetId);
                sleepBriefly(attempt);
            }
        }
        return ClientWriteResult.failure("CAS failed after " + maxAttempts + " attempts: " + lastError, "", 0L, 0L);
    }

    public ClientWriteResult increment(String key, long delta) {
        return increment(key, delta, UUID.randomUUID().toString());
    }

    public ClientWriteResult increment(String key, long delta, String requestId) {
        IncrementRequest request = IncrementRequest.newBuilder()
                .setKey(key)
                .setDelta(delta)
                .setRequestId(requestId == null ? "" : requestId)
                .build();

        String lastError = "No attempts executed";
        String targetId = pickStartingNode();

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            ClusterConfig.PeerAddress target = members.get(targetId);
            try {
                IncrementResponse resp = stubFor(target)
                        .withDeadlineAfter(rpcTimeoutMs, TimeUnit.MILLISECONDS)
                        .increment(request);
                if (resp.getSuccess()) {
                    cachedLeaderId = targetId;
                    return ClientWriteResult.ok(
                            targetId, resp.getCommitIndex(), resp.getTerm(),
                            true, Long.toString(resp.getNewValue()));
                }
                lastError = resp.getError();
                targetId = nextTargetAfterRejection(targetId, resp.getLeaderHint());
                sleepBriefly(attempt);
            } catch (StatusRuntimeException e) {
                lastError = targetId + ": " + e.getStatus().getCode();
                clearLeaderCacheIfMatches(targetId);
                targetId = nextRoundRobin(targetId);
                sleepBriefly(attempt);
            }
        }
        return ClientWriteResult.failure("INCR failed after " + maxAttempts + " attempts: " + lastError, "", 0L, 0L);
    }

    public ClientReadResult get(String key) {
        return get(key, true);
    }

    public ClientReadResult get(String key, boolean linearizable) {
        GetRequest request = GetRequest.newBuilder()
                .setKey(key)
                .setLinearizable(linearizable)
                .build();

        String lastError = "No attempts executed";
        String targetId = pickStartingNode();

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            ClusterConfig.PeerAddress target = members.get(targetId);
            try {
                GetResponse resp = stubFor(target)
                        .withDeadlineAfter(rpcTimeoutMs, TimeUnit.MILLISECONDS)
                        .get(request);
                if (resp.getError().isEmpty()) {
                    if (linearizable) {
                        cachedLeaderId = targetId;
                    }
                    return resp.getFound()
                            ? ClientReadResult.hit(resp.getValue(), resp.getLeaderHint(), resp.getCommitIndex(), resp.getTerm())
                            : ClientReadResult.miss(resp.getLeaderHint(), resp.getCommitIndex(), resp.getTerm());
                }
                lastError = resp.getError();
                targetId = nextTargetAfterRejection(targetId, resp.getLeaderHint());
                sleepBriefly(attempt);
            } catch (StatusRuntimeException e) {
                lastError = targetId + ": " + e.getStatus().getCode();
                log.debug("GET key={} from {} failed (attempt {}/{}): {}",
                        key, targetId, attempt, maxAttempts, lastError);
                clearLeaderCacheIfMatches(targetId);
                targetId = nextRoundRobin(targetId);
                sleepBriefly(attempt);
            }
        }
        return ClientReadResult.failure("GET failed after " + maxAttempts + " attempts: " + lastError, "", 0L, 0L);
    }

    private KvServiceGrpc.KvServiceBlockingStub stubFor(ClusterConfig.PeerAddress peer) {
        return channels.computeIfAbsent(peer.target(), target -> {
            ManagedChannel ch = ManagedChannelBuilder
                    .forAddress(peer.host(), peer.port())
                    .usePlaintext()
                    .build();
            return new KvChannel(ch, KvServiceGrpc.newBlockingStub(ch));
        }).stub();
    }

    private String pickStartingNode() {
        String hint = cachedLeaderId;
        return (hint != null && members.containsKey(hint)) ? hint : memberOrder.get(0);
    }

    private String nextTargetAfterRejection(String currentId, String leaderHint) {
        if (leaderHint != null && !leaderHint.isBlank()
                && members.containsKey(leaderHint)
                && !leaderHint.equals(currentId)) {
            cachedLeaderId = leaderHint;
            log.debug("Redirecting from {} -> hinted leader {}", currentId, leaderHint);
            return leaderHint;
        }
        clearLeaderCacheIfMatches(currentId);
        return nextRoundRobin(currentId);
    }

    private String nextRoundRobin(String currentId) {
        int idx = memberOrder.indexOf(currentId);
        int nextIdx = (idx + 1) % memberOrder.size();
        return memberOrder.get(nextIdx);
    }

    private void clearLeaderCacheIfMatches(String nodeId) {
        if (nodeId.equals(cachedLeaderId)) {
            cachedLeaderId = null;
        }
    }

    private void sleepBriefly(int attempt) {
        if (attempt == 1 && cachedLeaderId != null) {
            return;
        }
        try {
            Thread.sleep(retryBackoffMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        for (KvChannel kc : channels.values()) {
            kc.channel().shutdown();
            try {
                if (!kc.channel().awaitTermination(2, TimeUnit.SECONDS)) {
                    kc.channel().shutdownNow();
                }
            } catch (InterruptedException e) {
                kc.channel().shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        channels.clear();
    }
}
