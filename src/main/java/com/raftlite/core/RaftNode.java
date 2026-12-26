package com.raftlite.core;

import com.raftlite.kv.KvStateMachine;
import com.raftlite.proto.AppendEntriesRequest;
import com.raftlite.proto.AppendEntriesResponse;
import com.raftlite.proto.LogEntryProto;
import com.raftlite.proto.RequestVoteRequest;
import com.raftlite.proto.RequestVoteResponse;
import com.raftlite.rpc.RaftTransport;
import com.raftlite.wal.MetadataStore;
import com.raftlite.wal.WriteAheadLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Core Raft consensus engine supporting leader election, heartbeats, log replication,
 * consistency checks with fast conflict backtracking, quorum commit, and state-machine application.
 *
 * <p>Thread-safety discipline:
 * <ul>
 *   <li>All mutable consensus state is guarded by {@link #lock}.</li>
 *   <li>Outbound RPCs are NEVER executed while holding {@link #lock}; immutable requests are
 *       snapshotted under lock, dispatched on {@link #rpcExecutor}, and responses are re-validated
 *       against current {@code role}, {@code currentTerm}, and {@code alive} state.</li>
 *   <li>Durable metadata ({@code currentTerm}, {@code votedFor}) and WAL appends/truncations are
 *       fsync'd before replying to RPCs or launching outbound votes/replication.</li>
 * </ul>
 */
public final class RaftNode implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(RaftNode.class);
    private static final long TICK_INTERVAL_MS = 10L;
    private static final int SNAPSHOT_LOG_WINDOW = 50;
    private static final int MAX_APPEND_BATCH_SIZE = 128;

    private final ClusterConfig config;
    private final MetadataStore metadataStore;
    private final WriteAheadLog wal;
    private final KvStateMachine stateMachine;
    private final RaftTransport transport;

    private final ReentrantLock lock = new ReentrantLock();
    private final Set<String> partitionedPeers = ConcurrentHashMap.newKeySet();

    // Guarded by lock
    private PersistentMetadata metadata;
    private NodeRole role = NodeRole.FOLLOWER;
    private String leaderId = null;
    private long commitIndex = 0L;
    private long lastApplied = 0L;
    private long electionDeadlineNanos = 0L;
    private long lastHeartbeatSentNanos = 0L;
    private final Set<String> votesReceived = new HashSet<>();
    private final Map<String, Long> nextIndex = new HashMap<>();
    private final Map<String, Long> matchIndex = new HashMap<>();
    private final Map<Long, CompletableFuture<ClientWriteResult>> pendingWrites = new HashMap<>();
    private volatile boolean alive = false;

    private ScheduledExecutorService ticker;
    private ExecutorService rpcExecutor;

    public RaftNode(
            ClusterConfig config,
            MetadataStore metadataStore,
            WriteAheadLog wal,
            KvStateMachine stateMachine,
            RaftTransport transport
    ) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.metadataStore = Objects.requireNonNull(metadataStore, "metadataStore must not be null");
        this.wal = Objects.requireNonNull(wal, "wal must not be null");
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine must not be null");
        this.transport = Objects.requireNonNull(transport, "transport must not be null");
        this.metadata = metadataStore.load();
    }

    /**
     * Starts randomized election timers and heartbeat/replication ticks for this node.
     */
    public void start() {
        lock.lock();
        try {
            if (alive) {
                return;
            }
            alive = true;
            role = NodeRole.FOLLOWER;
            leaderId = null;
            votesReceived.clear();
            nextIndex.clear();
            matchIndex.clear();
            resetElectionDeadlineLocked();

            String id = config.nodeId();
            ticker = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "raft-ticker-" + id);
                t.setDaemon(true);
                return t;
            });
            AtomicInteger rpcThreadSeq = new AtomicInteger(1);
            int poolSize = Math.max(2, config.remotePeers().size() * 2);
            rpcExecutor = Executors.newFixedThreadPool(poolSize, r -> {
                Thread t = new Thread(r, "raft-rpc-" + id + "-" + rpcThreadSeq.getAndIncrement());
                t.setDaemon(true);
                return t;
            });

            ticker.scheduleAtFixedRate(this::onTick, TICK_INTERVAL_MS, TICK_INTERVAL_MS, TimeUnit.MILLISECONDS);
            withMdc(() -> log.info("Started RaftNode (term={}, votedFor={}, lastLogIndex={}, lastLogTerm={})",
                    metadata.currentTerm(), metadata.votedFor(), wal.lastIndex(), wal.lastTerm()));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Stops timers and outbound RPC workers (simulates a crash/stop without closing caller-owned storage).
     */
    public void stop() {
        ScheduledExecutorService tickerToStop;
        ExecutorService rpcToStop;

        lock.lock();
        try {
            if (!alive) {
                return;
            }
            alive = false;
            role = NodeRole.FOLLOWER;
            leaderId = null;
            votesReceived.clear();
            nextIndex.clear();
            matchIndex.clear();
            failPendingWritesLocked("Node stopped", null);
            tickerToStop = ticker;
            rpcToStop = rpcExecutor;
            ticker = null;
            rpcExecutor = null;
        } finally {
            lock.unlock();
        }

        shutdownExecutor(tickerToStop);
        shutdownExecutor(rpcToStop);
        withMdc(() -> log.info("Stopped RaftNode"));
    }

    @Override
    public void close() {
        stop();
    }

    /**
     * Proposes a client state-machine command ({@code PUT} or {@code DELETE}) for quorum replication.
     */
    public CompletableFuture<ClientWriteResult> propose(Command command) {
        Objects.requireNonNull(command, "command must not be null");
        CompletableFuture<ClientWriteResult> future = new CompletableFuture<>();
        boolean shouldBroadcast = false;

        lock.lock();
        try {
            if (!alive) {
                future.complete(ClientWriteResult.failure("Node stopped", null, commitIndex, metadata.currentTerm()));
                return future;
            }
            if (role != NodeRole.LEADER) {
                future.complete(ClientWriteResult.failure("Not leader", leaderId, commitIndex, metadata.currentTerm()));
                return future;
            }

            long newIndex = wal.lastIndex() + 1;
            LogEntry entry = new LogEntry(newIndex, metadata.currentTerm(), command);
            try {
                wal.append(entry);
            } catch (IOException e) {
                future.complete(ClientWriteResult.failure(
                        "WAL append failed: " + e.getMessage(), config.nodeId(), commitIndex, metadata.currentTerm()));
                return future;
            }

            pendingWrites.put(newIndex, future);
            advanceCommitIndexLocked();
            shouldBroadcast = !future.isDone() && !config.remotePeers().isEmpty();
        } finally {
            lock.unlock();
        }

        if (shouldBroadcast) {
            broadcastAppendEntries();
        }
        return future;
    }

    /**
     * Reads a key from the local committed KV state machine.
     *
     * <p>When {@code linearizable} is true, rejects reads on non-leaders with a {@code leaderHint}.
     */
    public ClientReadResult read(String key, boolean linearizable) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("key must be non-blank");
        }
        lock.lock();
        try {
            if (!alive) {
                return ClientReadResult.failure("Node stopped", null, commitIndex, metadata.currentTerm());
            }
            if (linearizable && role != NodeRole.LEADER) {
                return ClientReadResult.failure("Not leader", leaderId, commitIndex, metadata.currentTerm());
            }
            Optional<String> value = stateMachine.get(key);
            return value
                    .map(v -> ClientReadResult.hit(v, leaderId, commitIndex, metadata.currentTerm()))
                    .orElseGet(() -> ClientReadResult.miss(leaderId, commitIndex, metadata.currentTerm()));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Handles an incoming {@code RequestVote} RPC (Raft §5.2, §5.4.1).
     */
    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        Objects.requireNonNull(request, "request must not be null");
        lock.lock();
        try {
            long currentTerm = metadata.currentTerm();

            // 1. Reject candidates with stale term.
            if (request.getTerm() < currentTerm) {
                return RequestVoteResponse.newBuilder()
                        .setTerm(currentTerm)
                        .setVoteGranted(false)
                        .build();
            }

            // 2. Step down and persist immediately if we discover a higher term.
            if (request.getTerm() > currentTerm) {
                stepDownLocked(request.getTerm());
                currentTerm = metadata.currentTerm();
            }

            // 3. Enforce one-vote-per-term AND up-to-date log restriction (§5.4.1).
            boolean canVote = metadata.canVoteFor(request.getCandidateId());
            boolean logIsUpToDate = isCandidateLogUpToDate(
                    request.getLastLogTerm(), request.getLastLogIndex(),
                    wal.lastTerm(), wal.lastIndex());

            if (canVote && logIsUpToDate) {
                persistMetadataLocked(metadata.withVote(request.getCandidateId()));
                resetElectionDeadlineLocked();
                log.debug("Granted vote to {} for term {}", request.getCandidateId(), currentTerm);
                return RequestVoteResponse.newBuilder()
                        .setTerm(currentTerm)
                        .setVoteGranted(true)
                        .build();
            }

            log.debug("Denied vote to {} for term {} (canVote={}, upToDate={})",
                    request.getCandidateId(), currentTerm, canVote, logIsUpToDate);
            return RequestVoteResponse.newBuilder()
                    .setTerm(currentTerm)
                    .setVoteGranted(false)
                    .build();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Handles an incoming {@code AppendEntries} RPC including consistency checks,
     * conflicting suffix truncation, batched durable append, and commit advancement (Raft §5.3).
     */
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        Objects.requireNonNull(request, "request must not be null");
        lock.lock();
        try {
            long currentTerm = metadata.currentTerm();

            // 1. Reject leaders with stale term.
            if (request.getTerm() < currentTerm) {
                return AppendEntriesResponse.newBuilder()
                        .setTerm(currentTerm)
                        .setSuccess(false)
                        .build();
            }

            // 2. Discover higher term -> step down and persist.
            if (request.getTerm() > currentTerm) {
                stepDownLocked(request.getTerm());
                currentTerm = metadata.currentTerm();
            } else if (role != NodeRole.FOLLOWER) {
                // Another candidate won the current term.
                role = NodeRole.FOLLOWER;
                votesReceived.clear();
                nextIndex.clear();
                matchIndex.clear();
                failPendingWritesLocked("Stepped down to follower", request.getLeaderId());
            }

            leaderId = request.getLeaderId();
            resetElectionDeadlineLocked();

            // 3. Log consistency check on prevLogIndex / prevLogTerm (§5.3).
            long prevLogIndex = request.getPrevLogIndex();
            long prevLogTerm = request.getPrevLogTerm();
            OptionalLong localTerm = wal.termAt(prevLogIndex);
            if (localTerm.isEmpty()) {
                return AppendEntriesResponse.newBuilder()
                        .setTerm(currentTerm)
                        .setSuccess(false)
                        .setConflictIndex(wal.lastIndex() + 1)
                        .setConflictTerm(0L)
                        .build();
            }
            if (localTerm.getAsLong() != prevLogTerm) {
                long conflictTerm = localTerm.getAsLong();
                long conflictIndex = prevLogIndex;
                while (conflictIndex > 1 && wal.termAt(conflictIndex - 1).orElse(-1L) == conflictTerm) {
                    conflictIndex--;
                }
                return AppendEntriesResponse.newBuilder()
                        .setTerm(currentTerm)
                        .setSuccess(false)
                        .setConflictIndex(conflictIndex)
                        .setConflictTerm(conflictTerm)
                        .build();
            }

            // 4. Resolve conflicts and append new entries durably in one batched fsync.
            List<LogEntryProto> incomingProtos = request.getEntriesList();
            if (!incomingProtos.isEmpty()) {
                long expectedIndex = prevLogIndex + 1;
                List<LogEntry> toAppend = new ArrayList<>();
                try {
                    for (LogEntryProto proto : incomingProtos) {
                        LogEntry incoming = LogEntry.fromProto(proto);
                        if (incoming.index() != expectedIndex) {
                            throw new IllegalArgumentException(
                                    "Non-contiguous AppendEntries entry: expected=" + expectedIndex
                                            + ", got=" + incoming.index());
                        }
                        Optional<LogEntry> existing = wal.get(incoming.index());
                        if (existing.isPresent()) {
                            if (existing.get().term() != incoming.term()) {
                                // Truncate conflicting suffix and append from this point onward.
                                wal.truncateFrom(incoming.index());
                                toAppend.add(incoming);
                            }
                            // Identical index and term: idempotently skip without disturbing later entries.
                        } else {
                            toAppend.add(incoming);
                        }
                        expectedIndex++;
                    }
                    if (!toAppend.isEmpty()) {
                        wal.appendAll(toAppend);
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException("Failed persisting AppendEntries to WAL", e);
                }
            }

            // 5. Advance commitIndex safely (never past entries verified against this leader).
            if (request.getLeaderCommit() > commitIndex) {
                long safeBound = !incomingProtos.isEmpty()
                        ? incomingProtos.get(incomingProtos.size() - 1).getIndex()
                        : Math.min(prevLogIndex, wal.lastIndex());
                long newCommit = Math.min(request.getLeaderCommit(), safeBound);
                if (newCommit > commitIndex) {
                    commitIndex = newCommit;
                    applyCommittedEntriesLocked();
                }
            }

            return AppendEntriesResponse.newBuilder()
                    .setTerm(currentTerm)
                    .setSuccess(true)
                    .build();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Captures an immutable read-only snapshot of this node's current state.
     */
    public NodeSnapshot snapshot() {
        lock.lock();
        try {
            return new NodeSnapshot(
                    config.nodeId(),
                    role,
                    metadata.currentTerm(),
                    metadata.votedFor(),
                    leaderId,
                    commitIndex,
                    lastApplied,
                    wal.lastIndex(),
                    wal.lastTerm(),
                    alive,
                    wal.recentEntries(SNAPSHOT_LOG_WINDOW),
                    Set.copyOf(partitionedPeers),
                    System.currentTimeMillis()
            );
        } finally {
            lock.unlock();
        }
    }

    /**
     * Captures an immutable read-only copy of the committed KV state machine.
     */
    public Map<String, String> stateMachineSnapshot() {
        return stateMachine.snapshot();
    }

    public long walFileSizeBytes() {
        return wal.fileSizeBytes();
    }

    public String nodeId() {
        return config.nodeId();
    }

    public ClusterConfig config() {
        return config;
    }

    public boolean isAlive() {
        return alive;
    }

    public void partitionFrom(String peerId) {
        Objects.requireNonNull(peerId, "peerId must not be null");
        partitionedPeers.add(peerId);
    }

    public void healPartition(String peerId) {
        Objects.requireNonNull(peerId, "peerId must not be null");
        partitionedPeers.remove(peerId);
    }

    public void healAllPartitions() {
        partitionedPeers.clear();
    }

    public boolean isPartitionedFrom(String peerId) {
        return peerId != null && partitionedPeers.contains(peerId);
    }

    private void onTick() {
        withMdc(() -> {
            long now = System.nanoTime();
            boolean shouldStartElection = false;
            boolean shouldReplicate = false;

            lock.lock();
            try {
                if (!alive) {
                    return;
                }
                if (role == NodeRole.LEADER) {
                    long heartbeatNanos = TimeUnit.MILLISECONDS.toNanos(config.heartbeatIntervalMs());
                    if (now - lastHeartbeatSentNanos >= heartbeatNanos) {
                        lastHeartbeatSentNanos = now;
                        shouldReplicate = true;
                    }
                } else if (now >= electionDeadlineNanos) {
                    shouldStartElection = true;
                }
            } finally {
                lock.unlock();
            }

            if (shouldStartElection) {
                startElection();
            } else if (shouldReplicate) {
                broadcastAppendEntries();
            }
        });
    }

    private void startElection() {
        final RequestVoteRequest request;
        final List<ClusterConfig.PeerAddress> peers;
        final ExecutorService executor;
        final long electionTerm;
        boolean wonImmediately = false;

        lock.lock();
        try {
            if (!alive || role == NodeRole.LEADER) {
                return;
            }
            PersistentMetadata nextMeta = metadata.forNewTerm(metadata.currentTerm() + 1).withVote(config.nodeId());
            persistMetadataLocked(nextMeta);

            role = NodeRole.CANDIDATE;
            leaderId = null;
            votesReceived.clear();
            votesReceived.add(config.nodeId());
            resetElectionDeadlineLocked();

            electionTerm = metadata.currentTerm();
            log.info("Starting election for term {} (votes={}/{})",
                    electionTerm, votesReceived.size(), config.quorumSize());

            if (votesReceived.size() >= config.quorumSize()) {
                becomeLeaderLocked();
                wonImmediately = true;
            }

            request = RequestVoteRequest.newBuilder()
                    .setTerm(electionTerm)
                    .setCandidateId(config.nodeId())
                    .setLastLogIndex(wal.lastIndex())
                    .setLastLogTerm(wal.lastTerm())
                    .build();
            peers = config.remotePeers();
            executor = rpcExecutor;
        } finally {
            lock.unlock();
        }

        if (wonImmediately) {
            broadcastAppendEntries();
            return;
        }
        if (executor == null || executor.isShutdown()) {
            return;
        }

        for (ClusterConfig.PeerAddress peer : peers) {
            if (isPartitionedFrom(peer.nodeId())) {
                continue;
            }
            submitAsync(executor, () -> sendRequestVote(peer, request, electionTerm));
        }
    }

    private void sendRequestVote(ClusterConfig.PeerAddress peer, RequestVoteRequest request, long electionTerm) {
        if (!alive || isPartitionedFrom(peer.nodeId())) {
            return;
        }
        final RequestVoteResponse response;
        try {
            response = transport.requestVote(peer, request, config.rpcTimeoutMs());
        } catch (IOException e) {
            log.debug("RequestVote to {} failed for term {}: {}", peer.nodeId(), electionTerm, e.getMessage());
            return;
        }

        boolean becameLeader = false;
        lock.lock();
        try {
            if (!alive) {
                return;
            }
            if (response.getTerm() > metadata.currentTerm()) {
                stepDownLocked(response.getTerm());
                return;
            }
            if (role != NodeRole.CANDIDATE || metadata.currentTerm() != electionTerm) {
                return;
            }
            if (response.getVoteGranted()) {
                votesReceived.add(peer.nodeId());
                log.debug("Received vote from {} for term {} ({}/{})",
                        peer.nodeId(), electionTerm, votesReceived.size(), config.quorumSize());
                if (votesReceived.size() >= config.quorumSize()) {
                    becomeLeaderLocked();
                    becameLeader = true;
                }
            }
        } finally {
            lock.unlock();
        }

        if (becameLeader) {
            broadcastAppendEntries();
        }
    }

    private void broadcastAppendEntries() {
        final List<PeerDispatch> dispatches = new ArrayList<>();
        final ExecutorService executor;

        lock.lock();
        try {
            if (!alive || role != NodeRole.LEADER) {
                return;
            }
            lastHeartbeatSentNanos = System.nanoTime();
            long leaderTerm = metadata.currentTerm();
            executor = rpcExecutor;

            for (ClusterConfig.PeerAddress peer : config.remotePeers()) {
                if (isPartitionedFrom(peer.nodeId())) {
                    continue;
                }
                dispatches.add(buildAppendDispatchLocked(peer, leaderTerm));
            }
        } finally {
            lock.unlock();
        }

        if (executor == null || executor.isShutdown()) {
            return;
        }

        for (PeerDispatch dispatch : dispatches) {
            submitAsync(executor, () -> sendAppendEntries(dispatch));
        }
    }

    private PeerDispatch buildAppendDispatchLocked(ClusterConfig.PeerAddress peer, long leaderTerm) {
        long peerNext = nextIndex.getOrDefault(peer.nodeId(), wal.lastIndex() + 1);
        long prevLogIndex = Math.max(0L, peerNext - 1);
        long prevLogTerm = wal.termAt(prevLogIndex).orElse(0L);

        List<LogEntry> entries = wal.readFrom(prevLogIndex + 1);
        if (entries.size() > MAX_APPEND_BATCH_SIZE) {
            entries = entries.subList(0, MAX_APPEND_BATCH_SIZE);
        }

        AppendEntriesRequest.Builder builder = AppendEntriesRequest.newBuilder()
                .setTerm(leaderTerm)
                .setLeaderId(config.nodeId())
                .setPrevLogIndex(prevLogIndex)
                .setPrevLogTerm(prevLogTerm)
                .setLeaderCommit(commitIndex);
        for (LogEntry entry : entries) {
            builder.addEntries(entry.toProto());
        }
        return new PeerDispatch(peer, builder.build(), leaderTerm, prevLogIndex, entries.size());
    }

    private void sendAppendEntries(PeerDispatch dispatch) {
        ClusterConfig.PeerAddress peer = dispatch.peer();
        if (!alive || isPartitionedFrom(peer.nodeId())) {
            return;
        }
        final AppendEntriesResponse response;
        try {
            response = transport.appendEntries(peer, dispatch.request(), config.rpcTimeoutMs());
        } catch (IOException e) {
            log.debug("AppendEntries to {} failed for term {}: {}",
                    peer.nodeId(), dispatch.leaderTerm(), e.getMessage());
            return;
        }

        PeerDispatch followUp = null;
        ExecutorService executor = null;

        lock.lock();
        try {
            if (!alive) {
                return;
            }
            if (response.getTerm() > metadata.currentTerm()) {
                stepDownLocked(response.getTerm());
                return;
            }
            if (role != NodeRole.LEADER || metadata.currentTerm() != dispatch.leaderTerm()) {
                return;
            }

            if (response.getSuccess()) {
                long replicatedUpTo = dispatch.prevLogIndex() + dispatch.entryCount();
                long currentMatch = matchIndex.getOrDefault(peer.nodeId(), 0L);
                if (replicatedUpTo > currentMatch) {
                    matchIndex.put(peer.nodeId(), replicatedUpTo);
                }
                long computedNext = matchIndex.getOrDefault(peer.nodeId(), 0L) + 1;
                if (computedNext > nextIndex.getOrDefault(peer.nodeId(), 1L)) {
                    nextIndex.put(peer.nodeId(), computedNext);
                }
                advanceCommitIndexLocked();

                // Catch up immediately if more entries remain beyond this batch.
                if (nextIndex.getOrDefault(peer.nodeId(), 1L) <= wal.lastIndex()) {
                    followUp = buildAppendDispatchLocked(peer, dispatch.leaderTerm());
                    executor = rpcExecutor;
                }
            } else {
                long oldNext = nextIndex.getOrDefault(peer.nodeId(), wal.lastIndex() + 1);
                long newNext = computeBacktrackNextIndexLocked(oldNext, response);
                nextIndex.put(peer.nodeId(), newNext);
                log.debug("AppendEntries rejected by {} (conflictTerm={}, conflictIndex={}); backtracking nextIndex {} -> {}",
                        peer.nodeId(), response.getConflictTerm(), response.getConflictIndex(), oldNext, newNext);
                if (newNext < oldNext) {
                    followUp = buildAppendDispatchLocked(peer, dispatch.leaderTerm());
                    executor = rpcExecutor;
                }
            }
        } finally {
            lock.unlock();
        }

        if (followUp != null && executor != null && !executor.isShutdown()) {
            PeerDispatch nextDispatch = followUp;
            submitAsync(executor, () -> sendAppendEntries(nextDispatch));
        }
    }

    private long computeBacktrackNextIndexLocked(long currentNext, AppendEntriesResponse response) {
        long candidateNext;
        long conflictTerm = response.getConflictTerm();
        long conflictIndex = response.getConflictIndex();

        if (conflictTerm > 0) {
            long lastWithConflictTerm = findLastIndexWithTermLocked(conflictTerm);
            candidateNext = (lastWithConflictTerm > 0)
                    ? lastWithConflictTerm + 1
                    : Math.max(1L, conflictIndex);
        } else if (conflictIndex > 0) {
            candidateNext = conflictIndex;
        } else {
            candidateNext = Math.max(1L, currentNext - 1);
        }

        return Math.max(1L, Math.min(candidateNext, wal.lastIndex() + 1));
    }

    private long findLastIndexWithTermLocked(long targetTerm) {
        for (long idx = wal.lastIndex(); idx >= 1; idx--) {
            OptionalLong t = wal.termAt(idx);
            if (t.isPresent() && t.getAsLong() == targetTerm) {
                return idx;
            }
            if (t.isPresent() && t.getAsLong() < targetTerm) {
                break;
            }
        }
        return 0L;
    }

    /**
     * Advances {@code commitIndex} using Raft §5.4.2 rule: only commit entries from {@code currentTerm}
     * by counting quorum replicas (prior-term entries commit indirectly beneath them).
     */
    void advanceCommitIndexLocked() {
        long currentTerm = metadata.currentTerm();
        int quorum = config.quorumSize();

        for (long idx = wal.lastIndex(); idx > commitIndex; idx--) {
            if (wal.termAt(idx).orElse(0L) != currentTerm) {
                continue;
            }
            int replicatedCount = 1; // Self (leader)
            for (ClusterConfig.PeerAddress peer : config.remotePeers()) {
                if (matchIndex.getOrDefault(peer.nodeId(), 0L) >= idx) {
                    replicatedCount++;
                }
            }
            if (replicatedCount >= quorum) {
                commitIndex = idx;
                applyCommittedEntriesLocked();
                break;
            }
        }
    }

    private void applyCommittedEntriesLocked() {
        while (lastApplied < commitIndex) {
            long nextApply = lastApplied + 1;
            LogEntry entry = wal.get(nextApply).orElseThrow(
                    () -> new IllegalStateException("Missing committed WAL entry at index " + nextApply));
            stateMachine.apply(entry);
            lastApplied = nextApply;
            CompletableFuture<ClientWriteResult> future = pendingWrites.remove(nextApply);
            if (future != null) {
                future.complete(ClientWriteResult.ok(config.nodeId(), commitIndex, metadata.currentTerm()));
            }
        }
    }

    private void becomeLeaderLocked() {
        role = NodeRole.LEADER;
        leaderId = config.nodeId();
        votesReceived.clear();
        lastHeartbeatSentNanos = 0L;

        // Initialize per-peer replication cursors (§5.3).
        nextIndex.clear();
        matchIndex.clear();
        long initialNext = wal.lastIndex() + 1;
        for (ClusterConfig.PeerAddress peer : config.remotePeers()) {
            nextIndex.put(peer.nodeId(), initialNext);
            matchIndex.put(peer.nodeId(), 0L);
        }

        // Raft §5.4.2: append a NOOP entry in the new leader's term to commit prior-term entries safely.
        LogEntry noop = new LogEntry(initialNext, metadata.currentTerm(), Command.noop());
        try {
            wal.append(noop);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed appending leader NOOP entry", e);
        }
        advanceCommitIndexLocked();
        log.info("Elected LEADER for term {} (appended NOOP at index={})", metadata.currentTerm(), noop.index());
    }

    private void stepDownLocked(long newTerm) {
        NodeRole previousRole = role;
        long previousTerm = metadata.currentTerm();
        persistMetadataLocked(metadata.forNewTerm(newTerm));
        role = NodeRole.FOLLOWER;
        leaderId = null;
        votesReceived.clear();
        nextIndex.clear();
        matchIndex.clear();
        failPendingWritesLocked("Stepped down due to higher term " + newTerm, null);
        resetElectionDeadlineLocked();
        if (previousRole != NodeRole.FOLLOWER || previousTerm != newTerm) {
            log.info("Stepped down from {} (term {}) to FOLLOWER (term {})",
                    previousRole, previousTerm, newTerm);
        }
    }

    private void failPendingWritesLocked(String reason, String hint) {
        if (pendingWrites.isEmpty()) {
            return;
        }
        ClientWriteResult failure = ClientWriteResult.failure(reason, hint, commitIndex, metadata.currentTerm());
        for (CompletableFuture<ClientWriteResult> future : pendingWrites.values()) {
            future.complete(failure);
        }
        pendingWrites.clear();
    }

    private void persistMetadataLocked(PersistentMetadata next) {
        try {
            metadataStore.save(next);
            metadata = next;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to persist Raft metadata: " + next, e);
        }
    }

    private void resetElectionDeadlineLocked() {
        int min = config.minElectionTimeoutMs();
        int max = config.maxElectionTimeoutMs();
        long timeoutMs = (min == max)
                ? min
                : ThreadLocalRandom.current().nextLong(min, max + 1L);
        electionDeadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    }

    private void submitAsync(ExecutorService executor, Runnable task) {
        try {
            executor.execute(() -> withMdc(task));
        } catch (RuntimeException ignored) {
            // Expected during concurrent shutdown.
        }
    }

    private void withMdc(Runnable task) {
        MDC.put("nodeId", config.nodeId());
        try {
            task.run();
        } catch (Throwable t) {
            log.error("Unhandled error in Raft task", t);
        } finally {
            MDC.remove("nodeId");
        }
    }

    private static void shutdownExecutor(ExecutorService executor) {
        if (executor == null) {
            return;
        }
        executor.shutdownNow();
        try {
            executor.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private record PeerDispatch(
            ClusterConfig.PeerAddress peer,
            AppendEntriesRequest request,
            long leaderTerm,
            long prevLogIndex,
            int entryCount
    ) {
    }

    /**
     * Raft §5.4.1 log up-to-date comparison.
     */
    static boolean isCandidateLogUpToDate(
            long candidateLastTerm,
            long candidateLastIndex,
            long localLastTerm,
            long localLastIndex
    ) {
        if (candidateLastTerm != localLastTerm) {
            return candidateLastTerm > localLastTerm;
        }
        return candidateLastIndex >= localLastIndex;
    }
}
