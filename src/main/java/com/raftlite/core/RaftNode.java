package com.raftlite.core;

import com.raftlite.kv.KvStateMachine;
import com.raftlite.proto.AppendEntriesRequest;
import com.raftlite.proto.AppendEntriesResponse;
import com.raftlite.proto.InstallSnapshotRequest;
import com.raftlite.proto.InstallSnapshotResponse;
import com.raftlite.proto.LogEntryProto;
import com.raftlite.proto.RequestVoteRequest;
import com.raftlite.proto.RequestVoteResponse;
import com.raftlite.proto.SnapshotEntryProto;
import com.raftlite.rpc.RaftTransport;
import com.raftlite.wal.MetadataStore;
import com.raftlite.wal.SnapshotStore;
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
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Core Raft consensus engine supporting:
 * <ul>
 *   <li>Pre-Vote protocol (Raft Thesis §9.6) to prevent disruptive term bumps.</li>
 *   <li>Leader election, heartbeats, and term-based split-brain prevention.</li>
 *   <li>Log replication with fast conflict backtracking and quorum commit (§5.3, §5.4.2).</li>
 *   <li>Group-commit WAL batching for concurrent client proposals.</li>
 *   <li>Linearizable reads via {@code ReadIndex} quorum confirmation (§8).</li>
 *   <li>Log compaction and {@code InstallSnapshot} catch-up (§7).</li>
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
    private final SnapshotStore snapshotStore;

    private final ReentrantLock lock = new ReentrantLock();
    private final Set<String> partitionedPeers = ConcurrentHashMap.newKeySet();
    private final ConcurrentLinkedQueue<QueuedProposal> writeQueue = new ConcurrentLinkedQueue<>();

    // Metrics counters (for Prometheus /metrics & observability)
    private final AtomicLong electionsStarted = new AtomicLong();
    private final AtomicLong preVotesStarted = new AtomicLong();
    private final AtomicLong readIndexChecks = new AtomicLong();
    private final AtomicLong snapshotsTaken = new AtomicLong();
    private final AtomicLong groupCommitBatches = new AtomicLong();
    private final AtomicLong groupCommitEntries = new AtomicLong();

    // Guarded by lock
    private PersistentMetadata metadata;
    private NodeRole role = NodeRole.FOLLOWER;
    private String leaderId = null;
    private long commitIndex = 0L;
    private long lastApplied = 0L;
    private long electionDeadlineNanos = 0L;
    private long lastHeartbeatSentNanos = 0L;
    private long lastValidLeaderHearNanos = 0L;
    private long preVoteGeneration = 0L;
    private final Set<String> preVotesReceived = new HashSet<>();
    private final Set<String> votesReceived = new HashSet<>();
    private final Map<String, Long> nextIndex = new HashMap<>();
    private final Map<String, Long> matchIndex = new HashMap<>();
    private final Map<Long, CompletableFuture<ClientWriteResult>> pendingWrites = new HashMap<>();
    private volatile boolean alive = false;

    private ScheduledExecutorService ticker;
    private ExecutorService rpcExecutor;

    private record QueuedProposal(Command command, CompletableFuture<ClientWriteResult> future) {
    }

    public RaftNode(
            ClusterConfig config,
            MetadataStore metadataStore,
            WriteAheadLog wal,
            KvStateMachine stateMachine,
            RaftTransport transport
    ) {
        this(config, metadataStore, wal, stateMachine, transport, null);
    }

    public RaftNode(
            ClusterConfig config,
            MetadataStore metadataStore,
            WriteAheadLog wal,
            KvStateMachine stateMachine,
            RaftTransport transport,
            SnapshotStore snapshotStore
    ) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.metadataStore = Objects.requireNonNull(metadataStore, "metadataStore must not be null");
        this.wal = Objects.requireNonNull(wal, "wal must not be null");
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine must not be null");
        this.transport = Objects.requireNonNull(transport, "transport must not be null");
        this.snapshotStore = snapshotStore;
        this.metadata = metadataStore.load();

        long baseIdx = wal.baseIndex();
        if (snapshotStore != null) {
            baseIdx = Math.max(baseIdx, snapshotStore.load().lastIncludedIndex());
        }
        if (baseIdx > 0 && stateMachine.lastApplied() >= baseIdx) {
            this.commitIndex = baseIdx;
            this.lastApplied = baseIdx;
        }
    }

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
            preVotesReceived.clear();
            nextIndex.clear();
            matchIndex.clear();
            lastValidLeaderHearNanos = 0L;
            resetElectionDeadlineLocked();

            String id = config.nodeId();
            ticker = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "raft-ticker-" + id);
                t.setDaemon(true);
                return t;
            });
            AtomicInteger rpcThreadSeq = new AtomicInteger(1);
            int poolSize = Math.max(4, config.remotePeers().size() * 3);
            rpcExecutor = Executors.newFixedThreadPool(poolSize, r -> {
                Thread t = new Thread(r, "raft-rpc-" + id + "-" + rpcThreadSeq.getAndIncrement());
                t.setDaemon(true);
                return t;
            });

            ticker.scheduleAtFixedRate(this::onTick, TICK_INTERVAL_MS, TICK_INTERVAL_MS, TimeUnit.MILLISECONDS);
            withMdc(() -> log.info("Started RaftNode (term={}, votedFor={}, baseIndex={}, lastLogIndex={}, lastLogTerm={})",
                    metadata.currentTerm(), metadata.votedFor(), wal.baseIndex(), wal.lastIndex(), wal.lastTerm()));
        } finally {
            lock.unlock();
        }
    }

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
            preVotesReceived.clear();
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

        QueuedProposal q;
        while ((q = writeQueue.poll()) != null) {
            q.future().complete(ClientWriteResult.failure("Node stopped", null, commitIndex, metadata.currentTerm()));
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
     * Proposes a command using group-commit WAL batching so concurrent writers share one {@code fsync}.
     */
    public CompletableFuture<ClientWriteResult> propose(Command command) {
        Objects.requireNonNull(command, "command must not be null");
        CompletableFuture<ClientWriteResult> future = new CompletableFuture<>();
        writeQueue.add(new QueuedProposal(command, future));
        flushWriteQueue();
        return future;
    }

    private void flushWriteQueue() {
        boolean shouldBroadcast = false;
        lock.lock();
        try {
            List<QueuedProposal> batch = new ArrayList<>();
            QueuedProposal item;
            while ((item = writeQueue.poll()) != null) {
                batch.add(item);
            }
            if (batch.isEmpty()) {
                return;
            }

            if (!alive) {
                ClientWriteResult fail = ClientWriteResult.failure("Node stopped", null, commitIndex, metadata.currentTerm());
                for (QueuedProposal p : batch) p.future().complete(fail);
                return;
            }
            if (role != NodeRole.LEADER) {
                ClientWriteResult fail = ClientWriteResult.failure("Not leader", leaderId, commitIndex, metadata.currentTerm());
                for (QueuedProposal p : batch) p.future().complete(fail);
                return;
            }

            long nextIdx = wal.lastIndex() + 1;
            long term = metadata.currentTerm();
            List<LogEntry> entries = new ArrayList<>(batch.size());
            for (QueuedProposal p : batch) {
                entries.add(new LogEntry(nextIdx++, term, p.command()));
            }

            try {
                wal.appendAll(entries);
                groupCommitBatches.incrementAndGet();
                groupCommitEntries.addAndGet(entries.size());
            } catch (IOException e) {
                ClientWriteResult fail = ClientWriteResult.failure(
                        "WAL append failed: " + e.getMessage(), config.nodeId(), commitIndex, term);
                for (QueuedProposal p : batch) p.future().complete(fail);
                return;
            }

            for (int i = 0; i < batch.size(); i++) {
                pendingWrites.put(entries.get(i).index(), batch.get(i).future());
            }
            advanceCommitIndexLocked();
            shouldBroadcast = !config.remotePeers().isEmpty()
                    && batch.stream().anyMatch(p -> !p.future().isDone());
        } finally {
            lock.unlock();
        }

        if (shouldBroadcast) {
            broadcastReplication();
        }
    }

    /**
     * Reads a key from the local committed KV state machine.
     *
     * <p>When {@code linearizable} is {@code true}, executes the Raft {@code ReadIndex} protocol:
     * verifies leadership with a quorum heartbeat round-trip before serving the read so a
     * partitioned former leader can never return stale data.
     */
    public ClientReadResult read(String key, boolean linearizable) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("key must be non-blank");
        }
        final long readTerm;
        final long readIndex;
        final List<ClusterConfig.PeerAddress> peers;
        final ExecutorService executor;

        lock.lock();
        try {
            if (!alive) {
                return ClientReadResult.failure("Node stopped", null, commitIndex, metadata.currentTerm());
            }
            if (!linearizable) {
                return readLocalLocked(key);
            }
            if (role != NodeRole.LEADER) {
                return ClientReadResult.failure("Not leader", leaderId, commitIndex, metadata.currentTerm());
            }
            readTerm = metadata.currentTerm();
            readIndex = commitIndex;
            peers = config.remotePeers();
            executor = rpcExecutor;
            if (peers.isEmpty()) {
                readIndexChecks.incrementAndGet();
                return readLocalLocked(key);
            }
        } finally {
            lock.unlock();
        }

        // ReadIndex quorum confirmation round-trip (outside lock).
        readIndexChecks.incrementAndGet();
        boolean quorumConfirmed = confirmLeadershipQuorum(readTerm, peers, executor);
        if (!quorumConfirmed) {
            lock.lock();
            try {
                return ClientReadResult.failure(
                        "Failed ReadIndex quorum confirmation", leaderId, commitIndex, metadata.currentTerm());
            } finally {
                lock.unlock();
            }
        }

        lock.lock();
        try {
            if (!alive || role != NodeRole.LEADER || metadata.currentTerm() != readTerm) {
                return ClientReadResult.failure(
                        "Lost leadership during ReadIndex", leaderId, commitIndex, metadata.currentTerm());
            }
            if (lastApplied < readIndex) {
                applyCommittedEntriesLocked();
            }
            return readLocalLocked(key);
        } finally {
            lock.unlock();
        }
    }

    private boolean confirmLeadershipQuorum(
            long leaderTerm,
            List<ClusterConfig.PeerAddress> peers,
            ExecutorService executor
    ) {
        if (executor == null || executor.isShutdown()) {
            return false;
        }
        int quorum = config.quorumSize();
        AtomicInteger acks = new AtomicInteger(1); // Self (leader)
        CountDownLatch quorumLatch = new CountDownLatch(Math.max(0, quorum - 1));
        CountDownLatch doneLatch = new CountDownLatch(peers.size());

        AppendEntriesRequest probe;
        lock.lock();
        try {
            probe = AppendEntriesRequest.newBuilder()
                    .setTerm(leaderTerm)
                    .setLeaderId(config.nodeId())
                    .setPrevLogIndex(wal.lastIndex())
                    .setPrevLogTerm(wal.lastTerm())
                    .setLeaderCommit(commitIndex)
                    .build();
        } finally {
            lock.unlock();
        }

        for (ClusterConfig.PeerAddress peer : peers) {
            if (isPartitionedFrom(peer.nodeId())) {
                doneLatch.countDown();
                continue;
            }
            submitAsync(executor, () -> {
                try {
                    AppendEntriesResponse resp = transport.appendEntries(peer, probe, config.rpcTimeoutMs());
                    if (resp.getTerm() > leaderTerm) {
                        lock.lock();
                        try {
                            if (alive && resp.getTerm() > metadata.currentTerm()) {
                                stepDownLocked(resp.getTerm());
                            }
                        } finally {
                            lock.unlock();
                        }
                        return;
                    }
                    if (resp.getTerm() == leaderTerm) {
                        acks.incrementAndGet();
                        quorumLatch.countDown();
                    }
                } catch (IOException ignored) {
                    // Unreachable peer does not contribute to quorum.
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        try {
            long waitMs = Math.max(150L, config.rpcTimeoutMs() * 2L);
            return quorumLatch.await(waitMs, TimeUnit.MILLISECONDS) && acks.get() >= quorum;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private ClientReadResult readLocalLocked(String key) {
        Optional<String> value = stateMachine.get(key);
        return value
                .map(v -> ClientReadResult.hit(v, leaderId, commitIndex, metadata.currentTerm()))
                .orElseGet(() -> ClientReadResult.miss(leaderId, commitIndex, metadata.currentTerm()));
    }

    /**
     * Handles a non-disruptive {@code PreVote} RPC (Raft Thesis §9.6).
     * Never modifies {@code currentTerm}, {@code votedFor}, or election timer.
     */
    public RequestVoteResponse handlePreVote(RequestVoteRequest request) {
        Objects.requireNonNull(request, "request must not be null");
        lock.lock();
        try {
            long currentTerm = metadata.currentTerm();
            if (request.getTerm() < currentTerm) {
                return RequestVoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(false).build();
            }

            long minElectionNanos = TimeUnit.MILLISECONDS.toNanos(config.minElectionTimeoutMs());
            boolean hasActiveLeader = lastValidLeaderHearNanos > 0
                    && (System.nanoTime() - lastValidLeaderHearNanos) < minElectionNanos;
            if (hasActiveLeader) {
                log.debug("Denied PreVote to {} (active leader {} heard recently)",
                        request.getCandidateId(), leaderId);
                return RequestVoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(false).build();
            }

            boolean logUpToDate = isCandidateLogUpToDate(
                    request.getLastLogTerm(), request.getLastLogIndex(),
                    wal.lastTerm(), wal.lastIndex());
            return RequestVoteResponse.newBuilder()
                    .setTerm(currentTerm)
                    .setVoteGranted(logUpToDate)
                    .build();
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
            if (request.getTerm() < currentTerm) {
                return RequestVoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(false).build();
            }
            if (request.getTerm() > currentTerm) {
                stepDownLocked(request.getTerm());
                currentTerm = metadata.currentTerm();
            }

            boolean canVote = metadata.canVoteFor(request.getCandidateId());
            boolean logIsUpToDate = isCandidateLogUpToDate(
                    request.getLastLogTerm(), request.getLastLogIndex(),
                    wal.lastTerm(), wal.lastIndex());

            if (canVote && logIsUpToDate) {
                persistMetadataLocked(metadata.withVote(request.getCandidateId()));
                resetElectionDeadlineLocked();
                log.debug("Granted vote to {} for term {}", request.getCandidateId(), currentTerm);
                return RequestVoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(true).build();
            }

            return RequestVoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(false).build();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Handles an incoming {@code AppendEntries} RPC including consistency checks,
     * conflicting suffix truncation, batched durable append, and commit advancement.
     */
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        Objects.requireNonNull(request, "request must not be null");
        lock.lock();
        try {
            long currentTerm = metadata.currentTerm();
            if (request.getTerm() < currentTerm) {
                return AppendEntriesResponse.newBuilder().setTerm(currentTerm).setSuccess(false).build();
            }
            if (request.getTerm() > currentTerm) {
                stepDownLocked(request.getTerm());
                currentTerm = metadata.currentTerm();
            } else if (role != NodeRole.FOLLOWER) {
                role = NodeRole.FOLLOWER;
                votesReceived.clear();
                preVotesReceived.clear();
                nextIndex.clear();
                matchIndex.clear();
                failPendingWritesLocked("Stepped down to follower", request.getLeaderId());
            }

            leaderId = request.getLeaderId();
            lastValidLeaderHearNanos = System.nanoTime();
            resetElectionDeadlineLocked();

            long prevLogIndex = request.getPrevLogIndex();
            long prevLogTerm = request.getPrevLogTerm();
            long baseIdx = wal.baseIndex();

            // If prevLogIndex is already inside our compacted snapshot, ask leader to stay above baseIndex.
            if (prevLogIndex < baseIdx) {
                return AppendEntriesResponse.newBuilder()
                        .setTerm(currentTerm)
                        .setSuccess(false)
                        .setConflictIndex(baseIdx + 1)
                        .setConflictTerm(0L)
                        .build();
            }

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
                while (conflictIndex > baseIdx + 1 && wal.termAt(conflictIndex - 1).orElse(-1L) == conflictTerm) {
                    conflictIndex--;
                }
                return AppendEntriesResponse.newBuilder()
                        .setTerm(currentTerm)
                        .setSuccess(false)
                        .setConflictIndex(conflictIndex)
                        .setConflictTerm(conflictTerm)
                        .build();
            }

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
                                wal.truncateFrom(incoming.index());
                                toAppend.add(incoming);
                            }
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

            return AppendEntriesResponse.newBuilder().setTerm(currentTerm).setSuccess(true).build();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Handles an incoming {@code InstallSnapshot} RPC from the leader (Raft §7).
     */
    public InstallSnapshotResponse handleInstallSnapshot(InstallSnapshotRequest request) {
        Objects.requireNonNull(request, "request must not be null");
        lock.lock();
        try {
            long currentTerm = metadata.currentTerm();
            if (request.getTerm() < currentTerm) {
                return InstallSnapshotResponse.newBuilder().setTerm(currentTerm).setSuccess(false).build();
            }
            if (request.getTerm() > currentTerm) {
                stepDownLocked(request.getTerm());
                currentTerm = metadata.currentTerm();
            } else if (role != NodeRole.FOLLOWER) {
                role = NodeRole.FOLLOWER;
                votesReceived.clear();
                preVotesReceived.clear();
                nextIndex.clear();
                matchIndex.clear();
                failPendingWritesLocked("Stepped down to install snapshot", request.getLeaderId());
            }

            leaderId = request.getLeaderId();
            lastValidLeaderHearNanos = System.nanoTime();
            resetElectionDeadlineLocked();

            long snapIdx = request.getLastIncludedIndex();
            long snapTerm = request.getLastIncludedTerm();
            if (snapIdx <= wal.baseIndex() || snapIdx <= commitIndex) {
                return InstallSnapshotResponse.newBuilder().setTerm(currentTerm).setSuccess(true).build();
            }

            Map<String, String> state = new LinkedHashMap<>(request.getEntriesCount());
            for (SnapshotEntryProto entry : request.getEntriesList()) {
                state.put(entry.getKey(), entry.getValue());
            }
            Set<String> reqIds = new LinkedHashSet<>(request.getAppliedRequestIdsList());
            SnapshotData snapshot = new SnapshotData(snapIdx, snapTerm, state, reqIds);

            try {
                if (snapshotStore != null) {
                    snapshotStore.save(snapshot);
                }
                wal.resetToSnapshot(snapIdx, snapTerm);
                stateMachine.restoreFromSnapshot(snapshot);
                commitIndex = snapIdx;
                lastApplied = snapIdx;
                snapshotsTaken.incrementAndGet();
                log.info("Installed snapshot from {} (lastIncludedIndex={}, lastIncludedTerm={}, keys={})",
                        request.getLeaderId(), snapIdx, snapTerm, state.size());
            } catch (IOException e) {
                throw new UncheckedIOException("Failed installing snapshot", e);
            }

            return InstallSnapshotResponse.newBuilder().setTerm(currentTerm).setSuccess(true).build();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Triggers immediate snapshot & WAL compaction up to {@code lastApplied}.
     */
    public SnapshotData takeSnapshotNow() throws IOException {
        lock.lock();
        try {
            return takeSnapshotLocked();
        } finally {
            lock.unlock();
        }
    }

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

    public Map<String, String> stateMachineSnapshot() {
        return stateMachine.snapshot();
    }

    public long walFileSizeBytes() {
        return wal.fileSizeBytes();
    }

    public long walBaseIndex() {
        return wal.baseIndex();
    }

    public long electionsStarted() {
        return electionsStarted.get();
    }

    public long preVotesStarted() {
        return preVotesStarted.get();
    }

    public long readIndexChecks() {
        return readIndexChecks.get();
    }

    public long snapshotsTaken() {
        return snapshotsTaken.get();
    }

    public long groupCommitBatches() {
        return groupCommitBatches.get();
    }

    public long groupCommitEntries() {
        return groupCommitEntries.get();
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
            boolean shouldStartPreVote = false;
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
                    shouldStartPreVote = true;
                }
            } finally {
                lock.unlock();
            }

            if (shouldStartPreVote) {
                startPreVote();
            } else if (shouldReplicate) {
                broadcastReplication();
            }
        });
    }

    private void startPreVote() {
        final RequestVoteRequest request;
        final List<ClusterConfig.PeerAddress> peers;
        final ExecutorService executor;
        final long baseTerm;
        final long gen;
        boolean skipToRealElection = false;

        lock.lock();
        try {
            if (!alive || role == NodeRole.LEADER) {
                return;
            }
            if (config.remotePeers().isEmpty()) {
                skipToRealElection = true;
                request = null;
                peers = List.of();
                executor = null;
                baseTerm = metadata.currentTerm();
                gen = 0L;
            } else {
                preVotesStarted.incrementAndGet();
                preVoteGeneration++;
                gen = preVoteGeneration;
                baseTerm = metadata.currentTerm();
                preVotesReceived.clear();
                preVotesReceived.add(config.nodeId());
                resetElectionDeadlineLocked();

                request = RequestVoteRequest.newBuilder()
                        .setTerm(baseTerm + 1)
                        .setCandidateId(config.nodeId())
                        .setLastLogIndex(wal.lastIndex())
                        .setLastLogTerm(wal.lastTerm())
                        .build();
                peers = config.remotePeers();
                executor = rpcExecutor;
                log.debug("Starting PreVote for proposed term {} (gen={})", baseTerm + 1, gen);
            }
        } finally {
            lock.unlock();
        }

        if (skipToRealElection) {
            startRealElection();
            return;
        }
        if (executor == null || executor.isShutdown()) {
            return;
        }
        for (ClusterConfig.PeerAddress peer : peers) {
            if (isPartitionedFrom(peer.nodeId())) {
                continue;
            }
            submitAsync(executor, () -> sendPreVote(peer, request, baseTerm, gen));
        }
    }

    private void sendPreVote(ClusterConfig.PeerAddress peer, RequestVoteRequest request, long baseTerm, long gen) {
        if (!alive || isPartitionedFrom(peer.nodeId())) {
            return;
        }
        final RequestVoteResponse response;
        try {
            response = transport.preVote(peer, request, config.rpcTimeoutMs());
        } catch (IOException e) {
            log.debug("PreVote to {} failed: {}", peer.nodeId(), e.getMessage());
            return;
        }

        boolean wonPreVote = false;
        lock.lock();
        try {
            if (!alive) {
                return;
            }
            if (response.getTerm() > metadata.currentTerm()) {
                stepDownLocked(response.getTerm());
                return;
            }
            if (role == NodeRole.LEADER || metadata.currentTerm() != baseTerm || preVoteGeneration != gen) {
                return;
            }
            if (response.getVoteGranted()) {
                preVotesReceived.add(peer.nodeId());
                if (preVotesReceived.size() >= config.quorumSize()) {
                    preVoteGeneration++;
                    wonPreVote = true;
                }
            }
        } finally {
            lock.unlock();
        }

        if (wonPreVote) {
            startRealElection();
        }
    }

    private void startRealElection() {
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
            electionsStarted.incrementAndGet();
            PersistentMetadata nextMeta = metadata.forNewTerm(metadata.currentTerm() + 1).withVote(config.nodeId());
            persistMetadataLocked(nextMeta);

            role = NodeRole.CANDIDATE;
            leaderId = null;
            votesReceived.clear();
            preVotesReceived.clear();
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
            broadcastReplication();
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
                if (votesReceived.size() >= config.quorumSize()) {
                    becomeLeaderLocked();
                    becameLeader = true;
                }
            }
        } finally {
            lock.unlock();
        }

        if (becameLeader) {
            broadcastReplication();
        }
    }

    private void broadcastReplication() {
        final List<PeerDispatch> appendDispatches = new ArrayList<>();
        final List<SnapshotDispatch> snapshotDispatches = new ArrayList<>();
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
                long peerNext = nextIndex.getOrDefault(peer.nodeId(), wal.lastIndex() + 1);
                if (peerNext <= wal.baseIndex() && snapshotStore != null) {
                    snapshotDispatches.add(buildSnapshotDispatchLocked(peer, leaderTerm));
                } else {
                    appendDispatches.add(buildAppendDispatchLocked(peer, leaderTerm));
                }
            }
        } finally {
            lock.unlock();
        }

        if (executor == null || executor.isShutdown()) {
            return;
        }

        for (SnapshotDispatch sd : snapshotDispatches) {
            submitAsync(executor, () -> sendInstallSnapshot(sd));
        }
        for (PeerDispatch pd : appendDispatches) {
            submitAsync(executor, () -> sendAppendEntries(pd));
        }
    }

    private SnapshotDispatch buildSnapshotDispatchLocked(ClusterConfig.PeerAddress peer, long leaderTerm) {
        SnapshotData snap = snapshotStore.load();
        InstallSnapshotRequest.Builder builder = InstallSnapshotRequest.newBuilder()
                .setTerm(leaderTerm)
                .setLeaderId(config.nodeId())
                .setLastIncludedIndex(snap.lastIncludedIndex())
                .setLastIncludedTerm(snap.lastIncludedTerm())
                .addAllAppliedRequestIds(snap.appliedRequestIds());
        for (Map.Entry<String, String> entry : snap.state().entrySet()) {
            builder.addEntries(SnapshotEntryProto.newBuilder()
                    .setKey(entry.getKey())
                    .setValue(entry.getValue())
                    .build());
        }
        return new SnapshotDispatch(peer, builder.build(), leaderTerm, snap.lastIncludedIndex());
    }

    private void sendInstallSnapshot(SnapshotDispatch dispatch) {
        ClusterConfig.PeerAddress peer = dispatch.peer();
        if (!alive || isPartitionedFrom(peer.nodeId())) {
            return;
        }
        final InstallSnapshotResponse response;
        try {
            response = transport.installSnapshot(peer, dispatch.request(), config.rpcTimeoutMs() * 2L);
        } catch (IOException e) {
            log.debug("InstallSnapshot to {} failed: {}", peer.nodeId(), e.getMessage());
            return;
        }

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
                long snapIdx = dispatch.lastIncludedIndex();
                if (snapIdx > matchIndex.getOrDefault(peer.nodeId(), 0L)) {
                    matchIndex.put(peer.nodeId(), snapIdx);
                }
                if (snapIdx + 1 > nextIndex.getOrDefault(peer.nodeId(), 1L)) {
                    nextIndex.put(peer.nodeId(), snapIdx + 1);
                }
            }
        } finally {
            lock.unlock();
        }
    }

    private PeerDispatch buildAppendDispatchLocked(ClusterConfig.PeerAddress peer, long leaderTerm) {
        long peerNext = nextIndex.getOrDefault(peer.nodeId(), wal.lastIndex() + 1);
        long prevLogIndex = Math.max(wal.baseIndex(), peerNext - 1);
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
        SnapshotDispatch snapFollowUp = null;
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

                long peerNext = nextIndex.getOrDefault(peer.nodeId(), 1L);
                if (peerNext <= wal.lastIndex()) {
                    if (peerNext <= wal.baseIndex() && snapshotStore != null) {
                        snapFollowUp = buildSnapshotDispatchLocked(peer, dispatch.leaderTerm());
                    } else {
                        followUp = buildAppendDispatchLocked(peer, dispatch.leaderTerm());
                    }
                    executor = rpcExecutor;
                }
            } else {
                long oldNext = nextIndex.getOrDefault(peer.nodeId(), wal.lastIndex() + 1);
                long newNext = computeBacktrackNextIndexLocked(oldNext, response);
                nextIndex.put(peer.nodeId(), newNext);
                if (newNext <= wal.baseIndex() && snapshotStore != null) {
                    snapFollowUp = buildSnapshotDispatchLocked(peer, dispatch.leaderTerm());
                    executor = rpcExecutor;
                } else if (newNext < oldNext) {
                    followUp = buildAppendDispatchLocked(peer, dispatch.leaderTerm());
                    executor = rpcExecutor;
                }
            }
        } finally {
            lock.unlock();
        }

        if (executor != null && !executor.isShutdown()) {
            if (snapFollowUp != null) {
                SnapshotDispatch sd = snapFollowUp;
                submitAsync(executor, () -> sendInstallSnapshot(sd));
            } else if (followUp != null) {
                PeerDispatch pd = followUp;
                submitAsync(executor, () -> sendAppendEntries(pd));
            }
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
        for (long idx = wal.lastIndex(); idx > wal.baseIndex(); idx--) {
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

    void advanceCommitIndexLocked() {
        long currentTerm = metadata.currentTerm();
        int quorum = config.quorumSize();

        for (long idx = wal.lastIndex(); idx > commitIndex; idx--) {
            if (wal.termAt(idx).orElse(0L) != currentTerm) {
                continue;
            }
            int replicatedCount = 1;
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
            ApplyResult applied = stateMachine.applyWithResult(entry);
            lastApplied = nextApply;
            CompletableFuture<ClientWriteResult> future = pendingWrites.remove(nextApply);
            if (future != null) {
                future.complete(ClientWriteResult.ok(
                        config.nodeId(), commitIndex, metadata.currentTerm(),
                        applied.conditionMatched(), applied.resultValue()));
            }
        }

        int threshold = config.snapshotThreshold();
        if (threshold > 0 && snapshotStore != null && (lastApplied - wal.baseIndex()) >= threshold) {
            try {
                takeSnapshotLocked();
            } catch (IOException e) {
                log.warn("Auto-snapshot failed at index={}: {}", lastApplied, e.getMessage());
            }
        }
    }

    private SnapshotData takeSnapshotLocked() throws IOException {
        if (snapshotStore == null || lastApplied <= wal.baseIndex()) {
            return (snapshotStore == null) ? SnapshotData.empty() : snapshotStore.load();
        }
        long snapTerm = wal.termAt(lastApplied).orElse(wal.lastTerm());
        SnapshotData snapshot = stateMachine.createSnapshot(lastApplied, snapTerm);
        snapshotStore.save(snapshot);
        wal.compactUpTo(snapshot.lastIncludedIndex(), snapshot.lastIncludedTerm());
        snapshotsTaken.incrementAndGet();
        return snapshot;
    }

    private void becomeLeaderLocked() {
        role = NodeRole.LEADER;
        leaderId = config.nodeId();
        votesReceived.clear();
        preVotesReceived.clear();
        lastHeartbeatSentNanos = 0L;

        nextIndex.clear();
        matchIndex.clear();
        long initialNext = wal.lastIndex() + 1;
        for (ClusterConfig.PeerAddress peer : config.remotePeers()) {
            nextIndex.put(peer.nodeId(), initialNext);
            matchIndex.put(peer.nodeId(), 0L);
        }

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
        preVotesReceived.clear();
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

    private record SnapshotDispatch(
            ClusterConfig.PeerAddress peer,
            InstallSnapshotRequest request,
            long leaderTerm,
            long lastIncludedIndex
    ) {
    }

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
