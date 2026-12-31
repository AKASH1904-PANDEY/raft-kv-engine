package com.raftlite.core;

import com.raftlite.kv.KvStateMachine;
import com.raftlite.rpc.GrpcRaftTransport;
import com.raftlite.rpc.KvGrpcService;
import com.raftlite.rpc.RaftGrpcService;
import com.raftlite.rpc.RaftRpcServer;
import com.raftlite.rpc.RaftTransport;
import com.raftlite.wal.MetadataStore;
import com.raftlite.wal.SnapshotStore;
import com.raftlite.wal.WriteAheadLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Lifecycle container bundling a Raft node with its durable metadata, snapshot store,
 * WAL, KV state machine, peer transport, and gRPC server.
 */
public final class NodeRuntime implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(NodeRuntime.class);

    public static final String METADATA_FILE = "metadata.state";
    public static final String WAL_FILE = "raft.wal";
    public static final String SNAPSHOT_FILE = "snapshot.state";

    private final ClusterConfig config;
    private final ReentrantLock lifecycleLock = new ReentrantLock();

    private MetadataStore metadataStore;
    private SnapshotStore snapshotStore;
    private WriteAheadLog wal;
    private KvStateMachine stateMachine;
    private RaftTransport transport;
    private RaftNode node;
    private RaftRpcServer rpcServer;
    private volatile boolean running = false;

    public NodeRuntime(ClusterConfig config) {
        this.config = Objects.requireNonNull(config, "config must not be null");
    }

    public void start() throws IOException {
        lifecycleLock.lock();
        try {
            if (running) {
                return;
            }
            Path dataDir = config.dataDir();
            MDC.put("nodeId", config.nodeId());
            try {
                metadataStore = new MetadataStore(dataDir.resolve(METADATA_FILE));
                snapshotStore = new SnapshotStore(dataDir.resolve(SNAPSHOT_FILE));
                wal = WriteAheadLog.open(dataDir.resolve(WAL_FILE));
                stateMachine = new KvStateMachine();
                SnapshotData savedSnapshot = snapshotStore.load();
                if (savedSnapshot.lastIncludedIndex() > 0) {
                    stateMachine.restoreFromSnapshot(savedSnapshot);
                    log.info("Restored KV state machine from snapshot (lastIncludedIndex={}, keys={})",
                            savedSnapshot.lastIncludedIndex(), savedSnapshot.state().size());
                }
                transport = new GrpcRaftTransport();
                node = new RaftNode(config, metadataStore, wal, stateMachine, transport, snapshotStore);
                rpcServer = new RaftRpcServer(
                        config.self().port(),
                        List.of(new RaftGrpcService(node), new KvGrpcService(node)));
                rpcServer.start();
                node.start();
                running = true;
                log.info("NodeRuntime started on {} (dataDir={}, baseIndex={}, recoveredLastIndex={})",
                        config.self().target(), dataDir, wal.baseIndex(), wal.lastIndex());
            } catch (IOException | RuntimeException e) {
                teardownLocked();
                throw e;
            } finally {
                MDC.remove("nodeId");
            }
        } finally {
            lifecycleLock.unlock();
        }
    }

    public void kill() {
        lifecycleLock.lock();
        try {
            if (!running && node == null) {
                return;
            }
            MDC.put("nodeId", config.nodeId());
            try {
                teardownLocked();
                log.info("NodeRuntime killed (data preserved at {})", config.dataDir());
            } finally {
                MDC.remove("nodeId");
            }
        } finally {
            lifecycleLock.unlock();
        }
    }

    public void restart() throws IOException {
        lifecycleLock.lock();
        try {
            kill();
            start();
        } finally {
            lifecycleLock.unlock();
        }
    }

    public boolean isRunning() {
        return running;
    }

    public ClusterConfig config() {
        return config;
    }

    public String nodeId() {
        return config.nodeId();
    }

    public Path walPath() {
        return config.dataDir().resolve(WAL_FILE);
    }

    public Path metadataPath() {
        return config.dataDir().resolve(METADATA_FILE);
    }

    public Path snapshotPath() {
        return config.dataDir().resolve(SNAPSHOT_FILE);
    }

    public RaftNode node() {
        lifecycleLock.lock();
        try {
            return node;
        } finally {
            lifecycleLock.unlock();
        }
    }

    public NodeSnapshot snapshot() {
        lifecycleLock.lock();
        try {
            if (node != null && running) {
                return node.snapshot();
            }
            long term = (metadataStore != null) ? metadataStore.load().currentTerm() : 0L;
            String votedFor = (metadataStore != null) ? metadataStore.load().votedFor() : null;
            long baseIdx = (snapshotStore != null) ? snapshotStore.load().lastIncludedIndex() : 0L;
            long baseTerm = (snapshotStore != null) ? snapshotStore.load().lastIncludedTerm() : 0L;
            return new NodeSnapshot(
                    config.nodeId(), NodeRole.FOLLOWER, term, votedFor,
                    null, baseIdx, baseIdx, baseIdx, baseTerm, false, List.of(), Set.of(), System.currentTimeMillis());
        } finally {
            lifecycleLock.unlock();
        }
    }

    public Map<String, String> kvSnapshot() {
        lifecycleLock.lock();
        try {
            return (stateMachine == null) ? Map.of() : stateMachine.snapshot();
        } finally {
            lifecycleLock.unlock();
        }
    }

    public long walFileSizeBytes() {
        lifecycleLock.lock();
        try {
            return (wal == null) ? 0L : wal.fileSizeBytes();
        } finally {
            lifecycleLock.unlock();
        }
    }

    @Override
    public void close() {
        kill();
    }

    private void teardownLocked() {
        running = false;
        if (node != null) {
            node.stop();
        }
        if (rpcServer != null) {
            rpcServer.close();
            rpcServer = null;
        }
        if (transport != null) {
            transport.close();
            transport = null;
        }
        if (wal != null) {
            try {
                wal.close();
            } catch (IOException e) {
                log.warn("Error closing WAL during teardown", e);
            }
            wal = null;
        }
    }
}
