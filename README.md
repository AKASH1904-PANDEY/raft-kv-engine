# Distributed Raft-Lite Key-Value Store & Fault-Tolerant Log Engine

A portfolio-grade, zero-cost, local-first distributed consensus engine and replicated key-value store built in **Java 17** with **gRPC**, **Protocol Buffers**, a **crash-safe `FileChannel` Write-Ahead Log (WAL)**, and a **real-time Server-Sent Events (SSE) Web Visualizer**.

---

## Architecture Diagram

```mermaid
flowchart TB
    CLI["Interactive CLI (RaftKvCli)"] --> Client["RaftKvClient (gRPC + leaderHint Redirect)"]
    Browser["Single-Page Web Dashboard (HTML/CSS/JS)"] <-->|SSE 200ms + REST| Bridge["VisualizerServer (com.sun.net.httpserver)"]
    Bridge --> Controller["ClusterController (Read-only Snapshots + Fault Controls)"]
    Controller --> Client

    Client -->|Put / Delete / Get| KvRpc["KvGrpcService"]
    Controller -.->|"Kill / Restart / Partition"| Runtime["NodeRuntime"]

    subgraph Node["Raft Node (per process or container)"]
        direction TB
        KvRpc --> RaftCore["RaftNode (ReentrantLock State Machine)"]
        RaftRpc["RaftGrpcService (RequestVote / AppendEntries)"] --> RaftCore
        RaftCore -->|"fsync before reply"| Meta["MetadataStore (currentTerm, votedFor + CRC32)"]
        RaftCore -->|"batched fsync + truncate"| WAL["WriteAheadLog (FileChannel + CRC32 + torn-tail recovery)"]
        RaftCore -->|"strict index order"| KV["KvStateMachine (ConcurrentHashMap)"]
        RaftCore -->|"immutable NodeSnapshot"| Controller
    end

    RaftCore <-->|"GrpcRaftTransport (Netty Channels)"| Peers["Peer Raft Nodes"]
```

---

## Package Structure

| Package | Responsibility |
| --- | --- |
| `com.raftlite.proto` | Generated gRPC & Protobuf classes from [`src/main/proto/raft.proto`](src/main/proto/raft.proto) (`RaftService`, `KvService`). |
| `com.raftlite.core` | Immutable domain models (`ClusterConfig`, `Command`, `LogEntry`, `NodeRole`, `NodeSnapshot`, `PersistentMetadata`), `RaftNode` consensus engine, and `NodeRuntime` crash/restart container. |
| `com.raftlite.wal` | Pure Java `FileChannel` append-only `WriteAheadLog` with CRC32 framing, $O(1)$ conflict truncation, torn-tail recovery, and atomic `MetadataStore` (temp + `fsync` + rename). |
| `com.raftlite.kv` | Deterministic `KvStateMachine` backed by `ConcurrentHashMap` with idempotent replay and index-gap rejection. |
| `com.raftlite.rpc` | `RaftTransport`, `GrpcRaftTransport`, `RaftGrpcService`, `KvGrpcService`, `RaftRpcServer`, and leader-redirecting `RaftKvClient`. |
| `com.raftlite.web` | Zero-dependency HTTP/SSE `VisualizerServer`, `ClusterController`, `JsonWriter`, `ClusterVisualizerMain`, and offline UI assets in `src/main/resources/web/`. |
| `com.raftlite.cli` | Standalone `RaftNodeMain` server entrypoint and interactive `RaftKvCli` REPL client. |

---

## Core Raft Safety Invariants Implemented

1. **Monotonic `currentTerm`:** Persisted atomically to `metadata.state` (temp file + `fsync` + atomic move + CRC32) and enforced both in the domain record and at the persistence boundary.
2. **At Most One Vote Per Term:** `votedFor` is fsync'd before sending `RequestVoteResponse(voteGranted=true)` and cannot change within the same term.
3. **Election Restriction (Raft §5.4.1):** Candidates must have a log at least as up-to-date as the voter (`lastLogTerm`, then `lastLogIndex`).
4. **Randomized Election Timeouts:** Monotonic `System.nanoTime()` deadlines avoid NTP clock jumps and split-vote livelocks.
5. **No RPCs Under Lock:** Consensus state is guarded by a `ReentrantLock`; outbound RPC requests are snapshotted under lock, sent asynchronously, and responses are re-validated against `(alive, role, currentTerm)`.
6. **Log Matching & Fast Backtracking (Raft §5.3):** `AppendEntries` verifies `prevLogIndex`/`prevLogTerm`, returns `conflictIndex`/`conflictTerm` hints for fast rollback, truncates conflicting suffixes on disk, and skips duplicate matching entries safely.
7. **Quorum Commit & Leader NOOP Barrier (Raft §5.4.2):** Newly elected leaders append a `NOOP` entry in their current term and only advance `commitIndex` for current-term entries replicated to $\lfloor N/2 \rfloor + 1$ nodes.
8. **Torn-Tail Crash Recovery:** Incomplete headers, truncated payloads, trailing CRC mismatches, and OS zero-filled tails are truncated back to the last intact frame on startup; mid-log corruption raises `WalCorruptionException`.

---

## Quickstart (Windows PowerShell)

> **Zero global Maven needed:** This repo includes the official Apache Maven Wrapper (`mvnw.cmd`). Set `JAVA_HOME` once per terminal if not already configured globally.

```powershell
# Point JAVA_HOME at your JDK 17+ installation if unset
if (-not $env:JAVA_HOME) { $env:JAVA_HOME = "C:\Program Files\Java\jdk-21" }

# 1. Compile, generate gRPC/Protobuf stubs, and run the full JUnit 5 suite (37 tests)
.\mvnw.cmd test -B

# 2. Package runnable JAR + runtime dependencies into target/lib/
.\mvnw.cmd package -DskipTests -B
```

### Launch the Live 3-Node Cluster + Web Visualizer

```powershell
.\mvnw.cmd -q exec:java "-Dexec.args=--nodes 3 --base-port 50051 --web-port 8080"
```

Open **`http://localhost:8080`** in your browser!

To launch a **5-node** cluster (survives 2 simultaneous failures):

```powershell
.\mvnw.cmd -q exec:java "-Dexec.args=--nodes 5 --base-port 50051 --web-port 8080 --data-dir data/demo5"
```

### Run the Interactive CLI Client (in a second PowerShell window)

```powershell
.\mvnw.cmd -q exec:java "-Dexec.mainClass=com.raftlite.cli.RaftKvCli" "-Dexec.args=--peers node-1=127.0.0.1:50051,node-2=127.0.0.1:50052,node-3=127.0.0.1:50053"
```

Sample REPL session:
```text
raft-kv [node-1]> put user:1 alice
OK (leader=node-2, commitIndex=2, term=1, 14ms)
raft-kv [node-2]> get user:1
alice (linearizable, commitIndex=2, term=1, 3ms)
raft-kv [node-2]> hint node-3
Cached leader hint set to: node-3
raft-kv [node-3]> put role distributed systems
OK (leader=node-2, commitIndex=3, term=1, 11ms)
raft-kv [node-2]> del user:1
OK (deleted 'user:1', leader=node-2, commitIndex=4, term=1, 9ms)
raft-kv [node-2]> exit
```

---

## Optional Docker Compose (3-Node & 5-Node)

Requires Docker Desktop. Persistent named volumes preserve WAL and metadata across container restarts.

```powershell
# 3-node cluster (ports 50051-50053)
docker compose up --build -d
docker compose logs -f

# Test leader crash & recovery
docker stop raft-node-1
docker start raft-node-1

# Tear down
docker compose down -v
```

For the **5-node** cluster (ports `50051-50055`):

```powershell
docker compose -f docker-compose.5node.yml up --build -d
docker compose -f docker-compose.5node.yml down -v
```

---

## Live Demo Walkthrough (Portfolio / Interview Script)

1. **Leader Election:** Start the 3-node visualizer at `http://localhost:8080`. Point out randomized timeouts electing a single emerald `LEADER` with a `NOOP` entry at index `#1`.
2. **Quorum Writes & Log Strip:** Use the KV console to `PUT a=1`, `PUT b=2`, `DELETE a`. Show all three nodes' WAL strips advancing identically past `commitIndex`.
3. **Leader Crash & Automatic Failover:** Click **Kill** on the leader. Watch a follower time out, bump the term, and win election within ~300–500ms. Keep issuing writes — they commit transparently on the new leader.
4. **Disk-Backed Recovery:** Click **Restart** on the killed node. It recovers from its fsync'd WAL, steps down cleanly, and catches up on missed entries.
5. **Split-Brain Partition & Heal:** Click **Partition** on the leader (isolating it from the majority). Show the majority electing a higher-term leader while the old leader cannot commit. Click **Heal** and watch the former leader step down immediately upon seeing the higher term.

---

## Test Suite Overview

| Test Class | What It Verifies |
| --- | --- |
| `CoreModelsTest` | Metadata monotonic term / single-vote invariants, Command/LogEntry validation, quorum math, snapshot immutability, Protobuf round-trips |
| `WalAndMetadataTest` | Atomic metadata persistence, CRC corruption detection, WAL batching, $O(1)$ truncation, all 4 torn-tail recovery modes, mid-log corruption detection |
| `KvStateMachineTest` | Strict apply order, duplicate replay idempotency, index-gap rejection, snapshot immutability |
| `LeaderElectionTest` | Real localhost gRPC 3-node election, leader stop re-election, symmetric partition split-brain prevention, §5.4.1 stale-log rejection, vote durability across restart, 1-node election |
| `LogReplicationTest` | 3-node quorum replication, minority outage catch-up, no-quorum commit blocking, conflict truncation & fast rollback, duplicate `AppendEntries` safety, end-to-end `KvService` gRPC |
| `FailureSimulationTest` | Transparent client redirects & crash failover, full 3-node reboot durability, 5-node dual simultaneous failure, torn WAL tail recovery, uncommitted split-brain entry truncation |
| `VisualizerServerTest` | Static UI assets, live REST `PUT`/`GET`/`DELETE`, real SSE `event: state` stream, fault-injection HTTP endpoints |
| `RaftKvCliTest` | Peer spec parsing and end-to-end interactive REPL commands |

---

## Potential Extensions

- **Log Compaction & Snapshotting (`InstallSnapshot` RPC):** Bound WAL growth for long-running production clusters.
- **ReadIndex Linearizable Reads:** Confirm leadership quorum round-trip before serving reads without writing a log entry.
- **Dynamic Cluster Membership:** Joint-consensus configuration changes (add/remove nodes online).
