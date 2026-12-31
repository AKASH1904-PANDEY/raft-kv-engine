# Distributed Raft-Lite Key-Value Store & Fault-Tolerant Log Engine

[![CI](https://github.com/AKASH1904-PANDEY/raft-kv-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/AKASH1904-PANDEY/raft-kv-engine/actions/workflows/ci.yml)

A portfolio-grade, zero-cost, local-first distributed consensus engine and replicated key-value store built in **Java 17** with **gRPC**, **Protocol Buffers**, a **crash-safe `FileChannel` Write-Ahead Log (WAL)**, **log compaction & snapshots**, **Pre-Vote**, **`ReadIndex` linearizable reads**, **atomic `CAS`/`INCR`**, **Prometheus `/metrics`**, and a **real-time Server-Sent Events (SSE) Web Visualizer**.

![Raft-Lite Real-Time Web Visualizer](docs/visualizer-demo.png)

---

## Architecture Diagram

```mermaid
flowchart TB
    CLI["Interactive CLI (RaftKvCli)"] --> Client["RaftKvClient (gRPC + leaderHint Redirect + request_id)"]
    Browser["Single-Page Web Dashboard (HTML/CSS/JS)"] <-->|SSE 200ms + REST| Bridge["VisualizerServer (com.sun.net.httpserver)"]
    Prom["Prometheus / Curl"] -->|GET /metrics| Bridge
    Bridge --> Controller["ClusterController (Read-only Snapshots + Fault Controls)"]
    Controller --> Client

    Client -->|Put / Delete / Get / CAS / INCR| KvRpc["KvGrpcService"]
    Controller -.->|"Kill / Restart / Partition / Link Cut"| Runtime["NodeRuntime"]

    subgraph Node["Raft Node (per process or container)"]
        direction TB
        KvRpc --> RaftCore["RaftNode (Pre-Vote · ReadIndex · Group Commit)"]
        RaftRpc["RaftGrpcService (PreVote / RequestVote / AppendEntries / InstallSnapshot)"] --> RaftCore
        RaftCore -->|"fsync before reply"| Meta["MetadataStore (currentTerm, votedFor + CRC32)"]
        RaftCore -->|"batched fsync + compaction"| WAL["WriteAheadLog v2 (FileChannel + CRC32 + torn-tail recovery)"]
        RaftCore -->|"atomic snapshot"| Snap["SnapshotStore (snapshot.state + CRC32)"]
        RaftCore -->|"dedup + CAS/INCR"| KV["KvStateMachine (ConcurrentHashMap + LRU request_id)"]
        RaftCore -->|"immutable NodeSnapshot"| Controller
    end

    RaftCore <-->|"GrpcRaftTransport (Netty Channels, Optional TLS)"| Peers["Peer Raft Nodes"]
```

---

## Package Structure

| Package | Responsibility |
| --- | --- |
| `com.raftlite.proto` | Generated gRPC & Protobuf classes from [`src/main/proto/raft.proto`](src/main/proto/raft.proto) (`PreVote`, `RequestVote`, `AppendEntries`, `InstallSnapshot`, `Put`, `Delete`, `Get`, `CompareAndSwap`, `Increment`). |
| `com.raftlite.core` | Immutable domain models (`ClusterConfig`, `Command`, `LogEntry`, `NodeRole`, `NodeSnapshot`, `PersistentMetadata`, `ApplyResult`, `SnapshotData`), `RaftNode` consensus engine, and `NodeRuntime` crash/restart container. |
| `com.raftlite.wal` | Pure Java `FileChannel` append-only `WriteAheadLog` v2 (self-describing compaction header, CRC32 over length+payload, $O(1)$ truncation, torn-tail recovery), `MetadataStore`, and `SnapshotStore`. |
| `com.raftlite.kv` | Deterministic `KvStateMachine` backed by `ConcurrentHashMap` with bounded `request_id` deduplication, atomic `CAS`/`INCR`, and snapshot create/restore. |
| `com.raftlite.rpc` | `RaftTransport`, `GrpcRaftTransport` (optional TLS), `RaftGrpcService`, `KvGrpcService`, `RaftRpcServer` (optional TLS), and leader-redirecting `RaftKvClient`. |
| `com.raftlite.web` | Zero-dependency HTTP/SSE `VisualizerServer`, `ClusterController`, Prometheus `/metrics`, clickable pairwise link partitioning, animated leader RPC pulses, latency sparkline, and `ClusterVisualizerMain`. |
| `com.raftlite.cli` | Standalone `RaftNodeMain`, interactive `RaftKvCli` REPL, and `RaftBenchmarkMain` load generator. |

---

## Core Raft Safety & Production Features Implemented

1. **Monotonic `currentTerm` & Single Vote Per Term:** Persisted atomically to `metadata.state` (temp + `fsync` + atomic move + CRC32) before replying to RPCs.
2. **Pre-Vote Protocol (Raft Thesis §9.6):** Nodes run a non-disruptive `PreVote` round before incrementing `currentTerm`, preventing partitioned or restarted nodes from bumping terms while a healthy leader is active.
3. **Linearizable Reads via `ReadIndex` (Raft §8):** `GET` with `linearizable=true` performs a quorum heartbeat round-trip before serving, preventing partitioned former leaders from returning stale data.
4. **Exactly-Once Client Retries:** Bounded LRU `request_id` deduplication cache inside `KvStateMachine` (and persisted inside snapshots) guarantees retried `PUT`/`DELETE`/`CAS`/`INCR` requests apply at most once.
5. **Atomic Conditional Operations:** `CAS` (compare-and-swap) and `INCR` (signed 64-bit counter) replicated deterministically via Raft.
6. **Log Compaction & `InstallSnapshot` (Raft §7):** Auto-snapshots state machine and compacts WAL prefix atomically (`raft.wal` v2 header records `baseIndex`/`baseTerm`); lagging followers catch up via `InstallSnapshot`.
7. **Group-Commit WAL Batching:** Concurrent client proposals are coalesced into a single `wal.appendAll(...)` + single `fsync`.
8. **Optional gRPC TLS:** `GrpcRaftTransport` and `RaftRpcServer` support TLS cert/key configuration out of the box (plaintext by default for zero-setup local demos).
9. **Observability:** Real-time 200ms SSE dashboard with clickable pairwise link partitioning, animated RPC pulses, latency sparkline, and Prometheus `GET /metrics`.

---

## Local Benchmark Results (Windows NTFS, Strict `fsync` Per Batch)

Measured on a 3-node localhost gRPC cluster (`RaftBenchmarkMain --nodes 3 --writes 150 --concurrency 6`):

| Metric | Value |
| --- | --- |
| Cluster size | 3 nodes (quorum 2) |
| Committed writes | 150 / 150 (concurrency = 6) |
| Total duration | 6.10 s |
| Throughput | **24.6 committed writes/sec** |
| Latency (p50 / p95 / p99) | **206.49 ms / 478.97 ms / 504.42 ms** |
| Group commit | 150 batches for 155 entries (1.03 avg/batch) |
| Leader failover recovery | **238 ms** (`node-3 -> node-2`, full Pre-Vote + election + NOOP) |

Re-run anytime:
```powershell
if (-not $env:JAVA_HOME) { $env:JAVA_HOME = "C:\Program Files\Java\jdk-21" }
.\mvnw.cmd -q package -DskipTests -B
& "$env:JAVA_HOME\bin\java.exe" -cp "target\raft-kv-engine-1.0.0-SNAPSHOT.jar;target\lib\*" com.raftlite.cli.RaftBenchmarkMain --nodes 3 --writes 150 --concurrency 6
```

---

## Quickstart (Windows PowerShell)

```powershell
if (-not $env:JAVA_HOME) { $env:JAVA_HOME = "C:\Program Files\Java\jdk-21" }

# 1. Compile, generate gRPC/Protobuf stubs, and run all 44 tests
.\mvnw.cmd test -B

# 2. Launch 3-node cluster + live Web Visualizer (http://localhost:8080)
.\mvnw.cmd -q exec:java "-Dexec.args=--nodes 3 --base-port 50051 --web-port 8080"

# 3. Launch 5-node cluster (survives 2 simultaneous failures)
.\mvnw.cmd -q exec:java "-Dexec.args=--nodes 5 --base-port 50051 --web-port 8080 --data-dir data/demo5"
```

### Interactive CLI Client

```powershell
.\mvnw.cmd -q exec:java "-Dexec.mainClass=com.raftlite.cli.RaftKvCli" "-Dexec.args=--peers node-1=127.0.0.1:50051,node-2=127.0.0.1:50052,node-3=127.0.0.1:50053"
```

```text
raft-kv [node-1]> put user:1 alice
raft-kv [node-2]> get user:1
raft-kv [node-2]> incr visits 5
raft-kv [node-2]> cas lock - owner-A
raft-kv [node-2]> cas lock owner-A owner-B
raft-kv [node-2]> hint node-3
raft-kv [node-3]> del user:1
```

---

## Optional Docker Compose (3-Node & 5-Node)

```powershell
# 3-node cluster (ports 50051-50053)
docker compose up --build -d
docker stop raft-node-1
docker start raft-node-1
docker compose down -v

# 5-node cluster (ports 50051-50055)
docker compose -f docker-compose.5node.yml up --build -d
docker compose -f docker-compose.5node.yml down -v
```

---

## Test Suite Overview (44 Passing Tests)

| Test Class | What It Verifies |
| --- | --- |
| `CoreModelsTest` | Metadata monotonic term / single-vote invariants, Command/LogEntry validation, quorum math, snapshot immutability, Protobuf round-trips |
| `WalAndMetadataTest` | Atomic metadata persistence, CRC corruption detection, WAL v2 batching, $O(1)$ truncation, torn-tail recovery, mid-log corruption |
| `KvStateMachineTest` | Strict apply order, duplicate replay idempotency, index-gap rejection, snapshot immutability |
| `LeaderElectionTest` | Real gRPC 3-node election, leader stop re-election, split-brain partition heal, §5.4.1 stale-log rejection, persisted vote durability |
| `LogReplicationTest` | 3-node quorum replication, minority outage catch-up, no-quorum blocking, conflict truncation & fast rollback, end-to-end `KvService` |
| `FailureSimulationTest` | Client redirects & crash failover, full reboot durability, 5-node dual failures, torn WAL recovery, uncommitted split-brain truncation |
| `AdvancedRaftFeaturesTest` | Pre-Vote term protection, `ReadIndex` stale-leader rejection, `request_id` deduplication, `CAS`/`INCR`, auto-snapshot + `InstallSnapshot`, group commit, Prometheus `/metrics`, link partition/heal REST |
| `DeterministicSimulationTest` | Seeded in-memory fault-injecting simulation verifying Election Safety & State Machine Safety under packet drops and jitter |
| `LinearizabilityTest` | Mini-Jepsen concurrent `INCR` + `ReadIndex` real-time monotonic linearizability check across leader crash & restart |
| `VisualizerServerTest` | Static UI assets, live REST KV endpoints, SSE `event: state` stream, fault-injection endpoints |
| `RaftKvCliTest` | Peer spec parsing and end-to-end REPL command execution |
