# VertexKV

![VertexKV Dashboard](docs/images/dashboard_preview.png)

A high-performance distributed Key-Value store built in C++ with LSM-Tree internals, Raft consensus, and gRPC networking.

## Features

- **LSM-Tree Storage Engine**: MemTable → WAL → SSTable architecture optimized for write-heavy workloads
- **Bloom Filters**: Probabilistic membership testing to reduce unnecessary disk reads
- **Leveled Compaction**: Background merging with tombstone cleanup and duplicate removal
- **Raft Consensus**: Fault-tolerant leader election and log replication across cluster nodes
- **gRPC API**: Client-facing KV operations with streaming range scans
- **Web Dashboard**: Real-time visualization of cluster status, Raft elections, and performance metrics

## Architecture

```mermaid
graph TD
    Client[Client] -->|gRPC| Leader[Leader Node]
    
    subgraph Cluster
        Leader <-->|Raft RPC| Follower1[Follower Node]
        Leader <-->|Raft RPC| Follower2[Follower Node]
    end

    subgraph "Node Architecture"
        API[KVService] --> Raft[Raft Consensus]
        API --> Storage[Storage Engine]
        
        Storage --> MemTable["MemTable\n(In-Memory)"]
        Storage --> WAL["Write-Ahead Log\n(Disk)"]
        MemTable -->|Flush| L0[Level 0 SSTables]
        L0 -->|Compaction| L1[Level N SSTables]
        
        Raft --> Log["Raft Log\n(Replicated)"]
    end
```

## Dashboard & Visualization

The project includes a comprehensive web dashboard to visualize the internal state of the cluster.

**To run:** `cd dashboard && python3 server.py` → Open http://localhost:8006

### Test Scenarios

The dashboard features interactive scenarios to validate system behavior:

| Scenario | Description |
|----------|-------------|
| **📝 Basic CRUD** | Verifies fundamental operations: PUT a value, GET it back, then DELETE it. |
| **⚡ Batch Write** | Tests throughput by dispatching 100 parallel write requests to the cluster. |
| **🔄 Consistency** | "Read-your-writes" verification. Writes a value and immediately reads it back to ensure linearizability. |
| **🎲 Random Load** | Simulates realistic traffic with a mixed workload (60% writes, 40% reads) to test stability. |
| **💥 Leader Failover** | Chaos engineering test. Forcefully stops the current leader node to demonstrate Raft fault tolerance. Watch as surviving nodes detect failure, hold an election, and pick a new leader. |

## Quick Start

### Prerequisites

- CMake 3.16+
- C++17 compiler (GCC 9+ or Clang 10+)
- gRPC and Protobuf libraries
- Docker (optional, for cluster deployment)

### Building & Running

**Docker (Recommended for Cluster):**

```bash
# Build and start the 3-node cluster
docker-compose up --build --remove-orphans

# The dashboard will be available at http://localhost:8006
# Start the dashboard server:
cd dashboard && pip install -r requirements.txt && python3 server.py
```

**Manual Build:**

```bash
git clone https://github.com/yourusername/vertex-kv.git
cd vertex-kv

# Build
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel

# Run tests
cd build && ctest --output-on-failure
```

## Configuration

All configuration is done via environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `VERTEX_NODE_ID` | `1` | Unique node identifier |
| `VERTEX_LISTEN_ADDR` | `0.0.0.0:7070` | gRPC server address |
| `VERTEX_PEERS` | `` | Comma-separated peer addresses |
| `VERTEX_HEARTBEAT_MS` | `50` | Leader heartbeat interval |
| `VERTEX_LOG_LEVEL` | `INFO` | Logging verbosity |

## Testing Strategy

The project verifies correctness at two levels:

### 1. Dashboard Tests (System Level)
Visualized in the web UI -> Open http://localhost:8006
- **Result**: Validates end-to-end behavior, clustering, and Raft consensus.
- **Scenarios**: Basic CRUD, Batch Write, Consistency, Leader Failover.

### 2. Unit Tests (Component Level)
Run in terminal -> `cd build && ctest`
- **Result**: Validates internal data structures and logic in isolation.
- **Coverage**:

| Component | Test File | Scenarios Covered |
|-----------|-----------|-------------------|
| **Bloom Filter** | `test_bloom_filter` | False positive rate, serialization, existence checks. |
| **MemTable** | `test_memtable` | Put/Get, tombstones for deletes, sorting order. |
| **WAL** | `test_wal` | Log writing, crash recovery, checksum validation. |
| **Raft Log** | `test_raft_log` | Appending entries, truncation, conflict resolution. |
| **Storage** | `test_storage_engine` | Integration of MemTable+WAL+SSTables. |

## API Reference

### Protobuf Service definition

```protobuf
service KVService {
  rpc Put(PutRequest) returns (PutResponse);
  rpc Get(GetRequest) returns (GetResponse);
  rpc Delete(DeleteRequest) returns (DeleteResponse);
  rpc Scan(ScanRequest) returns (stream KeyValue);
}
```

## Performance

Benchmarks on a 4-core environment:

| Operation | Throughput | Avg Latency | P99 Latency |
|-----------|------------|-------------|-------------|
| **Write** | **206,825 ops/s** | 19.05 μs | 156.58 μs |
| **Read** | **715,877 ops/s** | 5.46 μs | 55.29 μs |