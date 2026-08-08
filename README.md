# BeckDB - Distributed Log Structured KV store

BeckDB is a bitcask-inspired key-value database that aims to provide low latency, high throughput reads and writes through an in-memory index and an append-only log. I built this to go deeper into log-structured storage engines and distributed consensus algorithms. It runs as an embedded Go store, a Redis-compatible standalone server, or a replicated cluster using Raft for multi-node durability and failover. I hope you find this tool useful.

## Usage

Using the embedded version of BeckDB is simple and straightforward as shown below

```go
// configuration with 64mb max file size.
// you can disable `syncOnWrite` for better write performance at the expense of strong durability
db, err := beck.Open(&beck.Config{
    DataDir: "./data",
    MaxFileSize: 64 * 1024 * 1024,
    SyncOnWrite: true,
})
if err != nil {
    log.Fatal(err)
}
defer db.Close()

// put and get operations
err := db.Put("key", []byte("value"))
val, err := db.Get("key")

// delete operation
err := db.Delete("key")
```

## Distributed Server

BeckDB can run as a replicated cluster using Raft consensus. Each node exposes gRPC, cluster-management HTTP, and internal Raft transport on a single port.

```bash
# bootstrap the first node (only once, for a brand-new cluster)
go run cmd/server/main.go \
  -node-id=node1 \
  -addr=127.0.0.1:8001 \
  -data-dir=./data/node1 \
  -bootstrap

# join additional nodes to the existing cluster
go run cmd/server/main.go \
  -node-id=node2 \
  -addr=127.0.0.1:8002 \
  -data-dir=./data/node2 \
  -join=127.0.0.1:8001

go run cmd/server/main.go \
  -node-id=node3 \
  -addr=127.0.0.1:8003 \
  -data-dir=./data/node3 \
  -join=127.0.0.1:8001
```

Flags:

- `-node-id` — unique node identifier (required)
- `-addr` — listen address for gRPC, HTTP, and Raft, `host:port` (required)
- `-data-dir` — data directory (required)
- `-bootstrap` — bootstrap a new cluster (first node only)
- `-join` — address of any existing cluster node to join
- `-log-level` — debug|info|warn|error (default: info)

### Cluster Sizing

Raft needs a quorum (a strict majority of nodes) to elect a leader and commit writes. For `n` nodes, quorum is `n/2 + 1` and fault tolerance is `(n-1)/2`.

| Nodes | Quorum | Tolerates |
| ----- | ------ | --------- |
| 3     | 2      | 1 down    |
| 5     | 3      | 2 down    |
| 7     | 4      | 3 down    |

Using an odd number of nodes is advised since an even number of nodes has the same fault tolerance as its predecessor even number due to Raft quorum's behavior.

### Cluster Management API

- `POST /cluster/join` — body `{"id": "node2", "addr": "127.0.0.1:8002"}`. Can be sent to any node; non-leader nodes proxy the request to the leader automatically.
- `GET /cluster/status` — returns Raft stats for the node (state, term, applied index, etc).

### gRPC API

- `Set(key, value)`
- `Get(key, level)` — `level` controls read consistency. `CONSISTENCY_LEVEL_LEADER` forces the read through the leader; any other value (including the zero-value default) is served from the local node's store, which may be lagging behind the leader.
- `Delete(key)`
- `GetServers()` — returns current cluster membership and leader

### Connecting a Client

Clients dial the cluster using the custom `beckdb://` gRPC resolver, which handles leader discovery and read load balancing automatically:

```go
conn, err := grpc.NewClient("beckdb:///127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003",
    grpc.WithTransportCredentials(insecure.NewCredentials()),
)
client := beckpb.NewBeckDBClient(conn)

// writes always go to the leader
client.Set(ctx, &beckpb.SetRequest{Key: "key", Value: []byte("value")})

// reads default to round-robin across followers, falling back to the leader on a single-node cluster
client.Get(ctx, &beckpb.GetRequest{Key: "key"})

// force a strongly consistent read from the leader
client.Get(ctx, &beckpb.GetRequest{Key: "key", Level: beckpb.ConsistencyLevel_CONSISTENCY_LEVEL_LEADER})
```

## Redis-Compatible Server

BeckDB also includes a Redis-compatible server that supports basic Redis commands. This mode is local and single-node only; it talks directly to the embedded store on the node it's running on and is not cluster-aware.

```bash
# start the server with a data directory
go run cmd/redis/main.go -dir ./data

# optional flags:
-addr="127.0.0.1:6379"   # Server address
-sync                    # Enable sync on write (high durability)
-read-only               # Run in read-only mode
```

Currently supported Redis commands:

- PING
- SET key value
- GET key
- DEL key
- HSET hash field value
- HGET hash field
  Connect using any Redis client (CLI or library):

```bash
redis-cli -p 6379
```

## Testing

Run the test suite by:

```bash
# run test
make test

# run benchmark test
make bench-memory

# run benchmark on server version
make bench-server
```

## Performance

Based on benchmarks run on an Intel machine with **1.60GHz CPU** and **4 CPU Cores**, averaged over five runs for the embedded version of BeckDB:

| Operation               | Throughput           | Latency (avg) |
| ----------------------- | -------------------- | ------------- |
| **Write (Put)**         | **~200,000 ops/sec** | 5 μs          |
| **Read (Get)**          | **~175,000 ops/sec** | 6 μs          |
| **Mixed (Put+Get)**     | **~95,000 ops/sec**  | 11 μs         |
| **Database Open/Close** | **~90 ops/sec**      | 12 ms         |

The following benchmarks were run against the **Redis-compatible server** on a 1.60GHz CPU, using `redis-benchmark` with 50 parallel clients and a 256-byte payload.

| Operation               | Throughput (Server) | Latency (p99.9) |
| ----------------------- | ------------------- | --------------- |
| **Write (`SET`)**       | **~29,000 ops/sec** | ~4 ms           |
| **Read (`GET`)**        | **~27,000 ops/sec** | ~9 ms           |
| **Mixed (`SET`+`GET`)** | **~20,000 ops/sec** | ~12 ms          |

**Note on Performance:** The benchmarks for the networked servers highlight cases where the database operates in a different process as the client application. The raw, embedded version of BeckDB, which eliminates network and protocol overhead, achieves significantly higher performance (~200k ops/sec). Distributed server benchmarks (replicated throughput/latency, leader failover time) are not yet available and are tracked below.

## Considerations

- The data and hints file are all kept in the data directory with extensions, `xx.data` and `xx.hint` respectively
- Keys are stored as strings with values being stored as byte slice to allow for any value type.
- The single-writer model is used here to avoid corruption of database
- For better write performance, you can turn off `syncOnWrite` to allow background file persistence to disk. The default interval is 1 second
- The Redis server implementation uses the Redis Serialization Protocol (RESP) for client-server communication
- Internally, Redis hash command hashes are prefixed with "hash:" to separate it from regular keys. Due to that, the hash records are only one level deep
- In distributed mode, each node keeps its Raft log, snapshots, and stable store under `<data-dir>/raft`, separate from the regular `.data`/`.hint` files under `<data-dir>/store`
- In distributed mode, gRPC, HTTP, and Raft traffic are all multiplexed over a single TCP port per node, so only one port needs to be opened and managed

## Architecture

The architecture for the storage layer of BeckDB is available [here](./architecture.png).

## TODO

- [x] Implement stale file compaction
- [x] Add database server (redis compatible)
- [x] Add database server (gRPC)
- [x] Add replication via Raft
- [ ] Fix gRPC client polling with configurable defaults
- [ ] Add benchmarks for distributed server
- [ ] Add range scans with Red-Black Tree

## References

- [Bitcask Paper](https://riak.com/assets/bitcask-intro.pdf) — the storage engine BeckDB is based on
- [Raft Paper](https://raft.github.io/raft.pdf) — the consensus algorithm powering replication
- [gRPC Load Balancing](https://grpc.io/blog/grpc-load-balancing/) — client-side loadbalancing and its pros
- [Background compaction and removal of stale entries](https://topic.alibabacloud.com/a/implementation-of-the-bitcask-storage-model-merge-and-hint-files_8_8_31516931.html)
- [Redis Protocol Specification](https://redis.io/docs/reference/protocol-spec/)
