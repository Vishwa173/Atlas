# Atlas

**A replicated, linearizable key-value store written in Go.**

Atlas runs as a cluster of 3 or 5 nodes that together behave like a single key-value
store. Each node persists data in its own LSM-tree storage engine, and the nodes agree on
the order of every write using the Raft consensus algorithm. Clients talk to the cluster
over gRPC.

The storage engine, the consensus layer and the replicated service are implemented in
this repository; the only external dependencies are gRPC and protobuf.

## Contents

- [Guarantees](#guarantees)
- [Architecture](#architecture)
- [Getting started](#getting-started)
- [Testing](#testing)
- [Performance](#performance)
- [Design decisions](#design-decisions)
- [Project layout](#project-layout)
- [References](#references)

## Guarantees

- **Linearizable:** every operation appears to take effect at a single instant between
  its call and its return, as if there were only one copy of the data.
- **Fault tolerant:** a cluster of `2f + 1` nodes keeps serving through `f` crashed or
  partitioned nodes, and never loses an acknowledged write.
- **Durable:** each node survives `kill -9` and power loss through checksummed logs and
  careful `fsync` ordering.
- **Exactly-once writes:** retried client requests are deduplicated, so a write never
  applies twice.

## Architecture

```text
                 ┌───────────────────────── Node (leader) ──────────────────────────┐
                 │                                                                  │
  client ──gRPC──▶  KV service      Get / Put / Append / Delete, dedup table        │
                 │      │                                                           │
                 │      ▼                                                           │
                 │  Raft            election · replication · commit · snapshots ────┼──▶ followers
                 │      │                                                           │   (same stack)
                 │      ▼                                                           │
                 │  Apply loop      committed entries applied in log order          │
                 │      │                                                           │
                 │      ▼                                                           │
                 │  LSM engine      WAL · MemTable · SSTables · Bloom · compaction  │
                 └──────────────────────────────────────────────────────────────────┘
```

### Writes

1. The client sends `Put(key, value, clientID, seq)` to the leader.
2. The leader appends the command to its Raft log and replicates it to the followers.
3. Once a majority has persisted the entry, it is **committed**.
4. Every node applies committed entries, in log order, to its local LSM engine.
5. The leader replies to the client after applying the entry.

### Reads

Reads use ReadIndex: the leader records its commit index, confirms with one round of
heartbeats that it is still the leader, waits until it has applied up to that index,
and reads its local LSM engine. A read needs no log entry and no `fsync`.

### Lagging followers

A follower that falls behind receives the entries it is missing in batches of up to
1 MiB. If the leader has already compacted those entries away, it streams a snapshot of
its database instead (`InstallSnapshot`), and the follower continues from there.

### Durability

Each node keeps two logs. Raft's log (`raft.log`) is fsynced and is the source of
truth. The LSM engine's own write-ahead log is not synced per write, since anything it
loses in a crash is replayed from Raft's log. The LSM stores the index of the last
applied entry in the same atomic batch as each write, so a restarted node resumes
exactly where it stopped.

### Storage engine

| Component | Description |
| --- | --- |
| Write-ahead log | CRC-checked records; recovery truncates torn writes |
| MemTable | Skiplist of internal keys (`user key ‖ seq ‖ kind`), newest version first |
| SSTables | Immutable sorted files with data blocks, an index block and a footer |
| Bloom filters | Skip disk reads for keys that are definitely absent |
| Leveled compaction | L0 → L1 → L2…, 10× size ratio per level, tombstones dropped at the bottommost level |
| MANIFEST / CURRENT | Atomic record of which files are live; drives crash recovery |
| Iterators and snapshots | MVCC snapshots and consistent range scans across MemTables and every level |

### Consensus

| Feature | Description |
| --- | --- |
| Leader election | Randomized timeouts and the election restriction |
| Log replication | Consistency check with fast backup (`XTerm` / `XIndex` / `XLen`) |
| Commitment | Current-term rule (Raft Figure 8), with a no-op entry on election |
| Persistence | Term, vote and entries in one checksummed append-only log |
| Group commit | One `fsync` covers every entry appended since the last; one batch in flight per follower |
| Reads | ReadIndex by default; through the log for comparison |
| Log compaction | After the LSM is synced through the applied index, the Raft log is cut and `raft.log` is rewritten atomically |
| InstallSnapshot | The leader streams its database in 1 MiB chunks; the follower builds a fresh database beside its own and swaps it in by directory rename, recovering a swap interrupted by a crash |

## Getting started

**Requirements:** Go 1.27+. Regenerating the gRPC code also needs `protoc` with
`protoc-gen-go` and `protoc-gen-go-grpc`.

```bash
git clone https://github.com/Vishwa173/Atlas.git
cd Atlas

make build    # binaries in bin/
make test     # unit tests
make race     # tests with the race detector
make lint     # go vet + staticcheck
make proto    # regenerate gRPC code
```

### Running a local cluster

`deploy/cluster.sh` runs 3 nodes as separate processes on ports 7001–7003, with state in
`data/nodeN`:

```bash
deploy/cluster.sh start              # build and start all 3 nodes
bin/atlas-cli put hello world
bin/atlas-cli append hello '!'
bin/atlas-cli get hello              # world!

deploy/cluster.sh kill 1             # SIGKILL a node; the others elect a new leader if needed
bin/atlas-cli get hello              # still served
deploy/cluster.sh restart 1          # the node recovers from disk and catches up

deploy/cluster.sh kill-leader        # SIGKILL the current leader
deploy/cluster.sh status
deploy/cluster.sh stop               # or `clean` to also delete all state
```

`atlas-cli` locates the leader and retries until `-timeout` (default 10 s). It exits with
status 1 when a key is not found.

### Configuration

Server flags are passed to every node through `ATLAS_SERVER_FLAGS`, for example
`ATLAS_SERVER_FLAGS='-compact-entries 5000' deploy/cluster.sh start`.

| Flag | Default | Description |
| --- | --- | --- |
| `-compact-entries` | `10000` | Compact the Raft log after this many applied entries; `0` disables compaction |
| `-request-timeout` | `1s` | How long a client request may wait to commit |
| `-log-reads` | `false` | Serve reads through the Raft log instead of ReadIndex |
| `-pprof` | off | Serve `net/http/pprof` on this address; `ATLAS_PPROF=1` sets it for each node |

## Testing

- **Model-based tests:** random sequences of writes, flushes, compactions, snapshots,
  range scans and reopens run against both the engine and an in-memory model; the
  results must match.
- **Crash tests:** a child process is killed with `SIGKILL` at random points; every
  synced write must survive and no batch may be half-applied. Further tests inject a
  failure at every byte offset of a write.
- **Fuzzing:** every on-disk decoder (WAL records, write batches, MANIFEST edits,
  SSTables and their blocks, the Raft log) must reject corrupt input without panicking.
- **Simulated network:** Raft runs over an in-memory transport that drops, delays and
  reorders messages, partitions nodes, and crashes and restarts them, including the
  Raft paper's Figure 8 scenario over hundreds of rounds.
- **Exactly-once:** clients append unique tokens to shared keys through lost requests,
  lost replies, partitions and crashes; every token must appear exactly once.
- **Linearizability:** concurrent client operations are recorded while a nemesis
  partitions the cluster (often isolating the leader in the minority), crashes nodes
  and drops messages. [Porcupine](https://github.com/anishathalye/porcupine) then
  checks that a single order of operations explains every result. Planted bugs
  (stale reads from a deposed leader, acknowledging writes before they commit,
  disabled deduplication) are all detected.
- **Snapshots:** a follower isolated while the others compact their logs must catch up
  through a multi-chunk snapshot, both in process and over gRPC; writes stay
  exactly-once with snapshots installed under crashes and message loss, and an
  interrupted snapshot swap is recovered on restart.
- **Mutation checks:** each safety rule was deliberately broken to confirm that a test
  fails.

The full suite passes 100 consecutive runs under the race detector
(`go test -race -short ./...`).

## Performance

Measured on one laptop (AMD Ryzen 7 7840HS, 16 threads, NVMe SSD, btrfs, on AC power):
3 `atlas-server` processes on localhost, driven by `atlas-cli bench` with 16 concurrent
clients, 1,000 keys and 100-byte values. Every write is fsynced on a majority before it
is acknowledged.

| Workload | Throughput | p50 | p99 |
| --- | --- | --- | --- |
| 100% reads | 36,800 ops/s | 0.39 ms | 1.0 ms |
| 90% reads, 10% writes | 9,700 ops/s | reads 1.4 ms, writes 2.3 ms | reads 4.4 ms, writes 5.5 ms |
| 100% writes | 6,250 ops/s | 2.5 ms | 4.4 ms |
| 100% writes, 64 clients | 23,900 ops/s | 2.5 ms | 6.1 ms |

| Comparison | Result |
| --- | --- |
| Reads: ReadIndex vs. through the log | 36,800 vs. 1,060 ops/s (**35×**); p50 0.39 ms vs. 12.6 ms |
| Writes: group commit vs. one `fsync` per entry | 6,250 vs. 830 ops/s (**7.5×**); p50 2.5 ms vs. 19.2 ms |
| Leader `kill -9` under load (3 runs) | clients stall 232–430 ms (median 284 ms), 0 failed requests |
| Absent-key lookup, 100K keys across several levels | 386 ns with Bloom filters vs. 5,344 ns without (**13.8×**) |
| Write amplification, 215 MiB of puts | 4.2 random, 2.2 sequential |

Write throughput was originally bound by one `fsync` per log entry taken under the Raft
lock: profiling showed clients queued behind each ~1.1 ms sync on the leader and on
every follower. With group commit, the leader appends in memory while a background
flusher syncs everything appended since its last sync, and each follower keeps at most
one batch in flight, so it too syncs all entries that arrived meanwhile at once.
Throughput therefore grows with load while latency stays close to a single `fsync`.

To reproduce:

```bash
deploy/cluster.sh start
bin/atlas-cli bench -duration 10s -reads 0.9      # see `atlas-cli bench -h`
(sleep 3; deploy/cluster.sh kill-leader) & bin/atlas-cli bench -duration 10s
go test -run '^$' -bench DBGetAbsent ./internal/storage

# profiling: start the cluster with ATLAS_PPROF=1 (node N serves pprof on localhost:606N)
go tool pprof 'http://localhost:6060/debug/pprof/mutex?seconds=10'
```

## Design decisions

| Decision | Rationale |
| --- | --- |
| The LSM serves as the Raft snapshot | It stores the applied index and the dedup table atomically with each write, so taking a snapshot is a sync rather than a copy |
| Group commit with one batch in flight per follower | One `fsync` covers all entries that arrived meanwhile: 7.5× the write throughput at the same latency |
| ReadIndex rather than leases | Leases depend on bounded clock drift; ReadIndex costs one heartbeat round and does not |
| Snapshots carry key-value pairs, not SST files | The pairs are the minimal state, and the follower's LSM lays them out independently |
| Crash-stop on a failed `fsync` | Continuing could break a promise already made (a vote, an acknowledged entry); a restart recovers from the last valid record |
| `storage` and `raft` are independent | Each is tested in isolation; the `kv` package is the only place they meet |

## Project layout

```text
cmd/
  atlas-server/     node binary
  atlas-cli/        command-line client: get, put, append, delete, status, bench
internal/
  wal/              checksummed append-only log, shared by storage and raft
  storage/          LSM storage engine
  raft/             Raft consensus; log entries are opaque bytes
  kv/               replicated key-value service and its client (Clerk)
  transport/        gRPC adapters for Raft RPCs and the client API
  node/             assembles one process: storage, Raft, KV service, gRPC
proto/              gRPC service definitions and generated code
deploy/             local cluster script
```

## References

- Diego Ongaro and John Ousterhout, [*In Search of an Understandable Consensus Algorithm*](https://raft.github.io/raft.pdf) (extended version)
- Diego Ongaro, [*Consensus: Bridging Theory and Practice*](https://github.com/ongardie/dissertation) (PhD thesis)
- Martin Kleppmann, *Designing Data-Intensive Applications*
- Alex Petrov, *Database Internals*
- [LevelDB implementation notes](https://github.com/google/leveldb/blob/main/doc/impl.md)
- [Porcupine: a fast linearizability checker](https://github.com/anishathalye/porcupine)
- [MIT 6.5840 Distributed Systems](https://pdos.csail.mit.edu/6.824/)
