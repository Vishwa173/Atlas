# Atlas

**A replicated, linearizable key-value store written in Go.**

Atlas runs as a cluster of 3 or 5 nodes that together behave like a single key-value
store. Each node persists data in its own LSM-tree storage engine, and the nodes agree
on the order of every write using the Raft consensus algorithm. Clients talk to the
cluster over gRPC.

> **Status:** under active development. See the [roadmap](#roadmap) for progress.

---

## Goals

- **Linearizable:** every operation appears to take effect at a single instant between
  its call and its return, as if there were only one copy of the data.
- **Fault tolerant:** a cluster of `2f + 1` nodes keeps serving through `f` crashed or
  partitioned nodes, and never loses an acknowledged write.
- **Durable:** each node survives `kill -9` and power loss through a checksummed
  write-ahead log and careful `fsync` ordering.
- **Exactly-once writes:** retried client requests are deduplicated, so a `Put` never
  applies twice.
- **Verified:** correctness is checked with model-based tests, crash tests, simulated
  network faults and linearizability checking with
  [Porcupine](https://github.com/anishathalye/porcupine).

## Architecture

```text
                 ┌──────────────────────── Node (leader) ────────────────────────┐
                 │                                                               │
  client ──gRPC──▶  KV service      Get / Put / Delete, client dedup table       │
                 │      │                                                        │
                 │      ▼                                                        │
                 │  Raft            election · log replication · commit ─────────┼──▶ followers
                 │      │                                                        │   (same stack)
                 │      ▼                                                        │
                 │  Apply loop      committed entries applied in log order       │
                 │      │                                                        │
                 │      ▼                                                        │
                 │  LSM engine      WAL · MemTable · SSTables · Bloom · compaction
                 └───────────────────────────────────────────────────────────────┘
```

A write flows through the system like this:

1. The client sends `Put(key, value, clientID, seq)` to the leader.
2. The leader appends the command to its Raft log, persists it, and replicates it to
   the followers in parallel.
3. Once a majority has persisted the entry, it is **committed**.
4. Every node applies committed entries, in log order, to its local LSM engine.
5. The leader replies to the client after applying the entry.

### Storage engine

| Component | Purpose |
| --- | --- |
| Write-ahead log | CRC-checked records; recovery truncates torn writes |
| MemTable | Skiplist of internal keys (`user key ‖ seq ‖ kind`), newest version first |
| SSTables | Immutable sorted files with data blocks, an index block and a footer |
| Bloom filters | Skip disk reads for keys that are definitely absent |
| Leveled compaction | L0 → L1 → L2…, 10× size ratio per level, tombstones dropped at the bottommost level |
| MANIFEST / CURRENT | Atomic record of which files are live; drives crash recovery |
| Merging iterators | Snapshot-consistent range scans across MemTables and every level |

### Consensus

| Feature | Notes |
| --- | --- |
| Leader election | Randomized timeouts, election restriction |
| Log replication | Consistency check plus fast backup (`XTerm` / `XIndex` / `XLen`) |
| Commitment | Current-term rule (Raft Figure 8) with a no-op entry on election |
| Persistence | Term, vote and entries in one checksummed append-only log, fsynced before replying |
| Reads | Through the log, and via ReadIndex |
| Log compaction | The LSM itself is the snapshot: it stores the applied index with each write, so after a sync the Raft log is cut and `raft.log` rewritten (temp file, fsync, rename) |
| InstallSnapshot | A follower behind the compacted log is sent the leader's DB as of one applied index, streamed in 1 MiB chunks from an LSM snapshot; it builds a fresh DB beside its own and swaps it in by directory rename, recovering a swap cut short by a crash |

## Project layout

```text
cmd/
  atlas-server/     node binary (-id, -peers, -dir)
  atlas-cli/        command-line client
internal/
  wal/              checksummed append-only log, shared by storage and raft
  storage/          LSM engine; knows nothing about Raft
  raft/             consensus; entries are opaque []byte
  kv/               glues Raft and storage into the KV service; Clerk client
  transport/        gRPC adapters for Raft RPCs and the client API
  node/             assembles one process: storage, Raft, KV server, gRPC
proto/              gRPC service definitions
bench/              benchmarks
deploy/             scripts to run a local cluster
```

`storage` and `raft` are independent packages (both build on `wal`), so each can be tested on its own.

## Getting started

**Requirements:** Go 1.27+, `protoc` with `protoc-gen-go` and `protoc-gen-go-grpc`.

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
deploy/cluster.sh restart 1          # it recovers from disk and catches up

deploy/cluster.sh kill-leader        # find the leader with `atlas-cli status` and SIGKILL it
deploy/cluster.sh status
deploy/cluster.sh stop               # or `clean` to also delete all state
```

`atlas-cli` finds the leader by itself and retries until `-timeout` (default 10 s). It exits
with status 1 when a key is not found.

## Testing strategy

- **Model-based tests:** random sequences of operations, flushes, compactions and
  reopens run against both the engine and a plain Go map; the results must match.
- **Crash tests:** a child process is killed with `SIGKILL` at random points; every
  synced write must survive and no batch may be half-applied.
- **Fuzzing:** WAL and SSTable decoders must reject corrupt input without panicking.
- **Simulated network:** Raft runs over an in-memory transport that drops, delays and
  reorders messages, partitions nodes, and crashes and restarts them.
- **Exactly-once:** clients append unique tokens to shared keys through lost
  requests, lost replies, partitions and crashes; every token must appear exactly once.
- **Linearizability:** concurrent clients' operations on shared keys are recorded
  (input, output, start and end time) while a nemesis splits the cluster (often
  stranding the leader in the minority), crashes nodes and drops messages. Porcupine
  then searches for a single order of operations consistent with every result. The
  checker was validated by planting bugs: serving reads from a deposed leader,
  acknowledging writes before they commit, and disabling deduplication are all caught.

Tests live next to the code they test (`go test ./...`).

## Benchmarks

Measured on one laptop on AC power (AMD Ryzen 7 7840HS, 16 threads, NVMe SSD with btrfs): 3
`atlas-server` processes on localhost, driven by `atlas-cli bench` with 16 concurrent
clients, 1000 keys and 100-byte values. Every write is fsynced to the Raft log on a
majority before it is acknowledged.

| Workload | Throughput | p50 | p99 |
| --- | --- | --- | --- |
| 100% reads (ReadIndex) | 36,800 ops/s | 0.39 ms | 1.0 ms |
| 90% reads, 10% writes | 9,700 ops/s | reads 1.4 ms, writes 2.3 ms | reads 4.4 ms, writes 5.5 ms |
| 100% writes | 6,250 ops/s | 2.5 ms | 4.4 ms |
| 100% writes, 64 clients | 23,900 ops/s | 2.5 ms | 6.1 ms |

| Comparison | Result |
| --- | --- |
| Reads: ReadIndex vs. through the log (100% reads) | 36,800 vs. 1,060 ops/s (**35×**); p50 0.39 ms vs. 12.6 ms |
| Writes: group commit vs. one fsync per entry (100% writes) | 6,250 vs. 830 ops/s (**7.5×**); p50 2.5 ms vs. 19.2 ms |
| Writes: send entries at once vs. on the 50 ms heartbeat | 930 vs. 320 ops/s; p50 15.9 ms vs. 49.9 ms |
| Leader `kill -9` under load (3 runs) | clients stall 232–430 ms (median 284 ms), 0 failed requests |
| Lookup of an absent key, 100K keys over several levels | 386 ns with Bloom filters vs. 5,344 ns without (**13.8×**) |
| Write amplification, 215 MiB of puts | 4.2 random, 2.2 sequential |

Writes were first limited by one fsync per log entry, made while holding the Raft lock:
profiling the leader with pprof showed 16 clients queued behind each ~1.1 ms fsync, and
the followers did the same for every AppendEntries. Now the leader appends in memory and
a flusher saves everything appended since its last sync at once, counting the leader
toward a majority only for saved entries; each follower has at most one batch in
flight (capped at 1 MiB, so a follower far behind catches up in a series of messages), so
it too saves all the entries that arrived meanwhile in one sync. More clients
mean bigger batches, so throughput grows with load while latency stays near one fsync.

Reproduce:

```bash
deploy/cluster.sh start
bin/atlas-cli bench -duration 10s -reads 0.9         # see bench -h for options
(sleep 3; deploy/cluster.sh kill-leader) & bin/atlas-cli bench -duration 10s
# to profile, start the cluster with ATLAS_PPROF=1: node N serves pprof on localhost:606N
go tool pprof 'http://localhost:6060/debug/pprof/mutex?seconds=10'
go test -run '^$' -bench DBGetAbsent ./internal/storage
```

## Roadmap

- [x] Write-ahead log with crash recovery
- [x] Skiplist MemTable, internal keys, atomic batches
- [x] SSTables, Bloom filters, flush, MANIFEST
- [x] Merging iterators and range scans
- [x] Leveled compaction
- [x] Raft leader election
- [x] Raft log replication and commitment
- [x] Raft persistence
- [x] KV service with client deduplication
- [x] gRPC transport and multi-process cluster
- [x] Linearizability checking under faults
- [x] ReadIndex reads
- [x] Benchmarks
- [x] Raft log compaction
- [x] `InstallSnapshot` for followers behind the compacted log

## References

- Diego Ongaro and John Ousterhout, [*In Search of an Understandable Consensus Algorithm*](https://raft.github.io/raft.pdf) (Raft, extended version)
- Martin Kleppmann, *Designing Data-Intensive Applications*
- Alex Petrov, *Database Internals*
- [LevelDB implementation notes](https://github.com/google/leveldb/blob/main/doc/impl.md)
- [MIT 6.5840 Distributed Systems](https://pdos.csail.mit.edu/6.824/)
