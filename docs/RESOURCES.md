# Atlas — study resources (in the order you'll need them)

## Week 1 — Go + storage basics
- A Tour of Go — https://go.dev/tour (do: Basics, Methods, Concurrency)
- Go by Example — https://gobyexample.com (Goroutines → Mutexes, Testing, Reading/Writing Files)
- Effective Go — https://go.dev/doc/effective_go
- *Designing Data-Intensive Applications* (Kleppmann), ch. 3 "Storage and Retrieval"
- LevelDB implementation notes — https://github.com/google/leveldb/blob/main/doc/impl.md
- Skiplists: William Pugh, "Skip Lists: A Probabilistic Alternative to Balanced Trees" (1990), first 4 pages

## Week 2 — SSTables, iterators, compaction
- LevelDB table format — https://github.com/google/leveldb/blob/main/doc/table_format.md
- mini-lsm (Rust, but read the design chapters) — https://skyzh.github.io/mini-lsm/
- *Database Internals* (Petrov), ch. 7 "Log-Structured Storage"
- RocksDB wiki: Leveled Compaction, Bloom Filter — https://github.com/facebook/rocksdb/wiki
- Go fuzzing tutorial — https://go.dev/doc/tutorial/fuzz
- Reference code: cockroachdb/pebble (`memtable.go`, `sstable/`, `compaction.go`) — https://github.com/cockroachdb/pebble

## Week 3 — Raft
- **Raft extended paper** — https://raft.github.io/raft.pdf (keep Figure 2 open while coding)
- Raft visualization — https://raft.github.io (and https://thesecretlivesofdata.com/raft/)
- Students' Guide to Raft — https://thesquareplanet.com/blog/students-guide-to-raft/
- Eli Bendersky, "Implementing Raft" series — https://eli.thegreenplace.net/2020/implementing-raft-part-0-introduction/
- MIT 6.5840 — https://pdos.csail.mit.edu/6.824/ (Raft lab spec + lecture videos on YouTube)
- DDIA ch. 5 (Replication) and ch. 9 (Consistency and Consensus)

## Week 4 — Service, testing, benchmarking
- MIT 6.5840 fault-tolerant KV lab spec (client dedup, linearizable reads)
- gRPC-Go quickstart — https://grpc.io/docs/languages/go/quickstart/
- Porcupine — https://github.com/anishathalye/porcupine (see the KV example)
- Jepsen analyses — https://jepsen.io/analyses (read 2: e.g. etcd and one other)
- HdrHistogram Go — https://github.com/HdrHistogram/hdrhistogram-go
- Go profiling — https://go.dev/blog/pprof

## Production Raft to read when stuck
- etcd-io/raft — https://github.com/etcd-io/raft
- hashicorp/raft — https://github.com/hashicorp/raft
