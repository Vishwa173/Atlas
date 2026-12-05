# Atlas

A replicated, linearizable key-value store in Go: an LSM-tree storage engine
replicated with Raft consensus, served over gRPC.

> Work in progress. See [docs/PLAN.md](docs/PLAN.md).

## Layout

```
cmd/atlas-server   node binary
cmd/atlas-cli      client + load generator
internal/storage   LSM engine (WAL, MemTable, SSTables, Bloom, compaction)
internal/raft      Raft consensus
internal/kv        KV service on top of Raft + storage
proto/             gRPC definitions
test/              linearizability + crash tests
bench/             benchmarks
deploy/            cluster scripts
```

## Build

```
make build   # binaries in bin/
make race    # tests with the race detector
```
