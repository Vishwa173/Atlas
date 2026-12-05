# Atlas — 27-day plan (Dec 5 → Dec 31, 2026)

The original guide budgets 12 weeks. This plan fits the same project into about 4 weeks
by cutting optimizations but keeping everything a reviewer or interviewer will actually
probe: a crash-safe LSM engine with leveled compaction, a correct Raft, linearizable
reads (log + ReadIndex), a 3-node cluster, and a linearizability check.

**Expect 6–8 focused hours a day.** There is one buffer day (Dec 25).

## Cut from v1 (add back in January)

| Cut | Why it's safe to cut |
|---|---|
| Prefix compression + restart points in SSTables | Space/read optimization; correctness doesn't depend on it |
| LRU block cache | Read-speed optimization only |
| Lock-free skiplist | `sync.RWMutex` is correct and fast enough |
| Lease reads | Relies on bounded clock drift; ReadIndex covers the same interview question |
| Cluster membership changes | Already a stretch goal in the guide |
| Turning off the LSM's own WAL | Optimization; the Raft log already provides durability |
| Podman cluster + `tc netem` | A shell script runs 3 local processes; faults are simulated in-process |

## Stretch (Dec 30–31, only if Raft + KV are solid by Dec 28)

| Item | Note |
|---|---|
| Raft snapshots, `InstallSnapshot`, LSM checkpoints | If not done, it's the first January task |
| Group commit | Only if there's time during the Dec 30 profiling day |

## In scope

- WAL with checksums, torn-write recovery, correct `fsync` (file **and** directory)
- Skiplist MemTable, internal keys, sequence numbers, tombstones, atomic batches
- SSTables + Bloom filters, flush, MANIFEST/CURRENT, recovery on restart
- Merging iterator + range scans
- **Multi-level leveled compaction** (L0 → L1 → L2…, 10× size targets, scores, bottommost-level tombstone rule)
- **Fuzz tests** for the WAL and SSTable decoders
- Raft: election, replication, Figure-8 commit rule, fast backup, persistence
- KV service with client dedup (exactly-once Puts)
- Reads through the log **and ReadIndex**, with a latency comparison
- Simulated-network Raft tests (drop / delay / partition / crash)
- **Porcupine linearizability check** (your strongest resume line)
- gRPC, 3-process cluster, benchmarks, README with numbers

## If you fall behind, drop in this order

1. Snapshots
2. ReadIndex
3. Extra compaction levels (fall back to L0 → L1 only)

## Day-by-day

### Week 1 — Storage engine core (Dec 5–11)

| Date | Build | Read | Done when |
|---|---|---|---|
| Dec 5 (Sat) | Setup ✅. Go refresher: Tour of Go (concurrency, slices, `encoding/binary`) | Tour of Go, Go by Example | you can write table-driven tests |
| Dec 6 (Sun) | WAL: record encode, `Append`, `ReplayWAL` with truncation | DDIA ch. 3 (first half) | torn-write test passes (100 records + half a 101st) |
| Dec 7 (Mon) | Map-backed KV on top of the WAL; reopen = replay | — | kill-and-reopen test passes |
| Dec 8 (Tue) | Internal keys, `compareInternal`, batch encoding | LevelDB `impl.md` | unit tests for ordering |
| Dec 9 (Wed) | Skiplist MemTable: `Insert`, `Get` at snapshot seq | skiplist section of guide | model test vs. Go `map` passes |
| Dec 10 (Thu) | DB: `Put/Delete/Get/Write(batch)`, MemTable freeze + new WAL | — | model test with tombstones passes |
| Dec 11 (Fri) | Bloom filter + measure false-positive rate | DDIA ch. 3 (rest) | measured FP rate written down |

### Week 2 — Disk + compaction (Dec 12–18)

| Date | Build | Read | Done when |
|---|---|---|---|
| Dec 12 (Sat) | SSTable writer (blocks, index, filter, footer) | LevelDB `table_format.md` | file written, sizes sane |
| Dec 13 (Sun) | SSTable reader + `Get` | mini-lsm week 1 | round-trip test passes |
| Dec 14 (Mon) | Background flush, MANIFEST + CURRENT (tmp → fsync → rename → fsync dir) | guide §3.9 | data survives restart via SSTs |
| Dec 15 (Tue) | Merging iterator + DB iterator (snapshots, tombstones) | guide §3.7 | scans correct across mem + disk |
| Dec 16 (Wed) | Compaction L0 → L1: merge overlapping files, drop dead versions, split outputs at ~2 MB, delete old files after readers release them | mini-lsm week 2, RocksDB wiki: Leveled Compaction | random long test stays bounded in size |
| Dec 17 (Thu) | Crash test in a child process with `kill -9`; fuzz WAL + SSTable block decoders (`go test -fuzz`, ~1 h) | Go fuzzing tutorial | every synced write survives; fuzzers run 5 min clean |
| Dec 18 (Fri) | Multi-level: L1 → L2…, 10× size targets, scores, per-level compaction pointer, tombstone dropped only at bottommost level; measure write amplification; `go test -race` | guide §3.8 | random long test bounded; write-amp number recorded |

### Week 3 — Raft (Dec 19–25)

Read the Raft paper (extended version) **once fully before Dec 19**, e.g. in the evenings of week 2.

| Date | Build | Read | Done when |
|---|---|---|---|
| Dec 19 (Sat) | Raft struct, ticker, `RequestVote`, in-memory transport with faults | Raft §5.1–5.2, Students' Guide | initial election test passes |
| Dec 20 (Sun) | Re-election, no leader without majority | Eli Bendersky part 1 | election tests pass 200× with `-race` |
| Dec 21 (Mon) | `AppendEntries`, replicators, commit (Figure 8 rule), no-op entry | Raft §5.3–5.4 | basic agreement test passes |
| Dec 22 (Tue) | Fast backup (XTerm/XIndex/XLen), applier with `sync.Cond` | Eli Bendersky part 2 | follower-failure + rejoin tests pass |
| Dec 23 (Wed) | Persistence: term/vote file, log file reusing WAL format | guide §4.7 | crash/restart tests pass |
| Dec 24 (Thu) | Figure 8 (unreliable) test | — | passes 200× |
| Dec 25 (Fri) | **Buffer day** (or rest) | — | — |

### Week 4 — Service, cluster, proof, polish (Dec 26–31)

| Date | Build | Read | Done when |
|---|---|---|---|
| Dec 26 (Sat) | KV service: commands, apply loop, waiters, dedup table, `appliedIndex` in LSM | guide §5, MIT 6.5840 lab 4 spec | KV tests pass with simulated crashes |
| Dec 27 (Sun) | gRPC transport + server + CLI; `deploy/cluster.sh` starts 3 processes | gRPC-Go quickstart | 3 real processes serve traffic |
| Dec 28 (Mon) | Porcupine linearizability tests under partitions + crashes | Porcupine README | linearizable under chaos |
| Dec 29 (Tue) | ReadIndex reads (morning); `atlas-cli bench`: throughput, p50/p99, failover time, Bloom on/off, log reads vs. ReadIndex | guide §5.3 | numbers recorded |
| Dec 30 (Wed) | pprof one hot path; fix anything flaky. *Stretch:* snapshots — log trimming with `log[0]` sentinel + index helpers | Raft §7 | tests green 100× |
| Dec 31 (Thu) | README: architecture diagram, how to run, test strategy, numbers. *Stretch:* `InstallSnapshot` + LSM checkpoint (hard-link SSTs) | — | repo is shareable |

## Daily rhythm

1. Read the "Read" column first (≤ 1.5 h).
2. Write the test **before** the code where you can.
3. Commit at least once a day with a clear message; push to GitHub.
4. End the day by writing 3 lines in `docs/LOG.md`: what works, what broke, what's next.
