// Package storage is Atlas's LSM-tree engine: WAL, skiplist MemTable,
// SSTables with Bloom filters, merging iterators and compaction.
// It must not import raft or kv.
package storage
