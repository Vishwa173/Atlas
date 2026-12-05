// Package raft implements Raft consensus: elections, log replication,
// commitment and persistence. Entries are opaque []byte.
// It must not import storage or kv.
package raft
