package storage

import (
	"bytes"
	"math/rand/v2"
	"sync"
)

const (
	// maxHeight bounds the number of levels in the skiplist. With a
	// branching factor of 4, twelve levels index about 4^12 (16 million)
	// entries efficiently.
	maxHeight = 12
	// branching is the inverse of the probability that a node reaching
	// level i also reaches level i+1.
	branching = 4
)

// node is a skiplist entry. next[i] is the following node on level i; a node
// of height h has len(next) == h.
type node struct {
	ikey  []byte // internal key
	value []byte
	next  []*node
}

// MemTable is an in-memory sorted map from internal keys to values, used to
// buffer recent writes before they are flushed to an SSTable. Entries are
// ordered by compareInternal and are never removed or modified; a deletion
// is recorded as a tombstone entry. It is safe for concurrent use.
type MemTable struct {
	mu     sync.RWMutex
	head   *node // sentinel with maxHeight levels and no key
	height int   // number of levels currently in use
	count  int
	size   int // approximate memory used by keys and values, in bytes
}

// NewMemTable returns an empty MemTable.
func NewMemTable() *MemTable {
	return &MemTable{
		head:   &node{next: make([]*node, maxHeight)},
		height: 1,
	}
}

// Insert adds an entry for key at seq with the given kind. The MemTable keeps
// its own copy of key and value. Each (key, seq) pair must be inserted at
// most once; sequence numbers assigned by the DB guarantee this.
func (m *MemTable) Insert(seq uint64, kind keyKind, key, value []byte) {
	ikey := makeInternalKey(key, seq, kind)
	value = bytes.Clone(value)

	m.mu.Lock()
	defer m.mu.Unlock()

	var prev [maxHeight]*node
	m.findGreaterOrEqual(ikey, &prev)

	h := randomHeight()
	if h > m.height {
		for i := m.height; i < h; i++ {
			prev[i] = m.head
		}
		m.height = h
	}

	n := &node{ikey: ikey, value: value, next: make([]*node, h)}
	for i := range h {
		n.next[i] = prev[i].next[i]
		prev[i].next[i] = n
	}
	m.count++
	m.size += len(ikey) + len(value)
}

// Get looks up the newest entry for key with a sequence number at most seq.
// If ok is false, the MemTable holds no such entry and older data must be
// consulted. Otherwise kind reports whether the entry is a value or a
// tombstone. The returned value is shared with the MemTable and must not be
// modified.
func (m *MemTable) Get(key []byte, seq uint64) (value []byte, kind keyKind, ok bool) {
	seek := makeInternalKey(key, seq, kindSeek)

	m.mu.RLock()
	defer m.mu.RUnlock()

	n := m.findGreaterOrEqual(seek, nil)
	if n == nil {
		return nil, 0, false
	}
	userKey, _, kind, err := parseInternalKey(n.ikey)
	if err != nil || !bytes.Equal(userKey, key) {
		return nil, 0, false
	}
	return n.value, kind, true
}

// Len returns the number of entries, including tombstones.
func (m *MemTable) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.count
}

// ApproximateSize returns the approximate memory used by keys and values, in
// bytes, for deciding when the MemTable is full enough to flush.
func (m *MemTable) ApproximateSize() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.size
}

// forEach calls fn with every entry in increasing internal key order,
// stopping at the first error. fn must not modify ikey or value, and must not
// insert into m.
func (m *MemTable) forEach(fn func(ikey, value []byte) error) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for n := m.head.next[0]; n != nil; n = n.next[0] {
		if err := fn(n.ikey, n.value); err != nil {
			return err
		}
	}
	return nil
}

// memIter is an internalIterator over a MemTable. It sees entries inserted
// after it was created. Nodes are never removed and their keys and values
// never change, so only following a next pointer needs the lock.
type memIter struct {
	m *MemTable
	n *node // current node, or nil
}

func (m *MemTable) newIter() *memIter {
	return &memIter{m: m}
}

func (it *memIter) first() bool {
	it.m.mu.RLock()
	it.n = it.m.head.next[0]
	it.m.mu.RUnlock()
	return it.n != nil
}

func (it *memIter) seek(ikey []byte) bool {
	it.m.mu.RLock()
	it.n = it.m.findGreaterOrEqual(ikey, nil)
	it.m.mu.RUnlock()
	return it.n != nil
}

func (it *memIter) next() bool {
	if it.n == nil {
		return false
	}
	it.m.mu.RLock()
	it.n = it.n.next[0]
	it.m.mu.RUnlock()
	return it.n != nil
}

func (it *memIter) key() []byte   { return it.n.ikey }
func (it *memIter) value() []byte { return it.n.value }
func (it *memIter) err() error    { return nil }

// findGreaterOrEqual returns the first node whose key is at or after ikey, or
// nil if there is none. If prev is not nil, prev[i] is set to the last node
// before ikey on level i, for each level in use. The caller must hold m.mu.
func (m *MemTable) findGreaterOrEqual(ikey []byte, prev *[maxHeight]*node) *node {
	x := m.head
	for level := m.height - 1; level >= 0; level-- {
		for {
			next := x.next[level]
			if next == nil || compareInternal(next.ikey, ikey) >= 0 {
				break
			}
			x = next
		}
		if prev != nil {
			prev[level] = x
		}
	}
	return x.next[0]
}

// randomHeight returns a node height in [1, maxHeight], where each additional
// level is chosen with probability 1/branching.
func randomHeight() int {
	h := 1
	for h < maxHeight && rand.IntN(branching) == 0 {
		h++
	}
	return h
}
