package storage

import "container/heap"

// internalIterator walks entries in increasing internal key order. Every
// version of a key is visible, including tombstones. A new iterator is not
// positioned: call first or seek before next. The positioning methods
// report whether the iterator is at an entry; when they return false, err
// tells the end from a failure. Errors are sticky. key and value must not
// be modified, and are valid only until the iterator moves.
type internalIterator interface {
	// first moves to the first entry.
	first() bool
	// seek moves to the first entry whose key is at or after ikey.
	seek(ikey []byte) bool
	// next moves to the following entry.
	next() bool
	key() []byte
	value() []byte
	err() error
}

// mergingIter merges several internalIterators into one stream in increasing
// internal key order. It keeps the children that are positioned at an entry
// in a min-heap keyed by their current key, so each step costs O(log n) for n
// children. Children listed earlier win ties, though sequence numbers make
// every internal key unique. An error from any child stops the merge, since
// skipping that child would silently hide its entries.
type mergingIter struct {
	h mergeHeap
	e error
}

// newMergingIter returns an iterator over the union of iters.
func newMergingIter(iters ...internalIterator) *mergingIter {
	return &mergingIter{h: mergeHeap{iters: iters}}
}

func (m *mergingIter) first() bool {
	return m.position(func(it internalIterator) bool { return it.first() })
}

func (m *mergingIter) seek(ikey []byte) bool {
	return m.position(func(it internalIterator) bool { return it.seek(ikey) })
}

// position moves every child with move and rebuilds the heap from those left
// at an entry.
func (m *mergingIter) position(move func(internalIterator) bool) bool {
	if m.e != nil {
		return false
	}
	m.h.live = m.h.live[:0]
	for i, it := range m.h.iters {
		if move(it) {
			m.h.live = append(m.h.live, i)
		} else if m.e = it.err(); m.e != nil {
			m.h.live = m.h.live[:0]
			return false
		}
	}
	heap.Init(&m.h)
	return len(m.h.live) > 0
}

func (m *mergingIter) next() bool {
	if m.e != nil || len(m.h.live) == 0 {
		return false
	}
	top := m.h.top()
	if top.next() {
		heap.Fix(&m.h, 0)
	} else if m.e = top.err(); m.e != nil {
		m.h.live = m.h.live[:0]
		return false
	} else {
		heap.Pop(&m.h)
	}
	return len(m.h.live) > 0
}

func (m *mergingIter) key() []byte   { return m.h.top().key() }
func (m *mergingIter) value() []byte { return m.h.top().value() }
func (m *mergingIter) err() error    { return m.e }

// mergeHeap is a heap.Interface over the children of a mergingIter. live
// holds the positions in iters of the children at an entry, ordered so that
// live[0] has the smallest key.
type mergeHeap struct {
	iters []internalIterator
	live  []int
}

func (h *mergeHeap) top() internalIterator { return h.iters[h.live[0]] }

func (h *mergeHeap) Len() int { return len(h.live) }

func (h *mergeHeap) Less(i, j int) bool {
	a, b := h.live[i], h.live[j]
	if c := compareInternal(h.iters[a].key(), h.iters[b].key()); c != 0 {
		return c < 0
	}
	return a < b
}

func (h *mergeHeap) Swap(i, j int) { h.live[i], h.live[j] = h.live[j], h.live[i] }

func (h *mergeHeap) Push(x any) { h.live = append(h.live, x.(int)) }

func (h *mergeHeap) Pop() any {
	x := h.live[len(h.live)-1]
	h.live = h.live[:len(h.live)-1]
	return x
}
