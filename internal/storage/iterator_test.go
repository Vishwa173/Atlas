package storage

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
)

// drain returns every entry from it.first onwards, failing the test if the
// iterator reports an error.
func drain(t *testing.T, it internalIterator) []kv {
	t.Helper()
	var out []kv
	for ok := it.first(); ok; ok = it.next() {
		out = append(out, kv{bytes.Clone(it.key()), bytes.Clone(it.value())})
	}
	if err := it.err(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	return out
}

// checkIter checks that it yields exactly want, which is sorted by
// compareInternal, and that seeking to each target lands on the first entry
// at or after it and continues from there.
func checkIter(t *testing.T, it internalIterator, want []kv, targets [][]byte) {
	t.Helper()
	if got := drain(t, it); !slices.EqualFunc(got, want, equalKV) {
		t.Fatalf("iteration yields %d entries, want %d (or contents differ)", len(got), len(want))
	}
	for _, target := range targets {
		i, _ := slices.BinarySearchFunc(want, target, func(e kv, target []byte) int {
			return compareInternal(e.key, target)
		})
		for j := i; j < len(want) && j < i+3; j++ {
			var ok bool
			if j == i {
				ok = it.seek(target)
			} else {
				ok = it.next()
			}
			if !ok {
				t.Fatalf("seek(%q) then %d next: iterator ended, want %q (err %v)", target, j-i, want[j].key, it.err())
			}
			if !bytes.Equal(it.key(), want[j].key) || !bytes.Equal(it.value(), want[j].value) {
				t.Fatalf("seek(%q) then %d next: at %q, want %q", target, j-i, it.key(), want[j].key)
			}
		}
		if i == len(want) && it.seek(target) {
			t.Fatalf("seek(%q) past the last entry: at %q, want end", target, it.key())
		}
	}
	if err := it.err(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
}

func equalKV(a, b kv) bool {
	return bytes.Equal(a.key, b.key) && bytes.Equal(a.value, b.value)
}

// seekTargets returns lookup keys for every user key in userKeys and a few
// neighbours, at the oldest, newest and a middle sequence number.
func seekTargets(userKeys []string, midSeq uint64) [][]byte {
	var targets [][]byte
	for _, k := range append(userKeys, "", "\x00", "~~~~") {
		for _, seq := range []uint64{0, midSeq, maxSeq} {
			targets = append(targets,
				makeInternalKey([]byte(k), seq, kindSeek),
				makeInternalKey([]byte(k+"\x00"), seq, kindSeek))
		}
	}
	return targets
}

// randomVersions returns n entries over nKeys user keys with sequence
// numbers 1..n and random kinds, in insertion order.
func randomVersions(rng *rand.Rand, n, nKeys int) []kv {
	entries := make([]kv, n)
	for i := range entries {
		key := fmt.Appendf(nil, "k%03d", rng.IntN(nKeys))
		kind, value := kindPut, fmt.Appendf(nil, "v%d", i)
		if rng.IntN(4) == 0 {
			kind, value = kindDelete, nil
		}
		entries[i] = kv{makeInternalKey(key, uint64(i+1), kind), value}
	}
	return entries
}

func sortedKV(entries []kv) []kv {
	sorted := slices.Clone(entries)
	slices.SortFunc(sorted, func(a, b kv) int { return compareInternal(a.key, b.key) })
	return sorted
}

func userKeysOf(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%03d", i)
	}
	return keys
}

func TestMemIter(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	entries := randomVersions(rng, 2000, 50)
	m := NewMemTable()
	for _, e := range entries {
		key, seq, kind, _ := parseInternalKey(e.key)
		m.Insert(seq, kind, key, e.value)
	}
	checkIter(t, m.newIter(), sortedKV(entries), seekTargets(userKeysOf(50), 1000))
}

func TestMemIterEmpty(t *testing.T) {
	it := NewMemTable().newIter()
	if it.next() || it.first() || it.seek(makeInternalKey(nil, maxSeq, kindSeek)) {
		t.Fatal("iterator over an empty MemTable found an entry")
	}
}

// TestMemIterConcurrentInserts iterates while another goroutine inserts. Run
// with -race; every pass must still be in order.
func TestMemIterConcurrentInserts(t *testing.T) {
	m := NewMemTable()
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 5000 {
			m.Insert(uint64(i+1), kindPut, fmt.Appendf(nil, "k%05d", i*7919%5000), nil)
		}
	})
	for range 20 {
		it := m.newIter()
		var prev []byte
		for ok := it.first(); ok; ok = it.next() {
			if prev != nil && compareInternal(prev, it.key()) >= 0 {
				t.Fatalf("out of order: %q then %q", prev, it.key())
			}
			prev = it.key()
		}
	}
	wg.Wait()
}

func TestTableIter(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	entries := sortedKV(randomVersions(rng, 3000, 80))
	file, _ := writeTable(t, entries, tableOptions{blockSize: 256})
	tr := openTestTable(t, file)
	if len(tr.index) < 50 {
		t.Fatalf("table has %d blocks, want many", len(tr.index))
	}
	checkIter(t, tr.newIter(), entries, seekTargets(userKeysOf(80), 1500))

	// Seek to the exact key of every entry, so seeks land on each block's
	// first and last entries.
	var exact [][]byte
	for _, e := range entries {
		exact = append(exact, e.key)
	}
	checkIter(t, tr.newIter(), entries, exact)
}

func TestTableIterEmpty(t *testing.T) {
	file, _ := writeTable(t, nil, tableOptions{})
	it := openTestTable(t, file).newIter()
	if it.next() || it.first() || it.seek(makeInternalKey(nil, maxSeq, kindSeek)) {
		t.Fatal("iterator over an empty table found an entry")
	}
	if err := it.err(); err != nil {
		t.Fatalf("err = %v", err)
	}
}

func TestTableIterCorrupt(t *testing.T) {
	entries := testEntries(500)
	file, _ := writeTable(t, entries, tableOptions{blockSize: 256})
	tr := openTestTable(t, file)
	second := tr.index[1].handle
	bad := bytes.Clone(file)
	bad[second.offset] ^= 0x01
	tr = openTestTable(t, bad)

	it := tr.newIter()
	n := 0
	for ok := it.first(); ok; ok = it.next() {
		n++
	}
	if it.err() != errChecksum {
		t.Fatalf("err = %v after %d entries, want errChecksum", it.err(), n)
	}
	if n == 0 || n >= len(entries) {
		t.Fatalf("read %d entries before the corrupt block, want the first block's", n)
	}
	// The error is sticky.
	if it.first() || it.seek(entries[0].key) || it.next() {
		t.Fatal("iterator moved after an error")
	}

	// A seek reads only the block it lands in.
	it = tr.newIter()
	if it.seek(tr.index[1].lastKey) || it.err() != errChecksum {
		t.Fatalf("seek into the corrupt block: err = %v, want errChecksum", it.err())
	}
	if !tr.newIter().seek(entries[len(entries)-1].key) {
		t.Fatal("seek into an intact block after the corrupt one failed")
	}
}

func TestTableIterMalformed(t *testing.T) {
	var filter bloomBuilder
	filter.add([]byte("a"))
	var index blockBuilder
	handle := func(data []byte) []byte {
		return appendBlockHandle(nil, blockHandle{offset: 0, length: uint64(len(data))})
	}

	// A data block whose entry is cut short.
	data := []byte{0x7f}
	index.add(makeInternalKey([]byte("a"), 1, kindPut), handle(data))
	it := openTestTable(t, craftTable(data, filter.finish(10), index.finish())).newIter()
	if it.first() || it.err() != errBadTable {
		t.Fatalf("first over a malformed block: err = %v, want errBadTable", it.err())
	}
	if it.seek(makeInternalKey([]byte("a"), 1, kindPut)) {
		t.Fatal("seek succeeded after an error")
	}

	// An index whose last key lies beyond its block's real contents.
	var block blockBuilder
	block.add(makeInternalKey([]byte("a"), 1, kindPut), []byte("v"))
	index.reset()
	index.add(makeInternalKey([]byte("c"), 1, kindPut), handle(block.finish()))
	it = openTestTable(t, craftTable(block.finish(), filter.finish(10), index.finish())).newIter()
	if it.seek(makeInternalKey([]byte("b"), maxSeq, kindSeek)) || it.err() != errBadTable {
		t.Fatalf("seek with a mismatched index: err = %v, want errBadTable", it.err())
	}
}

// splitSources spreads entries over memtables and tables, choosing each
// entry's source with pick, and returns an iterator over each source.
func splitSources(t *testing.T, entries []kv, nMem, nTable int, pick func(i int) int) []internalIterator {
	t.Helper()
	parts := make([][]kv, nMem+nTable)
	for i, e := range entries {
		s := pick(i)
		parts[s] = append(parts[s], e)
	}
	var iters []internalIterator
	for s, part := range parts {
		if s < nMem {
			m := NewMemTable()
			for _, e := range part {
				key, seq, kind, _ := parseInternalKey(e.key)
				m.Insert(seq, kind, key, e.value)
			}
			iters = append(iters, m.newIter())
			continue
		}
		file, _ := writeTable(t, sortedKV(part), tableOptions{blockSize: 256})
		iters = append(iters, openTestTable(t, file).newIter())
	}
	return iters
}

func TestMergingIter(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	entries := randomVersions(rng, 3000, 60)
	want := sortedKV(entries)
	targets := seekTargets(userKeysOf(60), 1500)

	tests := []struct {
		name         string
		nMem, nTable int
		pick         func(i int) int
	}{
		{"random", 2, 4, func(int) int { return rng.IntN(6) }},
		{"one source holds all", 2, 3, func(int) int { return 3 }},
		{"round robin", 3, 3, func(i int) int { return i % 6 }},
		// Older entries in tables, newer in memtables, as in the DB.
		{"by age", 2, 3, func(i int) int { return 4 - i*5/len(entries) }},
		{"single child", 1, 0, func(int) int { return 0 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			iters := splitSources(t, entries, tt.nMem, tt.nTable, tt.pick)
			checkIter(t, newMergingIter(iters...), want, targets)
		})
	}
}

func TestMergingIterNoChildren(t *testing.T) {
	it := newMergingIter()
	if it.next() || it.first() || it.seek(makeInternalKey(nil, maxSeq, kindSeek)) {
		t.Fatal("merge of no iterators found an entry")
	}
	if err := it.err(); err != nil {
		t.Fatalf("err = %v", err)
	}
}

func TestMergingIterError(t *testing.T) {
	entries := testEntries(500)
	file, _ := writeTable(t, entries, tableOptions{blockSize: 256})
	bad := bytes.Clone(file)
	bad[openTestTable(t, file).index[1].handle.offset] ^= 0x01
	corrupt := openTestTable(t, bad)

	m := NewMemTable()
	m.Insert(1, kindPut, []byte("zzz"), []byte("v"))

	// The error surfaces partway through a scan, and stops it even though
	// the other child still has entries.
	it := newMergingIter(m.newIter(), corrupt.newIter())
	n := 0
	for ok := it.first(); ok; ok = it.next() {
		n++
	}
	if it.err() != errChecksum || n == 0 || n >= len(entries) {
		t.Fatalf("scan read %d entries, err = %v; want some, then errChecksum", n, it.err())
	}
	if it.first() || it.next() {
		t.Fatal("merge moved after an error")
	}

	// The error surfaces while positioning.
	it = newMergingIter(m.newIter(), corrupt.newIter())
	if it.seek(corrupt.index[1].lastKey) || it.err() != errChecksum {
		t.Fatalf("seek into the corrupt block: err = %v, want errChecksum", it.err())
	}
}

// BenchmarkMergingIter scans 8 memtables of 8192 entries each, with keys
// interleaved so that every step changes the heap's top.
func BenchmarkMergingIter(b *testing.B) {
	const sources, per = 8, 8192
	mems := make([]*MemTable, sources)
	for s := range mems {
		mems[s] = NewMemTable()
		for i := range per {
			mems[s].Insert(uint64(i*sources+s+1), kindPut, fmt.Appendf(nil, "key%08d", i*sources+s), []byte("v"))
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		iters := make([]internalIterator, sources)
		for s, m := range mems {
			iters[s] = m.newIter()
		}
		it := newMergingIter(iters...)
		n := 0
		for ok := it.first(); ok; ok = it.next() {
			n++
		}
		if n != sources*per {
			b.Fatalf("scanned %d entries", n)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*sources*per), "ns/entry")
}
