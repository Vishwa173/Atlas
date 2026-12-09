package storage

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
)

// version is one write to a key in the reference model.
type version struct {
	seq   uint64
	kind  keyKind
	value string
}

// model is a deliberately simple reference implementation: every version of
// every key, in insertion (and therefore sequence) order.
type model map[string][]version

// get returns the newest version of key with a sequence number at most seq.
func (m model) get(key string, seq uint64) (version, bool) {
	for _, v := range slices.Backward(m[key]) {
		if v.seq <= seq {
			return v, true
		}
	}
	return version{}, false
}

func TestMemTableEmpty(t *testing.T) {
	m := NewMemTable()
	if _, _, ok := m.Get([]byte("a"), maxSeq); ok {
		t.Fatal("Get on empty MemTable found an entry")
	}
	if m.Len() != 0 || m.ApproximateSize() != 0 {
		t.Fatalf("Len = %d, ApproximateSize = %d, want 0", m.Len(), m.ApproximateSize())
	}
}

func TestMemTableGetAtSnapshot(t *testing.T) {
	m := NewMemTable()
	m.Insert(3, kindPut, []byte("cat"), []byte("meow"))
	m.Insert(5, kindPut, []byte("dog"), []byte("woof"))
	m.Insert(7, kindPut, []byte("cat"), []byte("purr"))
	m.Insert(9, kindDelete, []byte("cat"), nil)
	m.Insert(10, kindPut, []byte("empty"), nil)

	cases := []struct {
		key      string
		seq      uint64
		ok       bool
		kind     keyKind
		value    string
		describe string
	}{
		{"cat", maxSeq, true, kindDelete, "", "latest is a tombstone"},
		{"cat", 9, true, kindDelete, "", "snapshot at the tombstone"},
		{"cat", 8, true, kindPut, "purr", "snapshot before the delete"},
		{"cat", 7, true, kindPut, "purr", "snapshot at the overwrite"},
		{"cat", 6, true, kindPut, "meow", "snapshot before the overwrite"},
		{"cat", 2, false, 0, "", "snapshot before the first write"},
		{"dog", maxSeq, true, kindPut, "woof", "single version"},
		{"empty", maxSeq, true, kindPut, "", "empty value is not a tombstone"},
		{"ca", maxSeq, false, 0, "", "prefix of an existing key"},
		{"cats", maxSeq, false, 0, "", "extension of an existing key"},
		{"zebra", maxSeq, false, 0, "", "past the last key"},
	}
	for _, c := range cases {
		value, kind, ok := m.Get([]byte(c.key), c.seq)
		if ok != c.ok || (ok && (kind != c.kind || string(value) != c.value)) {
			t.Errorf("%s: Get(%q, %d) = (%q, %d, %v), want (%q, %d, %v)",
				c.describe, c.key, c.seq, value, kind, ok, c.value, c.kind, c.ok)
		}
	}
}

func TestMemTableCopiesInput(t *testing.T) {
	m := NewMemTable()
	key, value := []byte("key"), []byte("value")
	m.Insert(1, kindPut, key, value)
	copy(key, "XXX")
	copy(value, "XXXXX")

	got, _, ok := m.Get([]byte("key"), maxSeq)
	if !ok || string(got) != "value" {
		t.Fatalf("Get = (%q, %v), want (\"value\", true)", got, ok)
	}
}

// TestMemTableModel inserts random writes over a small key space, so keys get
// many versions, and checks every key at many snapshots against the model.
// It also checks that level 0 is in compareInternal order and that every
// higher level is a subsequence of the level below.
func TestMemTableModel(t *testing.T) {
	const keys, ops = 50, 5000
	r := rand.New(rand.NewPCG(1, 2))
	m := NewMemTable()
	ref := make(model)

	for seq := uint64(1); seq <= ops; seq++ {
		key := fmt.Sprintf("key%03d", r.IntN(keys))
		v := version{seq: seq, kind: kindPut, value: fmt.Sprintf("v%d", seq)}
		if r.IntN(4) == 0 {
			v.kind, v.value = kindDelete, ""
		}
		m.Insert(v.seq, v.kind, []byte(key), []byte(v.value))
		ref[key] = append(ref[key], v)
	}

	if m.Len() != ops {
		t.Fatalf("Len = %d, want %d", m.Len(), ops)
	}

	for i := range keys + 5 {
		key := fmt.Sprintf("key%03d", i)
		for _, seq := range []uint64{0, 1, ops / 4, ops / 2, ops - 1, ops, maxSeq} {
			want, wantOK := ref.get(key, seq)
			value, kind, ok := m.Get([]byte(key), seq)
			if ok != wantOK || (ok && (kind != want.kind || string(value) != want.value)) {
				t.Fatalf("Get(%q, %d) = (%q, %d, %v), want (%q, %d, %v)",
					key, seq, value, kind, ok, want.value, want.kind, wantOK)
			}
		}
	}

	checkStructure(t, m, ops)
}

// checkStructure verifies the skiplist invariants of m, which holds n entries.
func checkStructure(t *testing.T, m *MemTable, n int) {
	t.Helper()
	count := 0
	for x := m.head.next[0]; x != nil; x = x.next[0] {
		if x.next[0] != nil && compareInternal(x.ikey, x.next[0].ikey) >= 0 {
			t.Fatalf("level 0 out of order at entry %d", count)
		}
		count++
	}
	if count != n {
		t.Fatalf("level 0 has %d entries, want %d", count, n)
	}
	for level := 1; level < m.height; level++ {
		below := m.head.next[level-1]
		for x := m.head.next[level]; x != nil; x = x.next[level] {
			for below != nil && below != x {
				below = below.next[level-1]
			}
			if below == nil {
				t.Fatalf("level %d holds a node missing from level %d", level, level-1)
			}
		}
	}
	for level := m.height; level < maxHeight; level++ {
		if m.head.next[level] != nil {
			t.Fatalf("level %d is above height %d but not empty", level, m.height)
		}
	}
}

func TestMemTableConcurrent(t *testing.T) {
	const writers, perWriter = 8, 500
	m := NewMemTable()
	var seq uint64
	var seqMu sync.Mutex
	nextSeq := func() uint64 {
		seqMu.Lock()
		defer seqMu.Unlock()
		seq++
		return seq
	}

	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for i := range perWriter {
				key := fmt.Appendf(nil, "w%d-%d", w, i)
				m.Insert(nextSeq(), kindPut, key, key)
				if _, _, ok := m.Get(key, maxSeq); !ok {
					t.Errorf("Get(%q) missed its own write", key)
					return
				}
			}
		})
	}
	wg.Wait()
	checkStructure(t, m, writers*perWriter)
}

func BenchmarkMemTableInsert(b *testing.B) {
	keys := make([][]byte, 1<<16)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "key%016d", rand.Uint64())
	}
	value := make([]byte, 100)
	m := NewMemTable()
	b.ResetTimer()
	for i := range b.N {
		if i > 0 && i%len(keys) == 0 {
			m = NewMemTable()
		}
		m.Insert(uint64(i+1), kindPut, keys[i%len(keys)], value)
	}
}

func BenchmarkMemTableGet(b *testing.B) {
	const n = 1 << 16
	keys := make([][]byte, n)
	m := NewMemTable()
	value := make([]byte, 100)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "key%016d", rand.Uint64())
		m.Insert(uint64(i+1), kindPut, keys[i], value)
	}
	b.ResetTimer()
	for i := range b.N {
		if _, _, ok := m.Get(keys[i%n], maxSeq); !ok {
			b.Fatal("missing key")
		}
	}
}

func TestMemTableForEach(t *testing.T) {
	m := NewMemTable()
	m.Insert(1, kindPut, []byte("b"), []byte("1"))
	m.Insert(2, kindPut, []byte("a"), []byte("2"))
	m.Insert(3, kindDelete, []byte("b"), nil)
	m.Insert(4, kindPut, []byte("c"), []byte("4"))

	var got []string
	err := m.forEach(func(ikey, value []byte) error {
		key, seq, kind, err := parseInternalKey(ikey)
		if err != nil {
			return err
		}
		got = append(got, fmt.Sprintf("%s@%d/%d=%s", key, seq, kind, value))
		return nil
	})
	if err != nil {
		t.Fatalf("forEach: %v", err)
	}
	want := []string{"a@2/1=2", "b@3/0=", "b@1/1=1", "c@4/1=4"}
	if !slices.Equal(got, want) {
		t.Fatalf("forEach visited %v, want %v", got, want)
	}

	stop := fmt.Errorf("stop")
	calls := 0
	if err := m.forEach(func(_, _ []byte) error { calls++; return stop }); err != stop || calls != 1 {
		t.Fatalf("forEach with failing fn: err = %v after %d calls, want stop after 1", err, calls)
	}
}
