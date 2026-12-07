package storage

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestInternalKeyRoundTrip(t *testing.T) {
	cases := []struct {
		key  []byte
		seq  uint64
		kind keyKind
	}{
		{[]byte("a"), 0, kindPut},
		{[]byte("key"), 42, kindDelete},
		{nil, 7, kindPut},
		{[]byte("max"), maxSeq, kindPut},
	}
	for _, c := range cases {
		key, seq, kind, err := parseInternalKey(makeInternalKey(c.key, c.seq, c.kind))
		if err != nil {
			t.Fatalf("parseInternalKey(%q, %d): %v", c.key, c.seq, err)
		}
		if !bytes.Equal(key, c.key) || seq != c.seq || kind != c.kind {
			t.Fatalf("got (%q, %d, %d), want (%q, %d, %d)",
				key, seq, kind, c.key, c.seq, c.kind)
		}
	}
}

func TestParseInternalKeyRejectsMalformed(t *testing.T) {
	bad := makeInternalKey([]byte("k"), 1, kindPut)
	bad[len(bad)-trailerSize] = 9 // unknown kind
	for name, ikey := range map[string][]byte{
		"too short":    []byte("short"),
		"unknown kind": bad,
	} {
		if _, _, _, err := parseInternalKey(ikey); err != errBadInternalKey {
			t.Errorf("%s: err = %v, want errBadInternalKey", name, err)
		}
	}
}

func TestMakeInternalKeyPanicsOnOverflow(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("no panic for seq > maxSeq")
		}
	}()
	makeInternalKey([]byte("k"), maxSeq+1, kindPut)
}

func TestCompareInternalOrder(t *testing.T) {
	// Each key must sort strictly before the next.
	ordered := [][]byte{
		makeInternalKey(nil, 5, kindPut),
		makeInternalKey([]byte("a"), maxSeq, kindPut),
		makeInternalKey([]byte("a"), 9, kindPut),
		makeInternalKey([]byte("a"), 9, kindDelete),
		makeInternalKey([]byte("a"), 2, kindPut),
		makeInternalKey([]byte("a"), 0, kindDelete),
		makeInternalKey([]byte("a\x00"), maxSeq, kindPut),
		makeInternalKey([]byte("ab"), 100, kindPut),
		makeInternalKey([]byte("b"), 1, kindPut),
	}
	for i := range ordered {
		for j := range ordered {
			want := 0
			if i < j {
				want = -1
			} else if i > j {
				want = +1
			}
			if got := compareInternal(ordered[i], ordered[j]); got != want {
				a, as, ak, _ := parseInternalKey(ordered[i])
				b, bs, bk, _ := parseInternalKey(ordered[j])
				t.Errorf("compare((%q,%d,%d), (%q,%d,%d)) = %d, want %d",
					a, as, ak, b, bs, bk, got, want)
			}
		}
	}

	shuffled := slices.Clone(ordered)
	rand.Shuffle(len(shuffled), func(i, j int) {
		shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
	})
	slices.SortFunc(shuffled, compareInternal)
	for i := range ordered {
		if !bytes.Equal(shuffled[i], ordered[i]) {
			t.Fatalf("sorted position %d differs from expected order", i)
		}
	}
}

func TestSeekKeyFindsNewestVisibleVersion(t *testing.T) {
	entries := [][]byte{
		makeInternalKey([]byte("a"), 12, kindPut),
		makeInternalKey([]byte("a"), 5, kindPut),
		makeInternalKey([]byte("a"), 3, kindDelete),
		makeInternalKey([]byte("b"), 9, kindPut),
	}
	slices.SortFunc(entries, compareInternal)

	cases := []struct {
		snapshot uint64
		wantSeq  uint64
	}{
		{maxSeq, 12}, {12, 12}, {11, 5}, {5, 5}, {4, 3}, {3, 3},
	}
	for _, c := range cases {
		seek := makeInternalKey([]byte("a"), c.snapshot, kindSeek)
		i, _ := slices.BinarySearchFunc(entries, seek, compareInternal)
		key, seq, _, _ := parseInternalKey(entries[i])
		if string(key) != "a" || seq != c.wantSeq {
			t.Errorf("snapshot %d: found (%q, %d), want (\"a\", %d)",
				c.snapshot, key, seq, c.wantSeq)
		}
	}

	// A snapshot older than every version of "a" lands on the next key.
	seek := makeInternalKey([]byte("a"), 2, kindSeek)
	i, _ := slices.BinarySearchFunc(entries, seek, compareInternal)
	if key, _, _, _ := parseInternalKey(entries[i]); string(key) != "b" {
		t.Errorf("snapshot 2: found %q, want \"b\"", key)
	}
}
