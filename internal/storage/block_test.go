package storage

import (
	"bytes"
	"fmt"
	"testing"
)

type kv struct{ key, value []byte }

// parseBlock decodes block contents into entries, failing the test on a
// malformed encoding.
func parseBlock(t *testing.T, data []byte) []kv {
	t.Helper()
	var out []kv
	for len(data) > 0 {
		var e kv
		var ok bool
		if e.key, data, ok = readLengthPrefixed(data); !ok {
			t.Fatal("malformed block: bad key")
		}
		if e.value, data, ok = readLengthPrefixed(data); !ok {
			t.Fatal("malformed block: bad value")
		}
		out = append(out, e)
	}
	return out
}

func TestBlockBuilderRoundTrip(t *testing.T) {
	var want []kv
	var b blockBuilder
	for i := range 100 {
		e := kv{
			key:   makeInternalKey(fmt.Appendf(nil, "key%04d", i), uint64(i+1), kindPut),
			value: bytes.Repeat([]byte{byte(i)}, i),
		}
		b.add(e.key, e.value)
		want = append(want, e)
	}

	got := parseBlock(t, b.finish())
	if len(got) != len(want) {
		t.Fatalf("got %d entries, want %d", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i].key, want[i].key) || !bytes.Equal(got[i].value, want[i].value) {
			t.Fatalf("entry %d: got (%q, %q), want (%q, %q)",
				i, got[i].key, got[i].value, want[i].key, want[i].value)
		}
	}
}

func TestBlockBuilderEmptyValueAndSize(t *testing.T) {
	var b blockBuilder
	if !b.empty() || b.size() != 0 {
		t.Fatal("new builder not empty")
	}

	key := makeInternalKey([]byte("gone"), 7, kindDelete)
	b.add(key, nil)
	if b.empty() {
		t.Fatal("builder empty after add")
	}
	// 1-byte key length + 12-byte key + 1-byte value length.
	if got, want := b.size(), 1+len(key)+1; got != want {
		t.Fatalf("size = %d, want %d", got, want)
	}
	got := parseBlock(t, b.finish())
	if len(got) != 1 || !bytes.Equal(got[0].key, key) || len(got[0].value) != 0 {
		t.Fatalf("got %v, want one tombstone entry", got)
	}
}

func TestBlockIter(t *testing.T) {
	var b blockBuilder
	var keys [][]byte
	for i := range 50 {
		k := makeInternalKey(fmt.Appendf(nil, "key%04d", i*2), 1, kindPut)
		b.add(k, fmt.Appendf(nil, "v%d", i*2))
		keys = append(keys, k)
	}
	contents := b.finish()

	it := newBlockIter(contents)
	n := 0
	for it.next() {
		if !bytes.Equal(it.key, keys[n]) || string(it.value) != fmt.Sprintf("v%d", n*2) {
			t.Fatalf("entry %d: got (%q, %q)", n, it.key, it.value)
		}
		n++
	}
	if it.err != nil || n != len(keys) {
		t.Fatalf("read %d entries, err %v; want %d, nil", n, it.err, len(keys))
	}

	tests := []struct {
		target string
		want   string // "" means no entry
	}{
		{"a", "key0000"},
		{"key0000", "key0000"},
		{"key0001", "key0002"},
		{"key0050", "key0050"},
		{"key0098", "key0098"},
		{"key0099", ""},
		{"zzz", ""},
	}
	for _, tt := range tests {
		it := newBlockIter(contents)
		ok := it.seek(makeInternalKey([]byte(tt.target), 1, kindSeek))
		if tt.want == "" {
			if ok {
				t.Errorf("seek(%q) found %q, want nothing", tt.target, it.key)
			}
			continue
		}
		if !ok {
			t.Errorf("seek(%q) found nothing, want %q", tt.target, tt.want)
			continue
		}
		if got, _, _, _ := parseInternalKey(it.key); string(got) != tt.want {
			t.Errorf("seek(%q) = %q, want %q", tt.target, got, tt.want)
		}
	}
}

func TestBlockIterMalformed(t *testing.T) {
	var b blockBuilder
	b.add(makeInternalKey([]byte("k"), 1, kindPut), []byte("value"))
	good := b.finish()

	var bad blockBuilder
	bad.add(append([]byte("k"), 0x76, 0, 0, 0, 0, 0, 0, 0), []byte("value"))

	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"truncated value", good[:len(good)-1]},
		{"truncated key", good[:3]},
		{"short key", []byte{2, 'a', 'b', 0}},
		{"bad length", []byte{0xff}},
		{"bad key kind", bad.finish()},
	} {
		it := newBlockIter(tc.data)
		for it.next() {
		}
		if it.err != errBadTable {
			t.Errorf("%s: err = %v, want errBadTable", tc.name, it.err)
		}
	}
}

func TestBlockBuilderReset(t *testing.T) {
	var b blockBuilder
	b.add([]byte("a"), []byte("1"))
	b.reset()
	if !b.empty() || b.size() != 0 {
		t.Fatal("builder not empty after reset")
	}
	b.add([]byte("b"), []byte("2"))
	got := parseBlock(t, b.finish())
	if len(got) != 1 || string(got[0].key) != "b" || string(got[0].value) != "2" {
		t.Fatalf("got %v, want only the entry added after reset", got)
	}
}
