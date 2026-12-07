package storage

import (
	"bytes"
	"fmt"
	"testing"
)

type batchEntry struct {
	seq        uint64
	kind       keyKind
	key, value string
}

func collect(t *testing.T, b *Batch) []batchEntry {
	t.Helper()
	var got []batchEntry
	err := b.forEach(func(seq uint64, kind keyKind, key, value []byte) error {
		got = append(got, batchEntry{seq, kind, string(key), string(value)})
		return nil
	})
	if err != nil {
		t.Fatalf("forEach: %v", err)
	}
	return got
}

func TestBatchRoundTrip(t *testing.T) {
	long := string(bytes.Repeat([]byte("x"), 300))
	b := NewBatch()
	b.Put([]byte("a"), []byte("1"))
	b.Delete([]byte("b"))
	b.Put(nil, nil)
	b.Put([]byte(long), []byte(long))
	b.setSeq(100)

	want := []batchEntry{
		{100, kindPut, "a", "1"},
		{101, kindDelete, "b", ""},
		{102, kindPut, "", ""},
		{103, kindPut, long, long},
	}
	if b.Count() != len(want) {
		t.Fatalf("Count = %d, want %d", b.Count(), len(want))
	}

	decoded, err := decodeBatch(bytes.Clone(b.encoded()))
	if err != nil {
		t.Fatalf("decodeBatch: %v", err)
	}
	for _, batch := range []*Batch{b, decoded} {
		got := collect(t, batch)
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("entries = %v, want %v", got, want)
		}
	}
}

func TestBatchCopiesInput(t *testing.T) {
	var b Batch
	key, value := []byte("key"), []byte("value")
	b.Put(key, value)
	copy(key, "XXX")
	copy(value, "XXXXX")

	got := collect(t, &b)
	if got[0].key != "key" || got[0].value != "value" {
		t.Fatalf("entry = %v, want key/value unchanged", got[0])
	}
}

func TestBatchZeroValueAndReset(t *testing.T) {
	var b Batch
	if b.Count() != 0 || b.Len() != batchHeaderSize {
		t.Fatalf("zero batch: Count = %d, Len = %d", b.Count(), b.Len())
	}
	if got := collect(t, &b); len(got) != 0 {
		t.Fatalf("zero batch has entries: %v", got)
	}
	if _, err := decodeBatch(b.encoded()); err != nil {
		t.Fatalf("decodeBatch(empty): %v", err)
	}

	b.Put([]byte("k"), []byte("v"))
	b.setSeq(7)
	b.Reset()
	if b.Count() != 0 || b.seq() != 0 || len(collect(t, &b)) != 0 {
		t.Fatalf("after Reset: Count = %d, seq = %d", b.Count(), b.seq())
	}

	b.Put([]byte("again"), []byte("1"))
	b.setSeq(1)
	want := []batchEntry{{1, kindPut, "again", "1"}}
	if got := collect(t, &b); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("after reuse: %v, want %v", got, want)
	}
}

func TestDecodeBatchRejectsMalformed(t *testing.T) {
	valid := NewBatch()
	valid.Put([]byte("key"), []byte("value"))
	valid.Delete([]byte("gone"))
	enc := valid.encoded()

	withCount := func(n byte) []byte {
		d := bytes.Clone(enc)
		d[8] = n
		return d
	}
	unknownKind := bytes.Clone(enc)
	unknownKind[batchHeaderSize] = 9

	cases := map[string][]byte{
		"short header":     enc[:batchHeaderSize-1],
		"truncated entry":  enc[:len(enc)-1],
		"count too high":   withCount(3),
		"count too low":    withCount(1),
		"unknown kind":     unknownKind,
		"key past end":     append(bytes.Clone(enc[:batchHeaderSize]), byte(kindDelete), 5, 'a'),
		"missing value":    append(withCount(3), byte(kindPut), 1, 'k'),
		"varint overflow":  append(withCount(3), byte(kindDelete), 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01),
		"header only, n=1": append(make([]byte, 8), 1, 0, 0, 0),
	}
	for name, data := range cases {
		if _, err := decodeBatch(data); err != errBadBatch {
			t.Errorf("%s: err = %v, want errBadBatch", name, err)
		}
	}
}

func TestBatchForEachStopsOnError(t *testing.T) {
	b := NewBatch()
	b.Put([]byte("a"), nil)
	b.Put([]byte("b"), nil)
	stop := fmt.Errorf("stop")
	calls := 0
	err := b.forEach(func(uint64, keyKind, []byte, []byte) error {
		calls++
		return stop
	})
	if err != stop || calls != 1 {
		t.Fatalf("err = %v after %d calls, want stop after 1", err, calls)
	}
}
