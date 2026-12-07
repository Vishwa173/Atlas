package storage

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestOpRoundTrip(t *testing.T) {
	cases := []struct {
		kind       byte
		key, value []byte
	}{
		{opPut, []byte("k"), []byte("v")},
		{opPut, []byte("key"), nil},
		{opPut, nil, []byte("value with empty key")},
		{opPut, bytes.Repeat([]byte("k"), 300), bytes.Repeat([]byte("v"), 1000)},
		{opDelete, []byte("gone"), nil},
	}
	for _, c := range cases {
		kind, key, value, err := decodeOp(encodeOp(c.kind, c.key, c.value))
		if err != nil {
			t.Fatalf("decodeOp(%d, %q): %v", c.kind, c.key, err)
		}
		if kind != c.kind || !bytes.Equal(key, c.key) || !bytes.Equal(value, c.value) {
			t.Fatalf("got (%d, %q, %q), want (%d, %q, %q)",
				kind, key, value, c.kind, c.key, c.value)
		}
	}
}

func TestDecodeOpRejectsMalformed(t *testing.T) {
	cases := map[string][]byte{
		"empty":            {},
		"unknown kind":     {9, 1, 'k'},
		"missing length":   {opPut},
		"key past end":     {opPut, 5, 'a', 'b'},
		"delete has value": {opDelete, 1, 'k', 'v'},
		"varint overflow":  {opPut, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01},
	}
	for name, payload := range cases {
		if _, _, _, err := decodeOp(payload); err != errBadOp {
			t.Errorf("%s: err = %v, want errBadOp", name, err)
		}
	}
}

func openDB(t *testing.T, dir string) *DB {
	t.Helper()
	db, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return db
}

// checkContents verifies that db holds every pair in want, and that
// each key in gone is absent.
func checkContents(t *testing.T, db *DB, want map[string]string, gone ...string) {
	t.Helper()
	for k, v := range want {
		got, err := db.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%q): %v", k, err)
		}
		if string(got) != v {
			t.Fatalf("Get(%q) = %q, want %q", k, got, v)
		}
	}
	for _, k := range gone {
		if _, err := db.Get([]byte(k)); err != ErrNotFound {
			t.Fatalf("Get(%q): err = %v, want ErrNotFound", k, err)
		}
	}
}

// crash abandons db without closing it, as a process crash would. The file
// descriptor is released at the end of the test without flushing or syncing.
func crash(t *testing.T, db *DB) {
	t.Cleanup(func() { db.wal.f.Close() })
}

func TestDBPutGetDelete(t *testing.T) {
	db := openDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.Get([]byte("a")); err != ErrNotFound {
		t.Fatalf("Get on empty db: err = %v, want ErrNotFound", err)
	}
	db.Put([]byte("a"), []byte("1"))
	db.Put([]byte("b"), []byte("2"))
	db.Put([]byte("a"), []byte("3"))
	db.Put([]byte("empty"), nil)
	db.Delete([]byte("b"))
	if err := db.Delete([]byte("missing")); err != nil {
		t.Fatalf("Delete of missing key: %v", err)
	}
	checkContents(t, db, map[string]string{"a": "3", "empty": ""}, "b", "missing")
}

func TestDBCopiesValues(t *testing.T) {
	db := openDB(t, t.TempDir())
	defer db.Close()

	buf := []byte("original")
	db.Put([]byte("k"), buf)
	copy(buf, "MODIFIED")

	got, _ := db.Get([]byte("k"))
	copy(got, "CHANGED!")

	checkContents(t, db, map[string]string{"k": "original"})
}

func TestDBReopenAfterClose(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	db.Put([]byte("a"), []byte("1"))
	db.Put([]byte("b"), []byte("2"))
	db.Delete([]byte("a"))
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db = openDB(t, dir)
	defer db.Close()
	checkContents(t, db, map[string]string{"b": "2"}, "a")
}

func TestDBReopenAfterCrash(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	want := make(map[string]string)
	for i := range 1000 {
		k, v := fmt.Sprintf("key%04d", i), fmt.Sprintf("value%d", i)
		if err := db.Put([]byte(k), []byte(v)); err != nil {
			t.Fatalf("Put: %v", err)
		}
		want[k] = v
	}
	var gone []string
	for i := 0; i < 1000; i += 3 {
		k := fmt.Sprintf("key%04d", i)
		db.Delete([]byte(k))
		delete(want, k)
		gone = append(gone, k)
	}
	crash(t, db)

	db = openDB(t, dir)
	defer db.Close()
	checkContents(t, db, want, gone...)
}

func TestDBReopenWithTornTail(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	db.Put([]byte("a"), []byte("1"))
	db.Put([]byte("b"), []byte("2"))
	db.Close()

	// Simulate a crash partway through writing a third record.
	rec := encodeRecord(recFull, encodeOp(opPut, []byte("c"), []byte("3")))
	f, err := os.OpenFile(filepath.Join(dir, walFileName), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.Write(rec[:len(rec)/2])
	f.Close()

	db = openDB(t, dir)
	checkContents(t, db, map[string]string{"a": "1", "b": "2"}, "c")

	// A write after recovery must follow the last valid record, not the
	// discarded fragment, or the next replay would stop before it.
	db.Put([]byte("d"), []byte("4"))
	db.Close()

	db = openDB(t, dir)
	defer db.Close()
	checkContents(t, db, map[string]string{"a": "1", "b": "2", "d": "4"}, "c")
}

func TestDBSyncWrites(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	crash(t, db)

	db = openDB(t, dir)
	defer db.Close()
	checkContents(t, db, map[string]string{"k": "v"})
}

func TestDBClosed(t *testing.T) {
	db := openDB(t, t.TempDir())
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := db.Get([]byte("k")); err != ErrClosed {
		t.Errorf("Get: err = %v, want ErrClosed", err)
	}
	if err := db.Put([]byte("k"), []byte("v")); err != ErrClosed {
		t.Errorf("Put: err = %v, want ErrClosed", err)
	}
	if err := db.Delete([]byte("k")); err != ErrClosed {
		t.Errorf("Delete: err = %v, want ErrClosed", err)
	}
	if err := db.Close(); err != ErrClosed {
		t.Errorf("second Close: err = %v, want ErrClosed", err)
	}
}

func TestDBConcurrent(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)

	const writers, perWriter = 8, 200
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perWriter {
				k := []byte(fmt.Sprintf("w%d-%d", w, i))
				if err := db.Put(k, k); err != nil {
					t.Errorf("Put: %v", err)
					return
				}
				if _, err := db.Get(k); err != nil {
					t.Errorf("Get: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	db.Close()

	db = openDB(t, dir)
	defer db.Close()
	want := make(map[string]string)
	for w := range writers {
		for i := range perWriter {
			k := fmt.Sprintf("w%d-%d", w, i)
			want[k] = k
		}
	}
	checkContents(t, db, want)
}
