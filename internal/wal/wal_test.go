package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestEncodeRecord(t *testing.T) {
	payload := []byte("hello")
	buf := encodeRecord(recFull, payload)

	if got, want := len(buf), recHeader+len(payload); got != want {
		t.Fatalf("len = %d, want %d", got, want)
	}
	if got := binary.LittleEndian.Uint32(buf[4:8]); got != uint32(len(payload)) {
		t.Fatalf("length field = %d, want %d", got, len(payload))
	}
	if buf[8] != recFull {
		t.Fatalf("type = %d, want %d", buf[8], recFull)
	}
	if !bytes.Equal(buf[recHeader:], payload) {
		t.Fatalf("payload = %q, want %q", buf[recHeader:], payload)
	}
	if got, want := binary.LittleEndian.Uint32(buf[0:4]), crc32.Checksum(buf[8:], crcTable); got != want {
		t.Fatalf("crc = %#x, want %#x", got, want)
	}
}

func TestEncodeRecordEmptyPayload(t *testing.T) {
	buf := encodeRecord(recFull, nil)
	if len(buf) != recHeader {
		t.Fatalf("len = %d, want %d", len(buf), recHeader)
	}
	if got := binary.LittleEndian.Uint32(buf[4:8]); got != 0 {
		t.Fatalf("length field = %d, want 0", got)
	}
}

func TestAppendWritesRecords(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	l, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	var want []byte
	for i, p := range []string{"a", "bb", "ccc"} {
		if err := l.Append([]byte(p), i%2 == 0); err != nil {
			t.Fatal(err)
		}
		want = append(want, encodeRecord(recFull, []byte(p))...)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, path); !bytes.Equal(got, want) {
		t.Fatalf("file = %x, want %x", got, want)
	}
}

func TestOpenAppendsToExistingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	var want []byte
	for _, p := range []string{"first", "second"} {
		writeRecords(t, path, p)
		want = append(want, encodeRecord(recFull, []byte(p))...)
	}
	if got := readFile(t, path); !bytes.Equal(got, want) {
		t.Fatalf("file = %x, want %x", got, want)
	}
}

func TestAppendAfterCloseFails(t *testing.T) {
	l, err := Open(filepath.Join(t.TempDir(), "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if err := l.Append([]byte("x"), true); err == nil {
		t.Fatal("Append after Close succeeded")
	}
	if err := l.Close(); err == nil {
		t.Fatal("second Close succeeded")
	}
}

func TestAppendRejectsOversizedRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	l, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Append(make([]byte, MaxRecordSize+1), false); err != ErrRecordTooLarge {
		t.Fatalf("Append oversized: err = %v, want ErrRecordTooLarge", err)
	}
	if err := l.Append([]byte("after"), false); err != nil {
		t.Fatalf("Append after rejected record: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if got := replay(t, path); !slices.Equal(got, []string{"after"}) {
		t.Fatalf("replayed %q, want [\"after\"]", got)
	}
}

func TestReplayRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	want := []string{"a", "", "hello", "world"}
	writeRecords(t, path, want...)
	size := fileSize(t, path)

	if got := replay(t, path); !slices.Equal(got, want) {
		t.Fatalf("replayed %q, want %q", got, want)
	}
	if got := fileSize(t, path); got != size {
		t.Fatalf("size = %d, want %d", got, size)
	}
}

func TestReplayMissingFile(t *testing.T) {
	if got := replay(t, filepath.Join(t.TempDir(), "missing.log")); len(got) != 0 {
		t.Fatalf("replayed %q, want none", got)
	}
}

func TestReplayStopsAtCorruptRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	writeRecords(t, path, "one", "two", "three")

	// Flip one bit in the payload of the second record.
	b := readFile(t, path)
	second := recHeader + len("one")
	b[second+recHeader] ^= 1
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}

	if got := replay(t, path); !slices.Equal(got, []string{"one"}) {
		t.Fatalf("replayed %q, want [one]", got)
	}
	if got := fileSize(t, path); got != int64(second) {
		t.Fatalf("size = %d, want %d", got, second)
	}
}

func TestReplayStopsAtOversizedLength(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	writeRecords(t, path, "one")
	size := fileSize(t, path)

	hdr := make([]byte, recHeader)
	binary.LittleEndian.PutUint32(hdr[4:8], 0xFFFFFFFF)
	appendRaw(t, path, hdr)

	if got := replay(t, path); !slices.Equal(got, []string{"one"}) {
		t.Fatalf("replayed %q, want [one]", got)
	}
	if got := fileSize(t, path); got != size {
		t.Fatalf("size = %d, want %d", got, size)
	}
}

func TestReplayReturnsApplyError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	writeRecords(t, path, "one", "two")
	size := fileSize(t, path)

	errApply := errors.New("apply failed")
	if err := Replay(path, func([]byte) error { return errApply }); !errors.Is(err, errApply) {
		t.Fatalf("err = %v, want %v", err, errApply)
	}
	if got := fileSize(t, path); got != size {
		t.Fatalf("size = %d, want %d", got, size)
	}
}

// TestReplayTornWrite writes 100 records followed by the first half of a
// 101st, as a crash mid-write would leave them.
func TestReplayTornWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")

	var want []string
	var size int64
	for i := range 100 {
		p := fmt.Sprintf("record-%03d", i)
		want = append(want, p)
		size += int64(recHeader + len(p))
	}
	writeRecords(t, path, want...)

	torn := encodeRecord(recFull, []byte("record-100"))
	appendRaw(t, path, torn[:len(torn)/2])

	if got := replay(t, path); !slices.Equal(got, want) {
		t.Fatalf("replayed %d records, want %d", len(got), len(want))
	}
	if got := fileSize(t, path); got != size {
		t.Fatalf("size = %d, want %d", got, size)
	}

	// The recovered log must accept new records.
	writeRecords(t, path, "record-after")
	want = append(want, "record-after")
	if got := replay(t, path); !slices.Equal(got, want) {
		t.Fatalf("replayed %d records, want %d", len(got), len(want))
	}
}

// TestReplayTornAtEveryOffset truncates the final record at every length
// from one byte to one byte short of complete.
func TestReplayTornAtEveryOffset(t *testing.T) {
	last := encodeRecord(recFull, []byte("final record"))
	for cut := 1; cut < len(last); cut++ {
		path := filepath.Join(t.TempDir(), "wal.log")
		writeRecords(t, path, "one", "two")
		size := fileSize(t, path)
		appendRaw(t, path, last[:cut])

		if got := replay(t, path); !slices.Equal(got, []string{"one", "two"}) {
			t.Fatalf("cut %d: replayed %q, want [one two]", cut, got)
		}
		if got := fileSize(t, path); got != size {
			t.Fatalf("cut %d: size = %d, want %d", cut, got, size)
		}
	}
}

// writeRecords appends payloads to the WAL at path, creating it if needed.
func writeRecords(t *testing.T, path string, payloads ...string) {
	t.Helper()
	l, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range payloads {
		if err := l.Append([]byte(p), false); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
}

// replay returns the payloads that Replay passes to apply.
func TestSync(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	l, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"a", "b"} {
		if err := l.Append([]byte(p), false); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if got := replay(t, path); len(got) != 2 || got[1] != "b" {
		t.Fatalf("replay after Sync = %q, want [a b]", got)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if err := l.Sync(); err == nil {
		t.Fatal("Sync after Close succeeded")
	}
}

func replay(t *testing.T, path string) []string {
	t.Helper()
	var got []string
	err := Replay(path, func(p []byte) error {
		got = append(got, string(p))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// appendRaw writes b to the end of the file at path, bypassing the WAL.
func appendRaw(t *testing.T, path string, b []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}
