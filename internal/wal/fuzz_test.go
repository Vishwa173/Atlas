package wal

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// FuzzReplay checks that Replay never panics on an arbitrary log file,
// delivers exactly the leading run of intact records, truncates the file to
// end after them, and leaves a log that replays identically.
func FuzzReplay(f *testing.F) {
	var log []byte
	for _, p := range []string{"", "a", "hello", string(bytes.Repeat([]byte("x"), 300))} {
		log = append(log, encodeRecord(recFull, []byte(p))...)
		f.Add(bytes.Clone(log))
	}
	f.Add(append(bytes.Clone(log), encodeRecord(2, []byte("bad type"))...))
	f.Add(log[:len(log)-1])
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, data []byte) {
		path := filepath.Join(t.TempDir(), "000001.log")
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		replayAll := func() [][]byte {
			var payloads [][]byte
			err := Replay(path, func(p []byte) error {
				payloads = append(payloads, bytes.Clone(p))
				return nil
			})
			if err != nil {
				t.Fatalf("Replay: %v", err)
			}
			return payloads
		}

		payloads := replayAll()
		var valid []byte
		for _, p := range payloads {
			valid = append(valid, encodeRecord(recFull, p)...)
		}
		if !bytes.HasPrefix(data, valid) {
			t.Fatalf("delivered records are not a prefix of the file")
		}
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, valid) {
			t.Fatalf("file is %d bytes after replay, want %d", len(got), len(valid))
		}
		if again := replayAll(); !reflect.DeepEqual(again, payloads) {
			t.Fatalf("second replay delivered %d records, first %d", len(again), len(payloads))
		}
	})
}
