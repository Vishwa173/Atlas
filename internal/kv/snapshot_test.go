package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Vishwa173/Atlas/internal/storage"
)

// dbContents returns every key-value pair in db, reserved keys included.
func dbContents(t *testing.T, db *storage.DB) map[string]string {
	t.Helper()
	m := map[string]string{}
	it, err := db.NewIterator(storage.Range{})
	if err != nil {
		t.Fatal(err)
	}
	for ok := it.First(); ok; ok = it.Next() {
		m[string(it.Key())] = string(it.Value())
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	return m
}

// receivingServer returns a Server with only what receiving and installing
// a snapshot needs: a DB in dir holding one key, "stale".
func receivingServer(t *testing.T) *Server {
	t.Helper()
	s := &Server{dir: filepath.Join(t.TempDir(), "db")}
	db, err := storage.Open(s.dir, s.opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("stale"), []byte("x")); err != nil {
		t.Fatal(err)
	}
	s.db = db
	t.Cleanup(func() { s.db.Close() })
	return s
}

// TestSnapshotRoundTrip reads a DB larger than one chunk as a snapshot,
// feeds the chunks to another server and installs it there, and checks
// that the new DB holds exactly the source's pairs, client table included,
// with the applied index the snapshot was sent for.
func TestSnapshotRoundTrip(t *testing.T) {
	src, err := storage.Open(t.TempDir(), storage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	value := bytes.Repeat([]byte("v"), 8<<10)
	for i := range 300 {
		if err := src.Put(fmt.Appendf(nil, "key%03d", i), value); err != nil {
			t.Fatal(err)
		}
	}
	if err := src.Delete([]byte("key007")); err != nil {
		t.Fatal(err)
	}
	if err := src.Put(clientKey(7), binary.BigEndian.AppendUint64(nil, 12)); err != nil {
		t.Fatal(err)
	}
	// The source's stored applied index may trail the snapshot's; the
	// receiver must store the snapshot's.
	if err := src.Put([]byte(appliedKey), binary.BigEndian.AppendUint64(nil, 30)); err != nil {
		t.Fatal(err)
	}
	want := dbContents(t, src)
	want[appliedKey] = string(binary.BigEndian.AppendUint64(nil, 42))

	r, err := newSnapshotReader(src, 42)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	// Writes after the snapshot is taken are not part of it.
	if err := src.Put([]byte("later"), []byte("x")); err != nil {
		t.Fatal(err)
	}

	s := receivingServer(t)
	var chunks int
	for done := false; !done; chunks++ {
		var data []byte
		if data, done, err = r.Next(); err != nil {
			t.Fatal(err)
		}
		if err := s.receiveChunk(42, uint64(chunks), data, done); err != nil {
			t.Fatalf("chunk %d: %v", chunks, err)
		}
	}
	if chunks < 3 {
		t.Fatalf("snapshot of %d KiB sent in %d chunks, want at least 3", 300*8, chunks)
	}
	if err := s.installSnapshot(42); err != nil {
		t.Fatal(err)
	}

	got := dbContents(t, s.db)
	if len(got) != len(want) {
		t.Fatalf("installed DB holds %d pairs, want %d", len(got), len(want))
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("installed DB holds %q = %d bytes, want %d", k, len(got[k]), len(v))
		}
	}
	if s.sm.applied != 42 || s.sm.lastSeq[7] != 12 {
		t.Fatalf("state machine applied %d, client 7 at seq %d; want 42 and 12", s.sm.applied, s.sm.lastSeq[7])
	}
	for _, d := range []string{s.dir + ".snap", s.dir + ".old"} {
		if exists(d) {
			t.Fatalf("%s left behind", filepath.Base(d))
		}
	}

	// The installed DB survives a reopen.
	if err := s.db.Close(); err != nil {
		t.Fatal(err)
	}
	if s.db, err = storage.Open(s.dir, s.opts); err != nil {
		t.Fatal(err)
	}
	if v, err := s.db.Get([]byte("key299")); err != nil || !bytes.Equal(v, value) {
		t.Fatalf("after reopen: key299 = %d bytes, %v", len(v), err)
	}
}

func TestReceiveChunkOrder(t *testing.T) {
	s := receivingServer(t)
	if err := s.receiveChunk(5, 1, nil, false); !errors.Is(err, errSnapshotChunk) {
		t.Fatalf("chunk 1 with nothing received: %v", err)
	}
	if err := s.receiveChunk(5, 0, nil, false); err != nil {
		t.Fatal(err)
	}
	if err := s.receiveChunk(5, 2, nil, false); !errors.Is(err, errSnapshotChunk) {
		t.Fatalf("chunk 2 after 0: %v", err)
	}
	// A misplaced chunk leaves the snapshot under way intact.
	if err := s.receiveChunk(5, 1, nil, false); err != nil {
		t.Fatalf("chunk 1 after a misplaced chunk: %v", err)
	}
	if err := s.receiveChunk(6, 1, nil, false); !errors.Is(err, errSnapshotChunk) {
		t.Fatalf("chunk of another snapshot: %v", err)
	}
	if err := s.installSnapshot(5); !errors.Is(err, errNoSnapshot) {
		t.Fatalf("install with no complete snapshot: %v", err)
	}

	// A new first chunk replaces a snapshot received in full.
	for _, idx := range []uint64{5, 6} {
		if err := s.receiveChunk(idx, 0, nil, true); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.installSnapshot(5); !errors.Is(err, errNoSnapshot) {
		t.Fatalf("install of a replaced snapshot: %v", err)
	}
	if err := s.receiveChunk(6, 1, nil, false); !errors.Is(err, errSnapshotChunk) {
		t.Fatalf("chunk after the last: %v", err)
	}
	if err := s.installSnapshot(6); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Get([]byte("stale")); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("stale key after install: %v", err)
	}
}

func TestDecodeChunk(t *testing.T) {
	var good []byte
	for _, s := range []string{"a", "1", "bb", ""} {
		good = binary.AppendUvarint(good, uint64(len(s)))
		good = append(good, s...)
	}
	b, err := decodeChunk(good)
	if err != nil || b.Count() != 2 {
		t.Fatalf("decodeChunk = %v pairs, %v; want 2", b, err)
	}
	for _, bad := range [][]byte{
		{1},              // key length with no key
		{1, 'a'},         // key with no value
		{1, 'a', 5, 'x'}, // value cut short
		{0x80},           // truncated uvarint
		{1, 'a', 0x80},   // truncated value length
	} {
		if _, err := decodeChunk(bad); !errors.Is(err, errBadChunk) {
			t.Fatalf("decodeChunk(%v) = %v, want errBadChunk", bad, err)
		}
	}
}

// TestRecoverSnapshotDirs sets up the directories a crash can leave around
// a swap and checks that recovery leaves only the right live DB.
func TestRecoverSnapshotDirs(t *testing.T) {
	cases := []struct {
		name string
		dirs []string // which of "", ".snap", ".old" exist, each marked with its name
		live string   // whose marker dir must hold afterwards
	}{
		{name: "no swap", dirs: []string{""}, live: ""},
		{name: "snapshot not installed", dirs: []string{"", ".snap"}, live: ""},
		{name: "crash after moving the old DB aside", dirs: []string{".snap", ".old"}, live: ".snap"},
		{name: "crash before removing the old DB", dirs: []string{"", ".old"}, live: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "db")
			for _, d := range tc.dirs {
				if err := os.MkdirAll(dir+d, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir+d, "marker"), []byte(d), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if err := recoverSnapshotDirs(dir); err != nil {
				t.Fatal(err)
			}
			if got, err := os.ReadFile(filepath.Join(dir, "marker")); err != nil || string(got) != tc.live {
				t.Fatalf("live DB is %q, %v; want %q", got, err, tc.live)
			}
			for _, d := range []string{".snap", ".old"} {
				if exists(dir + d) {
					t.Fatalf("%s left behind", d)
				}
			}
		})
	}
}

// TestSnapshotCatchUp disconnects a follower while the others write enough
// to compact their logs past it, several times over, so that on rejoining it
// can catch up only through a snapshot of several chunks. It then checks the
// follower holds every write, survives a restart, and can take over as
// leader with the client table it received intact.
func TestSnapshotCatchUp(t *testing.T) {
	c := newTestCluster(t, 3, Config{RequestTimeout: testRequestTimeout, CompactEntries: 20})
	ck := c.clerk()
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	if err := ck.Put(ctx, []byte("first"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	f := (c.leader() + 1) % c.n
	c.waitReplicas([]byte("first"), []byte("1"))
	c.disconnect(f)
	fLast := c.servers[f].Status().Applied

	value := strings.Repeat("v", 16<<10)
	const keys = 200
	for i := range keys {
		if err := ck.Put(ctx, fmt.Appendf(nil, "k%03d", i), []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	l := c.leader()
	if _, log, _ := c.persisters[l].Load(); log[0].Index <= fLast {
		t.Fatalf("leader's log starts after %d, which the follower holds", log[0].Index)
	}

	c.connect(f)
	c.waitReplicas(fmt.Appendf(nil, "k%03d", keys-1), []byte(value))
	if n := c.servers[f].Status().Snapshots; n == 0 {
		t.Fatal("follower caught up without a snapshot")
	}
	for i := range keys {
		if v, err := c.servers[f].LocalGet(fmt.Appendf(nil, "k%03d", i)); err != nil || string(v) != value {
			t.Fatalf("follower: k%03d = %d bytes, %v", i, len(v), err)
		}
	}

	c.crash(f)
	c.start(f)
	if v, err := c.servers[f].LocalGet([]byte("first")); err != nil || string(v) != "1" {
		t.Fatalf("follower after restart: first = %q, %v", v, err)
	}

	// Depose every other leader so f leads for a while: a retry of a
	// write f learned of only through the snapshot must not apply twice.
	stop := make(chan struct{})
	done := make(chan []int)
	key := []byte("appends")
	go func() { done <- workload(t, c, key, 3, stop) }()
	for range 3 {
		time.Sleep(300 * time.Millisecond)
		if l := c.currentLeader(); l >= 0 && l != f {
			c.disconnect(l)
			time.Sleep(400 * time.Millisecond)
			c.connect(l)
		}
	}
	close(stop)
	counts := <-done
	if t.Failed() {
		return
	}
	checkAppends(t, finalValue(t, c, key), counts)
}

// TestSnapshotsUnderFaults runs clients while servers crash, restart and
// are cut off, with logs compacted every few entries, so servers often
// rejoin behind the leader's log and need snapshots, sometimes cut off
// part way. It then restarts the whole cluster and checks every append was
// applied exactly once, in order, on every server.
func TestSnapshotsUnderFaults(t *testing.T) {
	c := newTestCluster(t, 3, Config{RequestTimeout: testRequestTimeout, CompactEntries: 10})
	if !testing.Short() {
		c.setUnreliable(true)
	}
	key := []byte("k")
	stop := make(chan struct{})
	done := make(chan []int)
	go func() { done <- workload(t, c, key, 5, stop) }()
	for round := range 8 {
		i := (c.leader() + 1 + round%2) % c.n
		if round%2 == 0 {
			c.crash(i)
		} else {
			c.disconnect(i)
		}
		time.Sleep(time.Duration(300+round*50) * time.Millisecond)
		if round%2 == 0 {
			c.start(i)
		} else {
			c.connect(i)
		}
		time.Sleep(200 * time.Millisecond)
	}
	close(stop)
	counts := <-done
	if t.Failed() {
		return
	}
	c.setUnreliable(false)
	v := finalValue(t, c, key)
	checkAppends(t, v, counts)
	c.waitReplicas(key, v)

	snapshots := c.snapshotsInstalled()
	for i := range c.n {
		c.crash(i)
	}
	for i := range c.n {
		c.start(i)
	}
	checkAppends(t, finalValue(t, c, key), counts)
	c.waitReplicas(key, v)
	t.Logf("%d appends, %d snapshots installed", sum(counts), snapshots)
	if snapshots == 0 {
		t.Fatal("no server needed a snapshot")
	}
}
