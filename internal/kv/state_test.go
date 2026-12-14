package kv

import (
	"errors"
	"testing"

	"github.com/Vishwa173/Atlas/internal/storage"
)

func openDB(t *testing.T, dir string) *storage.DB {
	t.Helper()
	db, err := storage.Open(dir, storage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func openStateMachine(t *testing.T, db *storage.DB) *stateMachine {
	t.Helper()
	sm, err := newStateMachine(db)
	if err != nil {
		t.Fatal(err)
	}
	return sm
}

func put(client, seq uint64, key, value string) []byte {
	return encodeOp(Op{Kind: OpPut, ClientID: client, Seq: seq, Key: []byte(key), Value: []byte(value)})
}

func del(client, seq uint64, key string) []byte {
	return encodeOp(Op{Kind: OpDelete, ClientID: client, Seq: seq, Key: []byte(key)})
}

func appendOp(client, seq uint64, key, value string) []byte {
	return encodeOp(Op{Kind: OpAppend, ClientID: client, Seq: seq, Key: []byte(key), Value: []byte(value)})
}

func get(client, seq uint64, key string) []byte {
	return encodeOp(Op{Kind: OpGet, ClientID: client, Seq: seq, Key: []byte(key)})
}

// mustApply applies cmd at the next index and returns its result.
func mustApply(t *testing.T, sm *stateMachine, cmd []byte) Result {
	t.Helper()
	r, err := sm.apply(sm.applied+1, cmd)
	if err != nil {
		t.Fatalf("apply at %d: %v", sm.applied+1, err)
	}
	return r
}

func checkGet(t *testing.T, sm *stateMachine, key, want string) {
	t.Helper()
	r := mustApply(t, sm, get(99, 1, key))
	if r.Err != nil || string(r.Value) != want {
		t.Fatalf("Get(%q) = %q, %v; want %q", key, r.Value, r.Err, want)
	}
}

func checkNoKey(t *testing.T, sm *stateMachine, key string) {
	t.Helper()
	if r := mustApply(t, sm, get(99, 1, key)); !errors.Is(r.Err, ErrNoKey) {
		t.Fatalf("Get(%q) = %q, %v; want ErrNoKey", key, r.Value, r.Err)
	}
}

func TestStateMachineOps(t *testing.T) {
	sm := openStateMachine(t, openDB(t, t.TempDir()))
	checkNoKey(t, sm, "a")
	mustApply(t, sm, nil)
	mustApply(t, sm, put(1, 1, "a", "1"))
	checkGet(t, sm, "a", "1")
	mustApply(t, sm, put(1, 2, "a", "2"))
	checkGet(t, sm, "a", "2")
	mustApply(t, sm, del(1, 3, "a"))
	checkNoKey(t, sm, "a")
	mustApply(t, sm, put(2, 1, "", "empty key"))
	checkGet(t, sm, "", "empty key")
	if sm.applied != 10 {
		t.Fatalf("applied = %d, want 10", sm.applied)
	}
}

func TestStateMachineSkipsDuplicates(t *testing.T) {
	sm := openStateMachine(t, openDB(t, t.TempDir()))
	mustApply(t, sm, put(1, 1, "x", "1"))
	mustApply(t, sm, put(1, 2, "x", "2"))
	mustApply(t, sm, put(1, 1, "x", "1"))
	mustApply(t, sm, put(1, 2, "x", "stale retry"))
	checkGet(t, sm, "x", "2")

	mustApply(t, sm, put(2, 1, "x", "other client"))
	checkGet(t, sm, "x", "other client")
	mustApply(t, sm, del(1, 2, "x"))
	checkGet(t, sm, "x", "other client")
}

func TestStateMachineAppend(t *testing.T) {
	sm := openStateMachine(t, openDB(t, t.TempDir()))
	mustApply(t, sm, appendOp(1, 1, "x", "a"))
	mustApply(t, sm, appendOp(1, 2, "x", "b"))
	mustApply(t, sm, appendOp(1, 2, "x", "b"))
	mustApply(t, sm, appendOp(2, 1, "x", "c"))
	checkGet(t, sm, "x", "abc")
	mustApply(t, sm, del(1, 3, "x"))
	mustApply(t, sm, appendOp(1, 4, "x", "d"))
	checkGet(t, sm, "x", "d")
}

func TestStateMachineGetsAreNotDeduplicated(t *testing.T) {
	sm := openStateMachine(t, openDB(t, t.TempDir()))
	mustApply(t, sm, put(1, 1, "x", "1"))
	if r := mustApply(t, sm, get(2, 1, "x")); string(r.Value) != "1" {
		t.Fatalf("Get = %q, want 1", r.Value)
	}
	mustApply(t, sm, put(1, 2, "x", "2"))
	if r := mustApply(t, sm, get(2, 1, "x")); string(r.Value) != "2" {
		t.Fatalf("retried Get = %q, want the current value 2", r.Value)
	}
}

func TestStateMachineRejectsReservedKeys(t *testing.T) {
	sm := openStateMachine(t, openDB(t, t.TempDir()))
	mustApply(t, sm, put(1, 1, "a", "1"))
	for _, cmd := range [][]byte{
		put(1, 2, appliedKey, "x"),
		del(1, 3, string(clientKey(1))),
		get(1, 4, appliedKey),
	} {
		if r := mustApply(t, sm, cmd); !errors.Is(r.Err, ErrReservedKey) {
			t.Fatalf("result %+v, want ErrReservedKey", r)
		}
	}
	sm2 := openStateMachine(t, sm.db)
	if sm2.applied != 1 || sm2.lastSeq[1] != 1 {
		t.Fatalf("state changed by reserved-key ops: applied %d, lastSeq %v", sm2.applied, sm2.lastSeq)
	}
}

func TestStateMachineRejectsGapsAndBadCommands(t *testing.T) {
	sm := openStateMachine(t, openDB(t, t.TempDir()))
	mustApply(t, sm, put(1, 1, "a", "1"))
	if _, err := sm.apply(3, put(1, 2, "a", "2")); err == nil {
		t.Fatal("apply after a gap succeeded")
	}
	if _, err := sm.apply(2, []byte{0xff}); !errors.Is(err, errBadOp) {
		t.Fatalf("apply of a malformed command: %v, want errBadOp", err)
	}
	if sm.applied != 1 {
		t.Fatalf("applied = %d after failed applies, want 1", sm.applied)
	}
}

func TestStateMachineRestart(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	sm := openStateMachine(t, db)
	log := [][]byte{
		nil,
		put(1, 1, "a", "1"),
		put(2, 1, "b", "1"),
		put(1, 2, "a", "2"),
		del(2, 2, "b"),
		get(1, 3, "a"),
	}
	for _, cmd := range log {
		mustApply(t, sm, cmd)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db = openDB(t, dir)
	defer db.Close()
	sm = openStateMachine(t, db)
	if sm.applied != 5 {
		t.Fatalf("applied after restart = %d, want 5 (the last write)", sm.applied)
	}
	if sm.lastSeq[1] != 2 || sm.lastSeq[2] != 2 || len(sm.lastSeq) != 2 {
		t.Fatalf("lastSeq after restart = %v", sm.lastSeq)
	}

	// Raft replays the whole log after a restart.
	for i, cmd := range log {
		if _, err := sm.apply(uint64(i+1), cmd); err != nil {
			t.Fatalf("replaying entry %d: %v", i+1, err)
		}
	}
	checkGet(t, sm, "a", "2")
	checkNoKey(t, sm, "b")

	mustApply(t, sm, put(1, 2, "a", "retry from before the restart"))
	checkGet(t, sm, "a", "2")
	mustApply(t, sm, put(1, 3, "a", "3"))
	checkGet(t, sm, "a", "3")
}

// TestStateMachineCheckpoint applies entries that change nothing after the
// last write, so the stored applied index trails the real one, and checks
// that checkpoint stores the real one: a restart then resumes after it.
func TestStateMachineCheckpoint(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	sm := openStateMachine(t, db)
	mustApply(t, sm, put(1, 1, "a", "1")) // 1
	mustApply(t, sm, nil)                 // 2: a no-op
	mustApply(t, sm, get(1, 2, "a"))      // 3
	mustApply(t, sm, put(1, 1, "a", "x")) // 4: a duplicate

	index, err := sm.checkpoint()
	if err != nil || index != 4 {
		t.Fatalf("checkpoint = %d, %v; want 4", index, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db = openDB(t, dir)
	defer db.Close()
	sm = openStateMachine(t, db)
	if sm.applied != 4 {
		t.Fatalf("applied after restart = %d, want 4", sm.applied)
	}
	// A log compacted through 4 delivers 5 next.
	if _, err := sm.apply(5, put(1, 2, "a", "2")); err != nil {
		t.Fatal(err)
	}
	checkGet(t, sm, "a", "2")
}

func TestStateMachineRejectsBadStoredState(t *testing.T) {
	for name, kv := range map[string][2]string{
		"short applied index": {appliedKey, "1234"},
		"short client seq":    {string(clientKey(1)), "1"},
		"short client key":    {clientPrefix + "abc", "12345678"},
	} {
		db := openDB(t, t.TempDir())
		if err := db.Put([]byte(kv[0]), []byte(kv[1])); err != nil {
			t.Fatal(err)
		}
		if _, err := newStateMachine(db); !errors.Is(err, errBadState) {
			t.Errorf("%s: newStateMachine: %v, want errBadState", name, err)
		}
		db.Close()
	}
}
