package raft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/Vishwa173/Atlas/internal/wal"
)

// entry returns an entry with a command derived from its index, or a no-op
// if noop is set.
func entry(index, term uint64, noop bool) Entry {
	e := Entry{Index: index, Term: term}
	if !noop {
		e.Command = []byte{byte(index), byte(index >> 8), 'x'}
	}
	return e
}

func entriesFrom(first uint64, terms ...uint64) []Entry {
	var es []Entry
	for i, term := range terms {
		es = append(es, entry(first+uint64(i), term, false))
	}
	return es
}

func checkLoad(t *testing.T, p Persister, wantState HardState, wantLog []Entry) {
	t.Helper()
	state, log, err := p.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if state != wantState {
		t.Fatalf("state = %+v, want %+v", state, wantState)
	}
	if !reflect.DeepEqual(log, wantLog) {
		t.Fatalf("log = %+v\nwant %+v", log, wantLog)
	}
}

func TestPersisterEmpty(t *testing.T) {
	checkLoad(t, NewMemPersister(), HardState{VotedFor: none}, []Entry{{}})

	p, err := OpenFilePersister(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	checkLoad(t, p, HardState{VotedFor: none}, []Entry{{}})
}

// persistScript is a sequence of updates and the state they leave.
var persistScript = struct {
	updates []Update
	state   HardState
	log     []Entry
}{
	updates: []Update{
		{State: &HardState{Term: 1, VotedFor: 0}},
		{Entries: []Entry{entry(1, 1, true), entry(2, 1, false), entry(3, 1, false)}},
		{State: &HardState{Term: 2, VotedFor: none}},
		{State: &HardState{Term: 2, VotedFor: 2}, Entries: entriesFrom(2, 2, 2)}, // replaces 2..3
		{Entries: entriesFrom(4, 2)},                                             // appends
		{State: &HardState{Term: 3, VotedFor: none}},
	},
	state: HardState{Term: 3, VotedFor: none},
	log:   append([]Entry{{}, entry(1, 1, true)}, entriesFrom(2, 2, 2, 2)...),
}

func TestMemPersisterRoundTrip(t *testing.T) {
	p := NewMemPersister()
	for _, u := range persistScript.updates {
		if err := p.Save(u); err != nil {
			t.Fatal(err)
		}
	}
	checkLoad(t, p, persistScript.state, persistScript.log)
	// Loading again, as a second restart would, gives the same result.
	checkLoad(t, p, persistScript.state, persistScript.log)
}

func TestFilePersisterReopen(t *testing.T) {
	dir := t.TempDir()
	p, err := OpenFilePersister(dir)
	if err != nil {
		t.Fatal(err)
	}
	p.Load()
	for _, u := range persistScript.updates {
		if err := p.Save(u); err != nil {
			t.Fatal(err)
		}
	}
	// No Close: the node crashed. Save already synced every update.
	p2, err := OpenFilePersister(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Close()
	checkLoad(t, p2, persistScript.state, persistScript.log)
	if _, _, err := p2.Load(); err == nil {
		t.Fatal("second Load succeeded")
	}
	p.Close()
}

func TestFilePersisterTornUpdate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "raft.log")
	p, err := OpenFilePersister(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Save(Update{State: &HardState{Term: 1, VotedFor: 0}, Entries: entriesFrom(1, 1, 1)}); err != nil {
		t.Fatal(err)
	}
	p.Close()
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	// A crash during the next Save leaves its state record and part of its
	// entries record: recovery keeps the new term but not the torn entries.
	recs := encodeUpdate(Update{State: &HardState{Term: 2, VotedFor: 1}, Entries: entriesFrom(2, 2, 2)})
	stateRec, entriesRec := wal.Encode(recs[0]), wal.Encode(recs[1])
	torn := slices.Concat(before, stateRec, entriesRec[:len(entriesRec)-3])
	if err := os.WriteFile(path, torn, 0o644); err != nil {
		t.Fatal(err)
	}
	p, err = OpenFilePersister(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	checkLoad(t, p, HardState{Term: 2, VotedFor: 1}, append([]Entry{{}}, entriesFrom(1, 1, 1)...))

	// The torn bytes are gone, so later updates follow the last good record.
	if err := p.Save(Update{Entries: entriesFrom(3, 2)}); err != nil {
		t.Fatal(err)
	}
	p.Close()
	p, err = OpenFilePersister(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	checkLoad(t, p, HardState{Term: 2, VotedFor: 1}, append([]Entry{{}}, entriesFrom(1, 1, 1, 2)...))
}

func TestRestoredRejectsBadRecords(t *testing.T) {
	good := encodeUpdate(Update{Entries: entriesFrom(1, 1, 1)})[0]
	cases := []struct {
		name    string
		payload []byte
	}{
		{"empty", nil},
		{"unknown kind", []byte{9, 1}},
		{"state truncated", []byte{recordState, 5}},
		{"state trailing bytes", []byte{recordState, 5, 1, 0}},
		{"vote out of range", uvarintRecord(recordState, 5, maxNodes+1)},
		{"zero entries", []byte{recordEntries, 0}},
		{"count beyond payload", []byte{recordEntries, 50, 1, 1, 0}},
		{"entries truncated", good[:len(good)-1]},
		{"entries trailing bytes", append(bytes.Clone(good), 0)},
		{"index 0", encodeUpdate(Update{Entries: entriesFrom(0, 1)})[0]},
		{"gap after log", encodeUpdate(Update{Entries: entriesFrom(4, 1)})[0]},
		{"indexes not contiguous", encodeUpdate(Update{Entries: []Entry{entry(1, 1, false), entry(3, 1, false)}})[0]},
		{"term decreases", encodeUpdate(Update{Entries: entriesFrom(1, 2, 1)})[0]},
		{"term below previous entry", encodeUpdate(Update{Entries: entriesFrom(3, 1)})[0]},
		{"command longer than payload", []byte{recordEntries, 1, 1, 1, 9, 'a'}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newRestored()
			// Start from entries 1..2 in term 2.
			if err := r.apply(encodeUpdate(Update{Entries: entriesFrom(1, 2, 2)})[0]); err != nil {
				t.Fatal(err)
			}
			before := slices.Clone(r.log)
			if err := r.apply(tc.payload); !errors.Is(err, errBadRecord) {
				t.Fatalf("apply = %v, want errBadRecord", err)
			}
			if !reflect.DeepEqual(r.log, before) || r.state != (HardState{VotedFor: none}) {
				t.Fatalf("rejected record changed state: %+v %+v", r.state, r.log)
			}
		})
	}
}

// uvarintRecord returns kind followed by each value as a uvarint.
func uvarintRecord(kind byte, vals ...uint64) []byte {
	p := []byte{kind}
	for _, v := range vals {
		p = binary.AppendUvarint(p, v)
	}
	return p
}

// TestPersisterModel saves random updates shaped like Raft's (term changes,
// votes, appends, and conflicts that replace a suffix) and compares what a
// restart recovers with a model kept in memory, reopening the file often.
func TestPersisterModel(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	dir := t.TempDir()
	mem := NewMemPersister()
	file, err := OpenFilePersister(dir)
	if err != nil {
		t.Fatal(err)
	}
	file.Load()

	state := HardState{VotedFor: none}
	log := []Entry{{}}
	for step := range 2000 {
		var u Update
		switch rng.IntN(4) {
		case 0:
			state.Term++
			state.VotedFor = rng.IntN(6) - 1
			s := state
			u.State = &s
		default:
			// Replace from a random point in the last few entries, or append.
			last := uint64(len(log) - 1)
			first := last + 1
			if last > 0 && rng.IntN(3) == 0 {
				first = last - uint64(rng.IntN(int(min(last, 5)))) // 1 <= first <= last
			}
			n := 1 + rng.IntN(4)
			term := max(log[first-1].Term, state.Term)
			for i := range n {
				u.Entries = append(u.Entries, entry(first+uint64(i), term, rng.IntN(5) == 0))
			}
			log = append(log[:first], u.Entries...)
		}
		if err := mem.Save(u); err != nil {
			t.Fatal(err)
		}
		if err := file.Save(u); err != nil {
			t.Fatal(err)
		}
		if step%97 == 0 {
			file.Close()
			if file, err = OpenFilePersister(dir); err != nil {
				t.Fatal(err)
			}
			checkLoad(t, file, state, log)
		}
	}
	file.Close()
	checkLoad(t, mem, state, log)
}
