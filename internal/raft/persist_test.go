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

// compactScript saves persistScript, compacts through entry 3, then saves
// more; want is what it leaves.
var compactScript = struct {
	state HardState
	log   []Entry // passed to Compact
	after []Update
	want  []Entry
}{
	state: persistScript.state,
	log:   append([]Entry{{Index: 3, Term: 2}}, entriesFrom(4, 2)...),
	after: []Update{
		{Entries: entriesFrom(5, 3, 3)},
		{State: &HardState{Term: 4, VotedFor: 1}, Entries: entriesFrom(6, 4)}, // replaces 6
	},
	want: append([]Entry{{Index: 3, Term: 2}}, entriesFrom(4, 2, 3, 4)...),
}

func runCompactScript(t *testing.T, p Persister) {
	t.Helper()
	for _, u := range persistScript.updates {
		if err := p.Save(u); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Compact(compactScript.state, compactScript.log); err != nil {
		t.Fatal(err)
	}
	for _, u := range compactScript.after {
		if err := p.Save(u); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMemPersisterCompact(t *testing.T) {
	p := NewMemPersister()
	runCompactScript(t, p)
	checkLoad(t, p, HardState{Term: 4, VotedFor: 1}, compactScript.want)
}

func TestFilePersisterCompact(t *testing.T) {
	dir := t.TempDir()
	p, err := OpenFilePersister(dir)
	if err != nil {
		t.Fatal(err)
	}
	p.Load()
	runCompactScript(t, p)
	// No Close: the node crashed.
	p2, err := OpenFilePersister(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Close()
	checkLoad(t, p2, HardState{Term: 4, VotedFor: 1}, compactScript.want)
	if _, err := os.Stat(filepath.Join(dir, "raft.log.tmp")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("raft.log.tmp left behind: %v", err)
	}
	p.Close()
}

func TestFilePersisterCompactShrinks(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "raft.log")
	p, err := OpenFilePersister(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	p.Load()
	log := []Entry{{}}
	for i := uint64(1); i <= 1000; i++ {
		e := Entry{Index: i, Term: 1, Command: bytes.Repeat([]byte{'v'}, 100)}
		log = append(log, e)
		if err := p.Save(Update{Entries: []Entry{e}}); err != nil {
			t.Fatal(err)
		}
	}
	before := fileSize(t, path)

	kept := append([]Entry{{Index: 990, Term: 1}}, log[991:]...)
	if err := p.Compact(HardState{Term: 1, VotedFor: 0}, kept); err != nil {
		t.Fatal(err)
	}
	after := fileSize(t, path)
	t.Logf("raft.log: %d bytes before, %d after compacting through 990", before, after)
	if after*50 > before {
		t.Fatalf("raft.log is %d bytes after compaction, was %d", after, before)
	}
	// Updates after Compact go to the new file.
	if err := p.Save(Update{Entries: []Entry{{Index: 1001, Term: 1}}}); err != nil {
		t.Fatal(err)
	}
	if fileSize(t, path) <= after {
		t.Fatal("Save after Compact did not grow the new file")
	}
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Size()
}

// TestFilePersisterCrashBeforeRename leaves a complete raft.log.tmp next to
// raft.log, as a Compact interrupted before its rename would. Recovery must
// use raft.log and discard the temporary file.
func TestFilePersisterCrashBeforeRename(t *testing.T) {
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
	p.Close()
	var tmp []byte
	for _, rec := range encodeCompacted(compactScript.state, compactScript.log) {
		tmp = append(tmp, wal.Encode(rec)...)
	}
	if err := os.WriteFile(filepath.Join(dir, "raft.log.tmp"), tmp, 0o644); err != nil {
		t.Fatal(err)
	}

	p, err = OpenFilePersister(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	checkLoad(t, p, persistScript.state, persistScript.log)
	if _, err := os.Stat(filepath.Join(dir, "raft.log.tmp")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("raft.log.tmp not removed: %v", err)
	}
}

func TestEncodeCompactedSplitsEntries(t *testing.T) {
	log := []Entry{{Index: 10, Term: 1}}
	for i := uint64(11); i <= 40; i++ {
		log = append(log, Entry{Index: i, Term: 1, Command: make([]byte, maxEntriesRecordBytes/10)})
	}
	payloads := encodeCompacted(HardState{Term: 1, VotedFor: none}, log)
	// State, base, then 30 entries at about 9 per record.
	if len(payloads) < 2+3 {
		t.Fatalf("%d payloads, want the entries split over several records", len(payloads))
	}
	r := newRestored()
	for _, p := range payloads {
		if len(p) > maxEntriesRecordBytes+1024 {
			t.Fatalf("payload of %d bytes", len(p))
		}
		if err := r.apply(p); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(r.log, log) {
		t.Fatal("restored log differs")
	}
}

func TestRestoredBase(t *testing.T) {
	r := newRestored()
	for _, u := range []Update{{Entries: entriesFrom(1, 1, 1, 2, 2, 3)}} {
		if err := r.apply(encodeUpdate(u)[0]); err != nil {
			t.Fatal(err)
		}
	}
	steps := []struct {
		name    string
		payload []byte
		want    []Entry
	}{
		{"base on a held entry keeps the rest", uvarintRecord(recordBase, 3, 2),
			append([]Entry{{Index: 3, Term: 2}}, entriesFrom(4, 2, 3)...)},
		{"same base again changes nothing", uvarintRecord(recordBase, 3, 2),
			append([]Entry{{Index: 3, Term: 2}}, entriesFrom(4, 2, 3)...)},
		{"entries right after the base", encodeUpdate(Update{Entries: entriesFrom(4, 3)})[0],
			append([]Entry{{Index: 3, Term: 2}}, entriesFrom(4, 3)...)},
		{"base past the log empties it", uvarintRecord(recordBase, 9, 4),
			[]Entry{{Index: 9, Term: 4}}},
		{"entries after a bare base", encodeUpdate(Update{Entries: entriesFrom(10, 4)})[0],
			append([]Entry{{Index: 9, Term: 4}}, entriesFrom(10, 4)...)},
		{"base on a different term empties it", uvarintRecord(recordBase, 10, 5),
			[]Entry{{Index: 10, Term: 5}}},
	}
	for _, s := range steps {
		if err := r.apply(s.payload); err != nil {
			t.Fatalf("%s: %v", s.name, err)
		}
		if !reflect.DeepEqual(r.log, s.want) {
			t.Fatalf("%s: log = %+v, want %+v", s.name, r.log, s.want)
		}
	}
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
		{"gap after log", encodeUpdate(Update{Entries: entriesFrom(6, 2)})[0]},
		{"indexes not contiguous", encodeUpdate(Update{Entries: []Entry{entry(1, 1, false), entry(3, 1, false)}})[0]},
		{"term decreases", encodeUpdate(Update{Entries: entriesFrom(3, 3, 2)})[0]},
		{"term below previous entry", encodeUpdate(Update{Entries: entriesFrom(3, 1)})[0]},
		{"command longer than payload", []byte{recordEntries, 1, 1, 1, 9, 'a'}},
		{"base truncated", []byte{recordBase, 3}},
		{"base trailing bytes", append(uvarintRecord(recordBase, 3, 2), 0)},
		{"base before the base", uvarintRecord(recordBase, 1, 2)},
		{"base term below the base's", uvarintRecord(recordBase, 4, 1)},
		{"base index again in another term", uvarintRecord(recordBase, 2, 3)},
		{"entries at the base", encodeUpdate(Update{Entries: entriesFrom(2, 2)})[0]},
		{"entries before the base", encodeUpdate(Update{Entries: entriesFrom(1, 2)})[0]},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newRestored()
			// Start from base 2 in term 2 and entries 3..4 in term 2.
			if err := r.apply(encodeUpdate(Update{Entries: entriesFrom(1, 2, 2, 2, 2)})[0]); err != nil {
				t.Fatal(err)
			}
			if err := r.apply(uvarintRecord(recordBase, 2, 2)); err != nil {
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
// votes, appends, conflicts that replace a suffix, and compactions) and
// compares what a restart recovers with a model kept in memory, reopening
// the file often.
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
	compactions := 0
	for step := range 2000 {
		base, last := log[0].Index, log[len(log)-1].Index
		if last > base && rng.IntN(20) == 0 {
			// Compact through a random entry.
			index := base + 1 + uint64(rng.IntN(int(last-base)))
			log = append([]Entry{{Index: index, Term: log[index-base].Term}}, log[index-base+1:]...)
			if err := mem.Compact(state, log); err != nil {
				t.Fatal(err)
			}
			if err := file.Compact(state, log); err != nil {
				t.Fatal(err)
			}
			compactions++
			continue
		}
		var u Update
		switch rng.IntN(4) {
		case 0:
			state.Term++
			state.VotedFor = rng.IntN(6) - 1
			s := state
			u.State = &s
		default:
			// Replace from a random point in the last few entries after the
			// base, or append.
			first := last + 1
			if last > base && rng.IntN(3) == 0 {
				first = last - uint64(rng.IntN(int(min(last-base, 5)))) // base < first <= last
			}
			n := 1 + rng.IntN(4)
			term := max(log[first-1-base].Term, state.Term)
			for i := range n {
				u.Entries = append(u.Entries, entry(first+uint64(i), term, rng.IntN(5) == 0))
			}
			log = append(log[:first-base], u.Entries...)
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
	if compactions == 0 {
		t.Fatal("no compactions")
	}
}
