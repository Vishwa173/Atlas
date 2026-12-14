package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/Vishwa173/Atlas/internal/wal"
)

// HardState is the part of a node's state, besides its log, that must
// survive a restart (Figure 2): the latest term it has seen and whom it voted
// for in that term.
type HardState struct {
	Term     uint64
	VotedFor int // none (-1) if no vote in Term
}

// Update is one durable change to a node's persistent state.
type Update struct {
	// State, if not nil, replaces the saved term and vote.
	State *HardState
	// Entries, if not empty, are contiguous and replace every saved entry at
	// or after Entries[0].Index, which must be at most one past the last
	// saved entry. Appending at the end replaces nothing; a follower
	// resolving a conflict replaces the entries it cut.
	Entries []Entry
}

// Persister keeps a node's HardState and log. Save and Compact must not
// return until the change is on stable storage: Raft acts on it, and replies
// to peers, as soon as they return.
type Persister interface {
	// Load returns the saved state. The log's first element is its base, the
	// last entry compacted away (Index 0 and Term 0 if none was), followed by
	// the entries after it. A node that never saved anything gets term 0, no
	// vote and a log holding only that zero base.
	Load() (HardState, []Entry, error)
	// Save durably applies u. If a crash interrupts it, recovery returns the
	// state before u, or that state with u.State applied but not u.Entries;
	// never the entries without the state, and never part of the entries.
	Save(u Update) error
	// Compact durably replaces everything saved with state and log, a log
	// laid out as Load returns it. If a crash interrupts it, recovery returns
	// either the state before Compact or the new one, never a mix.
	Compact(state HardState, log []Entry) error
}

// Record kinds: the first byte of every persisted payload.
const (
	recordState   = 1 // uvarint term | uvarint votedFor+1
	recordEntries = 2 // uvarint count | count × (uvarint index | uvarint term | uvarint len | command)
	recordBase    = 3 // uvarint index | uvarint term
)

// maxEntriesRecordBytes bounds the approximate size of one entries record
// written by Compact, which may hold a long log, so no record nears
// wal.MaxRecordSize. A record always holds at least one entry.
const maxEntriesRecordBytes = 1 << 20

var errBadRecord = errors.New("raft: corrupt persisted record")

// encodeUpdate returns the payloads for u: a state record, an entries
// record, or both, in that order.
func encodeUpdate(u Update) [][]byte {
	var payloads [][]byte
	if u.State != nil {
		p := []byte{recordState}
		p = binary.AppendUvarint(p, u.State.Term)
		p = binary.AppendUvarint(p, uint64(u.State.VotedFor+1))
		payloads = append(payloads, p)
	}
	if len(u.Entries) > 0 {
		p := []byte{recordEntries}
		p = binary.AppendUvarint(p, uint64(len(u.Entries)))
		for _, e := range u.Entries {
			p = binary.AppendUvarint(p, e.Index)
			p = binary.AppendUvarint(p, e.Term)
			p = binary.AppendUvarint(p, uint64(len(e.Command)))
			p = append(p, e.Command...)
		}
		payloads = append(payloads, p)
	}
	return payloads
}

// encodeCompacted returns the payloads that rebuild state and log from
// nothing: the state, the base, then the entries after it in records of
// about maxEntriesRecordBytes at most.
func encodeCompacted(state HardState, log []Entry) [][]byte {
	payloads := encodeUpdate(Update{State: &state})
	base := []byte{recordBase}
	base = binary.AppendUvarint(base, log[0].Index)
	base = binary.AppendUvarint(base, log[0].Term)
	payloads = append(payloads, base)
	for rest := log[1:]; len(rest) > 0; {
		n, size := 0, 0
		for n < len(rest) && (n == 0 || size+len(rest[n].Command)+entryOverhead <= maxEntriesRecordBytes) {
			size += len(rest[n].Command) + entryOverhead
			n++
		}
		payloads = append(payloads, encodeUpdate(Update{Entries: rest[:n]})...)
		rest = rest[n:]
	}
	return payloads
}

// restored accumulates persisted state while records are replayed in order.
type restored struct {
	state HardState
	log   []Entry // log[0] is the base, as in Raft.log
}

func newRestored() *restored {
	return &restored{state: HardState{VotedFor: none}, log: []Entry{{}}}
}

// apply decodes one payload and applies it. It rejects anything malformed,
// including entries that would leave a gap in the log or reach back to the
// base, without changing the state.
func (r *restored) apply(p []byte) error {
	if len(p) == 0 {
		return errBadRecord
	}
	d := decoder{buf: p[1:]}
	switch p[0] {
	case recordState:
		term, vote := d.uvarint(), d.uvarint()
		if d.err != nil || len(d.buf) != 0 || vote > uint64(maxNodes) {
			return errBadRecord
		}
		r.state = HardState{Term: term, VotedFor: int(vote) - 1}
		return nil
	case recordEntries:
		count := d.uvarint()
		if d.err != nil || count == 0 || count > uint64(len(d.buf)) {
			return errBadRecord
		}
		entries := make([]Entry, 0, count)
		for range count {
			e := Entry{Index: d.uvarint(), Term: d.uvarint()}
			if cmd := d.bytes(); len(cmd) > 0 {
				e.Command = cmd
			}
			if d.err != nil {
				return errBadRecord
			}
			if n := len(entries); n > 0 && (e.Index != entries[n-1].Index+1 || e.Term < entries[n-1].Term) {
				return errBadRecord
			}
			entries = append(entries, e)
		}
		base, first := r.log[0].Index, entries[0].Index
		if len(d.buf) != 0 || first <= base || first > r.last().Index+1 || entries[0].Term < r.log[first-1-base].Term {
			return errBadRecord
		}
		r.log = append(r.log[:first-base], entries...)
		return nil
	case recordBase:
		b := Entry{Index: d.uvarint(), Term: d.uvarint()}
		old := r.log[0]
		if d.err != nil || len(d.buf) != 0 || b.Index < old.Index || b.Term < old.Term ||
			b.Index == old.Index && b.Term != old.Term {
			return errBadRecord
		}
		// Keep the entries after the base only if the log holds the base
		// entry itself; by Log Matching they then follow it.
		var tail []Entry
		if b.Index <= r.last().Index && r.log[b.Index-old.Index].Term == b.Term {
			tail = r.log[b.Index-old.Index+1:]
		}
		r.log = append([]Entry{b}, tail...)
		return nil
	}
	return fmt.Errorf("%w: unknown kind %d", errBadRecord, p[0])
}

func (r *restored) last() Entry {
	return r.log[len(r.log)-1]
}

// maxNodes bounds the node ids a state record may name.
const maxNodes = 1 << 16

// decoder reads uvarints and length-prefixed byte strings from buf,
// recording the first error and returning zero values after it.
type decoder struct {
	buf []byte
	err error
}

func (d *decoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.buf)
	if n <= 0 {
		d.err = errBadRecord
		return 0
	}
	d.buf = d.buf[n:]
	return v
}

func (d *decoder) bytes() []byte {
	n := d.uvarint()
	if d.err != nil {
		return nil
	}
	if n > uint64(len(d.buf)) {
		d.err = errBadRecord
		return nil
	}
	b := slices.Clone(d.buf[:n])
	d.buf = d.buf[n:]
	return b
}

// MemPersister is a Persister held in memory, for tests. It stores encoded
// records and replays them on Load, so it runs the same codec as
// FilePersister. A node restarted on the same MemPersister sees exactly what
// it saved.
type MemPersister struct {
	mu      sync.Mutex
	records [][]byte
}

// NewMemPersister returns an empty MemPersister.
func NewMemPersister() *MemPersister {
	return &MemPersister{}
}

// Load replays every saved record.
func (m *MemPersister) Load() (HardState, []Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := newRestored()
	for _, p := range m.records {
		if err := r.apply(p); err != nil {
			return HardState{}, nil, err
		}
	}
	return r.state, r.log, nil
}

// Save appends u's records.
func (m *MemPersister) Save(u Update) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records = append(m.records, encodeUpdate(u)...)
	return nil
}

// Compact replaces every record with those that rebuild state and log.
func (m *MemPersister) Compact(state HardState, log []Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records = encodeCompacted(state, log)
	return nil
}

// FilePersister keeps a node's state in a single write-ahead log file,
// raft.log, in its directory. Compact rewrites the file through raft.log.tmp.
type FilePersister struct {
	path        string
	log         *wal.Log
	state       HardState
	initialLog  []Entry
	initialRead bool
}

// OpenFilePersister recovers the state saved in dir, discarding a record
// torn by a crash, and opens the log for further updates. A raft.log.tmp
// left by a Compact that crashed before replacing raft.log is removed.
func OpenFilePersister(dir string) (*FilePersister, error) {
	path := filepath.Join(dir, "raft.log")
	if err := removeIfExists(path + ".tmp"); err != nil {
		return nil, err
	}
	r := newRestored()
	if err := wal.Replay(path, r.apply); err != nil {
		return nil, err
	}
	l, err := wal.Open(path)
	if err != nil {
		return nil, err
	}
	return &FilePersister{path: path, log: l, state: r.state, initialLog: r.log}, nil
}

// Load returns the state recovered by OpenFilePersister. It may be called
// only once, before any Save: a node loads its state when it starts.
func (p *FilePersister) Load() (HardState, []Entry, error) {
	if p.initialRead {
		return HardState{}, nil, errors.New("raft: FilePersister loaded twice")
	}
	p.initialRead = true
	log := p.initialLog
	p.initialLog = nil
	return p.state, log, nil
}

// Save appends u's records, state first, and syncs once after the last. A
// crash can only tear the last record, so recovery keeps a prefix of u.
func (p *FilePersister) Save(u Update) error {
	payloads := encodeUpdate(u)
	for i, rec := range payloads {
		if err := p.log.Append(rec, i == len(payloads)-1); err != nil {
			return err
		}
	}
	return nil
}

// Compact writes state and log to raft.log.tmp, syncs it, and renames it
// over raft.log, syncing the directory so the rename is durable. A crash
// before the rename leaves raft.log as it was; the rename itself is atomic.
// Later updates are appended to the new file.
func (p *FilePersister) Compact(state HardState, log []Entry) error {
	tmp := p.path + ".tmp"
	if err := removeIfExists(tmp); err != nil {
		return err
	}
	w, err := wal.Open(tmp)
	if err != nil {
		return err
	}
	for _, rec := range encodeCompacted(state, log) {
		if err := w.Append(rec, false); err != nil {
			w.Close()
			return err
		}
	}
	if err := w.Close(); err != nil { // Close syncs
		return err
	}
	if err := os.Rename(tmp, p.path); err != nil {
		return err
	}
	if err := wal.SyncDir(filepath.Dir(p.path)); err != nil {
		return err
	}
	l, err := wal.Open(p.path)
	if err != nil {
		return err
	}
	// The old file is unlinked and everything it held is in the new one.
	p.log.Close()
	p.log = l
	return nil
}

func removeIfExists(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// Close closes the log file.
func (p *FilePersister) Close() error {
	return p.log.Close()
}
