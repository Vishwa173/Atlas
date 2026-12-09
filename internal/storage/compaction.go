package storage

import (
	"bytes"
	"os"
	"slices"
)

const (
	// defaultTargetFileSize is the size at which compaction starts a new
	// output table.
	defaultTargetFileSize = 2 << 20
	// l0CompactionTrigger is the number of level-0 tables that starts a
	// compaction. Every read may have to search each level-0 table, so they
	// are merged away early.
	l0CompactionTrigger = 4
	// l0StopWritesTrigger is the number of level-0 tables at which writes
	// wait for compaction to catch up, so that level 0, and with it the cost
	// of a read, cannot grow without bound.
	l0StopWritesTrigger = 12
)

// maybeScheduleCompaction starts a compaction in the background if level 0
// has reached l0CompactionTrigger tables and none is running. The caller
// must hold db.mu.
func (db *DB) maybeScheduleCompaction() {
	if db.compacting || db.closed || db.bgErr != nil || len(db.version.levels[0]) < l0CompactionTrigger {
		return
	}
	db.compacting = true
	go db.backgroundCompaction(db.pickCompaction())
}

// backgroundCompaction runs c, then starts another compaction if level 0
// filled up meanwhile. A failure is recorded in db.bgErr, which stops
// writes, as a failed flush does.
func (db *DB) backgroundCompaction(c *compaction) {
	err := db.compact(c)

	db.mu.Lock()
	defer db.mu.Unlock()
	defer db.cond.Broadcast()
	db.compacting = false
	if err != nil {
		if db.bgErr == nil {
			db.bgErr = err
		}
		return
	}
	db.maybeScheduleCompaction()
}

// compaction merges every level-0 table, and the level-1 tables whose key
// ranges overlap them, into new level-1 tables. Level-0 tables may overlap
// each other in any way, so taking all of them keeps the result correct
// without tracking which ones overlap.
type compaction struct {
	version *Version       // the version the inputs were picked from
	inputs  [2][]*fileMeta // input tables from levels 0 and 1
	tables  []*tableFile   // the inputs' open tables, referenced until done
	// smallestSnapshot is the oldest sequence number a reader may still read
	// at: the oldest live snapshot's, or the latest if there is none.
	smallestSnapshot uint64
}

// compactionOutput is a table written by a compaction.
type compactionOutput struct {
	meta fileMeta
	t    *tableFile
}

// pickCompaction returns a compaction of the current level-0 tables, or nil
// if there are none. It takes a reference to every input table. The caller
// must hold db.mu.
func (db *DB) pickCompaction() *compaction {
	v := db.version
	if len(v.levels[0]) == 0 {
		return nil
	}
	c := &compaction{version: v, smallestSnapshot: db.seq}
	if front := db.snapshots.Front(); front != nil {
		c.smallestSnapshot = front.Value.(*Snapshot).seq
	}

	c.inputs[0] = slices.Clone(v.levels[0])
	smallest, largest := userKeyRange(c.inputs[0])
	for _, f := range v.levels[1] {
		if bytes.Compare(f.largestUserKey(), smallest) >= 0 && bytes.Compare(f.smallestUserKey(), largest) <= 0 {
			c.inputs[1] = append(c.inputs[1], f)
		}
	}
	for _, files := range c.inputs {
		for _, f := range files {
			t := db.tables[f.num]
			t.refs++
			c.tables = append(c.tables, t)
		}
	}
	return c
}

// userKeyRange returns the smallest and largest user keys in files.
func userKeyRange(files []*fileMeta) (smallest, largest []byte) {
	for i, f := range files {
		if i == 0 || bytes.Compare(f.smallestUserKey(), smallest) < 0 {
			smallest = f.smallestUserKey()
		}
		if i == 0 || bytes.Compare(f.largestUserKey(), largest) > 0 {
			largest = f.largestUserKey()
		}
	}
	return smallest, largest
}

// isBaseLevelForKey reports whether no level below the output level can hold
// userKey, so that a tombstone for it hides nothing and can be dropped.
func (c *compaction) isBaseLevelForKey(userKey []byte) bool {
	for level := 2; level < numLevels; level++ {
		for _, f := range c.version.levels[level] {
			if f.mayContain(userKey) {
				return false
			}
		}
	}
	return true
}

// compact runs c, if not nil, installs its result and releases its inputs.
// On failure
// the version is unchanged. Outputs that may already be recorded in the
// MANIFEST are left on disk: the next Open deletes them if they are not.
func (db *DB) compact(c *compaction) error {
	if c == nil {
		return nil
	}
	outputs, err := db.writeCompaction(c)

	db.mu.Lock()
	defer db.mu.Unlock()
	if err == nil {
		if err = db.installCompaction(c, outputs); err != nil {
			for _, o := range outputs {
				o.t.f.Close()
			}
		}
	}
	for _, t := range c.tables {
		db.unrefTable(t)
	}
	return err
}

// writeCompaction merges the inputs of c into new tables and returns them,
// synced and open. It runs without db.mu, reading only immutable tables.
//
// The merge yields each user key's versions newest first. A version is
// dropped if a newer version of the same key is visible at
// smallestSnapshot, since every reader then sees that newer one instead. A
// tombstone is dropped too once every reader sees it and no deeper level
// holds an older value it must hide. A new output table is started at the
// first key after the current one reaches the target size, so that each user
// key lives in a single table, as levels below 0 require.
func (db *DB) writeCompaction(c *compaction) (outputs []compactionOutput, err error) {
	var out *tableOutput
	defer func() {
		if err != nil {
			if out != nil {
				out.abandon()
			}
			for _, o := range outputs {
				o.t.f.Close()
				os.Remove(o.t.path)
			}
			outputs = nil
		}
	}()
	finishOutput := func() error {
		meta, err := out.finish()
		out = nil
		if err != nil {
			return err
		}
		t, err := openTableFile(db.dir, &meta)
		if err != nil {
			os.Remove(tableFileName(db.dir, meta.num))
			return err
		}
		outputs = append(outputs, compactionOutput{meta, t})
		return nil
	}

	iters := make([]internalIterator, len(c.tables))
	for i, t := range c.tables {
		iters[i] = t.r.newIter()
	}
	it := newMergingIter(iters...)

	var currentKey []byte
	hasCurrent := false
	var lastSeq uint64 // sequence number of the previous version of currentKey
	for ok := it.first(); ok; ok = it.next() {
		ikey := it.key()
		userKey, seq, kind, err := parseInternalKey(ikey)
		if err != nil {
			return nil, err
		}
		if !hasCurrent || !bytes.Equal(userKey, currentKey) {
			currentKey = append(currentKey[:0], userKey...)
			hasCurrent = true
			lastSeq = maxSeq + 1
		}

		drop := lastSeq <= c.smallestSnapshot ||
			kind == kindDelete && seq <= c.smallestSnapshot && c.isBaseLevelForKey(userKey)
		lastSeq = seq
		if drop {
			continue
		}

		if out != nil && out.w.estimatedSize() >= db.targetFileSize && !equalUserKey(out.w.lastKey, ikey) {
			if err := finishOutput(); err != nil {
				return nil, err
			}
		}
		if out == nil {
			db.mu.Lock()
			num := db.nextFileNum
			db.nextFileNum++
			db.mu.Unlock()
			if out, err = createTable(db.dir, num); err != nil {
				return nil, err
			}
		}
		if err := out.w.Add(ikey, it.value()); err != nil {
			return nil, err
		}
	}
	if err := it.err(); err != nil {
		return nil, err
	}
	if out != nil {
		if err := finishOutput(); err != nil {
			return nil, err
		}
	}
	if err := syncDir(db.dir); err != nil {
		return nil, err
	}
	return outputs, nil
}

// installCompaction records the result of c in the MANIFEST and the current
// version: the inputs are deleted and the outputs added to level 1. The
// inputs become obsolete, and each file is deleted once nothing reads it.
// The caller must hold db.mu.
func (db *DB) installCompaction(c *compaction, outputs []compactionOutput) error {
	e := &versionEdit{}
	for level, files := range c.inputs {
		for _, f := range files {
			e.deleteFile(level, f.num)
		}
	}
	for _, o := range outputs {
		e.addFile(1, o.meta)
	}
	e.setNextFileNum(db.nextFileNum)
	v, err := db.version.apply(e)
	if err != nil {
		return err
	}
	if err := db.manifest.Append(e.encode(), true); err != nil {
		return err
	}
	db.version = v
	db.stats.compactions++
	for _, o := range outputs {
		db.tables[o.meta.num] = o.t
		db.stats.compactionBytes += o.meta.size
	}
	for _, files := range c.inputs {
		for _, f := range files {
			t := db.tables[f.num]
			delete(db.tables, f.num)
			t.obsolete = true
			db.unrefTable(t)
		}
	}
	return nil
}
