package storage

import (
	"bytes"
	"github.com/Vishwa173/Atlas/internal/wal"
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
	// defaultBaseLevelSize is the size level 1 may reach before it is
	// compacted.
	defaultBaseLevelSize = 10 << 20
	// levelSizeMultiplier is how much more each level may hold than the
	// level above it.
	levelSizeMultiplier = 10
	// maxGrandparentOverlapFactor bounds, in multiples of the target file
	// size, how much level+2 data a table placed in level+1 may overlap, so
	// that its own compaction into level+2 stays small.
	maxGrandparentOverlapFactor = 10
)

// maybeScheduleCompaction starts a compaction in the background if some level
// needs one and none is running. The caller must hold db.mu.
func (db *DB) maybeScheduleCompaction() {
	if db.compacting || db.closed || db.bgErr != nil {
		return
	}
	c := db.pickCompaction()
	if c == nil {
		return
	}
	db.compacting = true
	go db.backgroundCompaction(c)
}

// maxBytesForLevel returns the total size that level, 1 or deeper, may hold
// before it needs compaction.
func (db *DB) maxBytesForLevel(level int) uint64 {
	n := db.baseLevelSize
	for range level - 1 {
		n *= levelSizeMultiplier
	}
	return n
}

// totalSize returns the combined size of files.
func totalSize(files []*fileMeta) uint64 {
	var n uint64
	for _, f := range files {
		n += f.size
	}
	return n
}

// compactionScore returns how urgently level needs compaction: above 1 it
// is over its limit. Level 0 is scored by table count, since every read may
// search each of its tables, and deeper levels by total size. The last
// level is never compacted, as there is no level below it.
func (db *DB) compactionScore(v *Version, level int) float64 {
	switch {
	case level == 0:
		return float64(len(v.levels[0])) / l0CompactionTrigger
	case level < numLevels-1:
		return float64(totalSize(v.levels[level])) / float64(db.maxBytesForLevel(level))
	default:
		return 0
	}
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

// compaction merges tables from one level, and the tables of the next level
// whose key ranges overlap them, into new tables in the next level. A
// level-0 compaction takes every level-0 table: they may overlap each other
// in any way, so taking all of them keeps the result correct without
// tracking which ones overlap.
type compaction struct {
	version *Version // the version the inputs were picked from
	level   int      // the level compacted; outputs go to level+1
	// inputs holds the input tables from level and level+1.
	inputs [2][]*fileMeta
	// grandparents holds the level+2 tables that overlap inputs[0], in key
	// order.
	grandparents []*fileMeta
	tables       []*tableFile // the inputs' open tables, referenced until done
	// smallestSnapshot is the oldest sequence number a reader may still read
	// at: the oldest live snapshot's, or the latest if there is none.
	smallestSnapshot uint64
}

// compactionOutput is a table written by a compaction.
type compactionOutput struct {
	meta fileMeta
	t    *tableFile
}

// pickCompaction returns a compaction of the level with the highest score,
// or nil if no level scores 1 or more. The caller must hold db.mu.
func (db *DB) pickCompaction() *compaction {
	best, bestScore := -1, 1.0
	for level := range numLevels {
		if score := db.compactionScore(db.version, level); score >= bestScore {
			best, bestScore = level, score
		}
	}
	if best < 0 {
		return nil
	}
	return db.compactionForLevel(best)
}

// compactionForLevel returns a compaction from level into level+1, or nil if
// level is empty or the last. From level 0 it takes every table; from a
// deeper level it takes the first table after the level's compaction
// pointer, wrapping around to the first. Either way it adds every table in
// level+1 that overlaps the chosen ones. It takes a reference to every input
// table. The caller must hold db.mu.
func (db *DB) compactionForLevel(level int) *compaction {
	v := db.version
	if level >= numLevels-1 || len(v.levels[level]) == 0 {
		return nil
	}
	c := &compaction{version: v, level: level, smallestSnapshot: db.seq}
	if front := db.snapshots.Front(); front != nil {
		c.smallestSnapshot = front.Value.(*Snapshot).seq
	}

	if level == 0 {
		c.inputs[0] = slices.Clone(v.levels[0])
	} else {
		files := v.levels[level]
		pick := files[0]
		if ptr := db.compactPointer[level]; ptr != nil {
			for _, f := range files {
				if compareInternal(f.largest, ptr) > 0 {
					pick = f
					break
				}
			}
		}
		c.inputs[0] = []*fileMeta{pick}
	}
	smallest, largest := userKeyRange(c.inputs[0])
	c.inputs[1] = overlappingFiles(v.levels[level+1], smallest, largest)
	if level+2 < numLevels {
		c.grandparents = overlappingFiles(v.levels[level+2], smallest, largest)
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

// overlappingFiles returns the files whose user-key ranges intersect
// [smallest, largest].
func overlappingFiles(files []*fileMeta, smallest, largest []byte) []*fileMeta {
	var out []*fileMeta
	for _, f := range files {
		if bytes.Compare(f.largestUserKey(), smallest) >= 0 && bytes.Compare(f.smallestUserKey(), largest) <= 0 {
			out = append(out, f)
		}
	}
	return out
}

// isTrivialMove reports whether c can move its single input table into the
// next level unchanged: nothing there overlaps it, so a merge would only copy
// it, and it overlaps little enough of the level below that to keep a later
// compaction of it small.
func (c *compaction) isTrivialMove(targetFileSize uint64) bool {
	return len(c.inputs[0]) == 1 && len(c.inputs[1]) == 0 &&
		totalSize(c.grandparents) <= maxGrandparentOverlapFactor*targetFileSize
}

// grandparentOverlap measures how much level+2 data the key range of a
// compaction output covers, by counting the grandparent tables that the
// output's keys have moved past.
type grandparentOverlap struct {
	files []*fileMeta // the grandparents, in key order
	next  int         // first table not yet passed
	bytes uint64      // size of the tables passed since the output began
}

// advance moves past every grandparent table that ends before userKey.
// Keys must arrive in increasing order.
func (g *grandparentOverlap) advance(userKey []byte) {
	for g.next < len(g.files) && bytes.Compare(g.files[g.next].largestUserKey(), userKey) < 0 {
		g.bytes += g.files[g.next].size
		g.next++
	}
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
	for level := c.level + 2; level < numLevels; level++ {
		for _, f := range c.version.levels[level] {
			if f.mayContain(userKey) {
				return false
			}
		}
	}
	return true
}

// compact runs c, if not nil, installs its result and releases its inputs.
// A trivial move only records the input table at its new level. On failure
// the version is unchanged. Outputs that may already be recorded in the
// MANIFEST are left on disk: the next Open deletes them if they are not.
func (db *DB) compact(c *compaction) error {
	if c == nil {
		return nil
	}
	if c.isTrivialMove(db.targetFileSize) {
		db.mu.Lock()
		defer db.mu.Unlock()
		err := db.installMove(c)
		for _, t := range c.tables {
			db.unrefTable(t)
		}
		return err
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
// holds an older value it must hide.
//
// A new output table is started once the current one reaches the target
// size or covers more than maxGrandparentOverlapFactor target sizes of
// level+2 data, which bounds the cost of compacting it later. Tables are cut
// only between user keys, so that each user key lives in a single table, as
// levels below 0 require.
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
	gp := grandparentOverlap{files: c.grandparents}
	maxOverlap := maxGrandparentOverlapFactor * db.targetFileSize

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
			gp.advance(userKey)
		}

		drop := lastSeq <= c.smallestSnapshot ||
			kind == kindDelete && seq <= c.smallestSnapshot && c.isBaseLevelForKey(userKey)
		lastSeq = seq
		if drop {
			continue
		}

		if out != nil && !equalUserKey(out.w.lastKey, ikey) &&
			(out.w.estimatedSize() >= db.targetFileSize || gp.bytes > maxOverlap) {
			if err := finishOutput(); err != nil {
				return nil, err
			}
		}
		if out == nil {
			db.mu.Lock()
			num := db.nextFileNum
			db.nextFileNum++
			db.mu.Unlock()
			if out, err = createTable(db.dir, num, db.tableOpts); err != nil {
				return nil, err
			}
			gp.bytes = 0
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
	if err := wal.SyncDir(db.dir); err != nil {
		return nil, err
	}
	return outputs, nil
}

// installCompaction records the result of c in the MANIFEST and the current
// version: the inputs are deleted and the outputs added to level c.level+1. The
// inputs become obsolete, and each file is deleted once nothing reads it.
// The caller must hold db.mu.
func (db *DB) installCompaction(c *compaction, outputs []compactionOutput) error {
	e := &versionEdit{}
	for i, files := range c.inputs {
		for _, f := range files {
			e.deleteFile(c.level+i, f.num)
		}
	}
	for _, o := range outputs {
		e.addFile(c.level+1, o.meta)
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
	db.advanceCompactPointer(c)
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

// installMove records in the MANIFEST and the current version that the single
// input table of c has moved from level c.level to c.level+1. The table
// stays open and live. The caller must hold db.mu.
func (db *DB) installMove(c *compaction) error {
	f := c.inputs[0][0]
	e := &versionEdit{}
	e.deleteFile(c.level, f.num)
	e.addFile(c.level+1, *f)
	v, err := db.version.apply(e)
	if err != nil {
		return err
	}
	if err := db.manifest.Append(e.encode(), true); err != nil {
		return err
	}
	db.version = v
	db.advanceCompactPointer(c)
	db.stats.moves++
	return nil
}

// advanceCompactPointer records that the next compaction from c.level should
// start after the inputs of c. The caller must hold db.mu.
func (db *DB) advanceCompactPointer(c *compaction) {
	if c.level > 0 {
		db.compactPointer[c.level] = c.inputs[0][len(c.inputs[0])-1].largest
	}
}
