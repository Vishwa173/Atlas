package storage

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"github.com/Vishwa173/Atlas/internal/wal"
	"os"
	"slices"
)

var errBadManifest = errors.New("storage: manifest inconsistent with database state")

// Version is the set of live tables, by level, at one point in time. A
// Version is never modified once built: apply returns a new one, so a reader
// holding a Version sees a consistent set of files while edits continue.
//
// Level 0 tables may overlap and are ordered newest first, by descending file
// number, since a later flush holds newer data. Tables in deeper levels do not
// overlap and are ordered by smallest key.
type Version struct {
	levels [numLevels][]*fileMeta
}

// apply returns the version that results from applying e to v. Deletions are
// applied before additions, so an edit can move a file between levels. It
// fails if e deletes a file that is not in the given level or adds a file
// number that is already live.
func (v *Version) apply(e *versionEdit) (*Version, error) {
	nv := &Version{}
	for level := range numLevels {
		nv.levels[level] = slices.Clone(v.levels[level])
	}
	for _, d := range e.deleted {
		files := nv.levels[d.level]
		i := slices.IndexFunc(files, func(f *fileMeta) bool { return f.num == d.num })
		if i < 0 {
			return nil, fmt.Errorf("%w: delete of missing file %d at level %d", errBadManifest, d.num, d.level)
		}
		nv.levels[d.level] = slices.Delete(files, i, i+1)
	}
	for _, a := range e.added {
		if nv.contains(a.meta.num) {
			return nil, fmt.Errorf("%w: file %d added twice", errBadManifest, a.meta.num)
		}
		meta := a.meta
		nv.levels[a.level] = append(nv.levels[a.level], &meta)
	}

	slices.SortFunc(nv.levels[0], func(a, b *fileMeta) int {
		return cmp.Compare(b.num, a.num)
	})
	for level := 1; level < numLevels; level++ {
		slices.SortFunc(nv.levels[level], func(a, b *fileMeta) int {
			return compareInternal(a.smallest, b.smallest)
		})
	}
	return nv, nil
}

// contains reports whether a file numbered num is live at any level.
func (v *Version) contains(num uint64) bool {
	for _, files := range v.levels {
		for _, f := range files {
			if f.num == num {
				return true
			}
		}
	}
	return false
}

// maxFileNum returns the largest live file number, or 0 if there are none.
func (v *Version) maxFileNum() uint64 {
	var n uint64
	for _, files := range v.levels {
		for _, f := range files {
			n = max(n, f.num)
		}
	}
	return n
}

// snapshotEdit returns an edit that adds every live file, so that applying it
// to an empty Version reproduces v. It starts a new MANIFEST.
func (v *Version) snapshotEdit() *versionEdit {
	e := &versionEdit{}
	for level, files := range v.levels {
		for _, f := range files {
			e.addFile(level, *f)
		}
	}
	return e
}

// smallestUserKey returns the user key of the table's smallest entry.
func (f *fileMeta) smallestUserKey() []byte {
	return f.smallest[:len(f.smallest)-trailerSize]
}

// largestUserKey returns the user key of the table's largest entry.
func (f *fileMeta) largestUserKey() []byte {
	return f.largest[:len(f.largest)-trailerSize]
}

// overlaps reports whether the file's key range intersects r.
func (f *fileMeta) overlaps(r Range) bool {
	return (r.Start == nil || bytes.Compare(f.largestUserKey(), r.Start) >= 0) &&
		(r.End == nil || bytes.Compare(f.smallestUserKey(), r.End) < 0)
}

// mayContain reports whether key lies within the file's key range.
func (f *fileMeta) mayContain(key []byte) bool {
	return bytes.Compare(key, f.smallestUserKey()) >= 0 && bytes.Compare(key, f.largestUserKey()) <= 0
}

// manifestState is the database state recorded in a MANIFEST.
type manifestState struct {
	version     *Version
	logNum      uint64 // logs numbered below this have been flushed
	nextFileNum uint64
	lastSeq     uint64 // largest sequence number held in tables
}

// replayManifest rebuilds the state recorded in the MANIFEST at path by
// applying its edits in order. A torn final edit is discarded, as wal.Replay
// does for any log. The MANIFEST must exist and record the next file number,
// which every MANIFEST written by this package does in its first edit.
func replayManifest(path string) (manifestState, error) {
	if _, err := os.Stat(path); err != nil {
		return manifestState{}, err
	}
	st := manifestState{version: &Version{}}
	var hasNextFileNum bool
	err := wal.Replay(path, func(payload []byte) error {
		e, err := decodeVersionEdit(payload)
		if err != nil {
			return err
		}
		if st.version, err = st.version.apply(e); err != nil {
			return err
		}
		if e.hasLogNum {
			st.logNum = e.logNum
		}
		if e.hasNextFileNum {
			st.nextFileNum, hasNextFileNum = e.nextFileNum, true
		}
		if e.hasLastSeq {
			st.lastSeq = e.lastSeq
		}
		return nil
	})
	if err != nil {
		return manifestState{}, err
	}
	if !hasNextFileNum {
		return manifestState{}, fmt.Errorf("%w: no next file number", errBadManifest)
	}
	if st.version.maxFileNum() >= st.nextFileNum || st.logNum > st.nextFileNum {
		return manifestState{}, fmt.Errorf("%w: file number at or beyond next file number %d", errBadManifest, st.nextFileNum)
	}
	return st, nil
}
