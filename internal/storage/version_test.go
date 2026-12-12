package storage

import (
	"errors"
	"github.com/Vishwa173/Atlas/internal/wal"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
)

func levelNums(v *Version, level int) []uint64 {
	var nums []uint64
	for _, f := range v.levels[level] {
		nums = append(nums, f.num)
	}
	return nums
}

func mustApply(t *testing.T, v *Version, e *versionEdit) *Version {
	t.Helper()
	nv, err := v.apply(e)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	return nv
}

func TestVersionApply(t *testing.T) {
	v := &Version{}

	e := &versionEdit{}
	e.addFile(0, testFile(4, "a", "m"))
	e.addFile(0, testFile(7, "b", "z"))
	e.addFile(0, testFile(5, "c", "d"))
	v = mustApply(t, v, e)
	if got, want := levelNums(v, 0), []uint64{7, 5, 4}; !slices.Equal(got, want) {
		t.Fatalf("L0 = %v, want %v (newest first)", got, want)
	}

	// Move 4 and 7 to L1 and add 9; L1 is ordered by smallest key.
	e = &versionEdit{}
	e.deleteFile(0, 4)
	e.deleteFile(0, 7)
	e.addFile(1, testFile(9, "n", "p"))
	e.addFile(1, testFile(7, "b", "z"))
	e.addFile(1, testFile(4, "a", "m"))
	v = mustApply(t, v, e)
	if got, want := levelNums(v, 0), []uint64{5}; !slices.Equal(got, want) {
		t.Fatalf("L0 = %v, want %v", got, want)
	}
	if got, want := levelNums(v, 1), []uint64{4, 7, 9}; !slices.Equal(got, want) {
		t.Fatalf("L1 = %v, want %v", got, want)
	}
	if !v.contains(9) || v.contains(8) {
		t.Fatalf("contains: wrong membership")
	}
	if got := v.maxFileNum(); got != 9 {
		t.Fatalf("maxFileNum = %d, want 9", got)
	}
}

func TestVersionApplyLeavesOriginal(t *testing.T) {
	e := &versionEdit{}
	e.addFile(0, testFile(1, "a", "b"))
	e.addFile(0, testFile(2, "c", "d"))
	v1 := mustApply(t, &Version{}, e)

	e = &versionEdit{}
	e.deleteFile(0, 1)
	e.addFile(0, testFile(3, "e", "f"))
	v2 := mustApply(t, v1, e)

	if got, want := levelNums(v1, 0), []uint64{2, 1}; !slices.Equal(got, want) {
		t.Fatalf("old version L0 = %v, want %v", got, want)
	}
	if got, want := levelNums(v2, 0), []uint64{3, 2}; !slices.Equal(got, want) {
		t.Fatalf("new version L0 = %v, want %v", got, want)
	}
}

func TestVersionApplyRejects(t *testing.T) {
	e := &versionEdit{}
	e.addFile(1, testFile(1, "a", "b"))
	v := mustApply(t, &Version{}, e)

	tests := []struct {
		name string
		edit func(e *versionEdit)
	}{
		{"delete missing file", func(e *versionEdit) { e.deleteFile(1, 2) }},
		{"delete from wrong level", func(e *versionEdit) { e.deleteFile(0, 1) }},
		{"add live file", func(e *versionEdit) { e.addFile(2, testFile(1, "c", "d")) }},
		{"add same file twice", func(e *versionEdit) {
			e.addFile(0, testFile(5, "c", "d"))
			e.addFile(0, testFile(5, "c", "d"))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := &versionEdit{}
			tt.edit(e)
			if _, err := v.apply(e); !errors.Is(err, errBadManifest) {
				t.Fatalf("apply: err = %v, want errBadManifest", err)
			}
		})
	}
}

func TestVersionSnapshotEdit(t *testing.T) {
	e := &versionEdit{}
	e.addFile(0, testFile(3, "a", "z"))
	e.addFile(0, testFile(8, "b", "c"))
	e.addFile(1, testFile(5, "a", "f"))
	e.addFile(1, testFile(6, "g", "k"))
	e.addFile(3, testFile(2, "a", "z"))
	v := mustApply(t, &Version{}, e)

	snap, err := decodeVersionEdit(v.snapshotEdit().encode())
	if err != nil {
		t.Fatalf("decode snapshot: %v", err)
	}
	if got := mustApply(t, &Version{}, snap); !reflect.DeepEqual(got, v) {
		t.Fatalf("snapshot rebuilt %+v, want %+v", got, v)
	}
}

func TestFileMetaMayContain(t *testing.T) {
	f := testFile(1, "b", "d")
	for key, want := range map[string]bool{"a": false, "b": true, "c": true, "d": true, "da": false} {
		if got := f.mayContain([]byte(key)); got != want {
			t.Errorf("mayContain(%q) = %v, want %v", key, got, want)
		}
	}
}

func writeManifest(t *testing.T, path string, edits ...*versionEdit) {
	t.Helper()
	var payloads []string
	for _, e := range edits {
		payloads = append(payloads, string(e.encode()))
	}
	writeRecords(t, path, payloads...)
}

func TestReplayManifest(t *testing.T) {
	path := filepath.Join(t.TempDir(), "MANIFEST")

	first := &versionEdit{}
	first.setLogNum(2)
	first.setNextFileNum(3)
	first.setLastSeq(0)

	flush := &versionEdit{}
	flush.addFile(0, testFile(4, "a", "m"))
	flush.setLogNum(5)
	flush.setNextFileNum(6)
	flush.setLastSeq(1200)

	torn := &versionEdit{}
	torn.addFile(0, testFile(7, "a", "z"))
	torn.setNextFileNum(9)

	writeManifest(t, path, first, flush)
	rec := wal.Encode(torn.encode())
	appendRaw(t, path, rec[:len(rec)-1])

	st, err := replayManifest(path)
	if err != nil {
		t.Fatalf("replayManifest: %v", err)
	}
	if st.logNum != 5 || st.nextFileNum != 6 || st.lastSeq != 1200 {
		t.Fatalf("state = log %d, next %d, seq %d; want 5, 6, 1200", st.logNum, st.nextFileNum, st.lastSeq)
	}
	if got, want := levelNums(st.version, 0), []uint64{4}; !slices.Equal(got, want) {
		t.Fatalf("L0 = %v, want %v", got, want)
	}
}

func TestReplayManifestRejects(t *testing.T) {
	next := func(n uint64) *versionEdit {
		e := &versionEdit{}
		e.setNextFileNum(n)
		return e
	}
	add := func(num uint64) *versionEdit {
		e := &versionEdit{}
		e.addFile(0, testFile(num, "a", "b"))
		return e
	}
	del := func(num uint64) *versionEdit {
		e := &versionEdit{}
		e.deleteFile(0, num)
		return e
	}

	tests := []struct {
		name  string
		edits []*versionEdit
	}{
		{"empty", nil},
		{"no next file num", []*versionEdit{add(1)}},
		{"file at next file num", []*versionEdit{next(5), add(5)}},
		{"delete missing file", []*versionEdit{next(5), del(3)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "MANIFEST")
			writeManifest(t, path, tt.edits...)
			if _, err := replayManifest(path); !errors.Is(err, errBadManifest) {
				t.Fatalf("replayManifest: err = %v, want errBadManifest", err)
			}
		})
	}

	if _, err := replayManifest(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("replayManifest of missing file succeeded")
	}
}
