package storage

import (
	"errors"
	"fmt"
	"github.com/Vishwa173/Atlas/internal/wal"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// A database directory holds these files, where N is a file number taken
// from a single counter so that no two files share one:
//
//	N.log        write-ahead log
//	N.sst        table
//	MANIFEST-N   log of version edits
//	CURRENT      name of the live MANIFEST
//	LOCK         held while the database is open
//	CURRENT.tmp  CURRENT being replaced
const (
	currentFileName = "CURRENT"
	lockFileName    = "LOCK"
	tempFileName    = "CURRENT.tmp"
	manifestPrefix  = "MANIFEST-"
)

// ErrLocked is returned by Open when another DB holds the directory.
var ErrLocked = errors.New("storage: database is locked by another process")

type fileType int

const (
	fileTypeLog fileType = iota
	fileTypeTable
	fileTypeManifest
	fileTypeCurrent
	fileTypeLock
	fileTypeTemp
)

func logFileName(dir string, num uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.log", num))
}

func tableFileName(dir string, num uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.sst", num))
}

func manifestFileName(dir string, num uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%s%06d", manifestPrefix, num))
}

// parseFileName reports the type and number of a file in a database
// directory. ok is false for names the database does not use.
func parseFileName(name string) (typ fileType, num uint64, ok bool) {
	switch name {
	case currentFileName:
		return fileTypeCurrent, 0, true
	case lockFileName:
		return fileTypeLock, 0, true
	case tempFileName:
		return fileTypeTemp, 0, true
	}
	if rest, found := strings.CutPrefix(name, manifestPrefix); found {
		num, ok := parseFileNum(rest)
		return fileTypeManifest, num, ok
	}
	if rest, found := strings.CutSuffix(name, ".log"); found {
		num, ok := parseFileNum(rest)
		return fileTypeLog, num, ok
	}
	if rest, found := strings.CutSuffix(name, ".sst"); found {
		num, ok := parseFileNum(rest)
		return fileTypeTable, num, ok
	}
	return 0, 0, false
}

// parseFileNum parses a file number of decimal digits only.
func parseFileNum(s string) (uint64, bool) {
	if s == "" || strings.TrimLeft(s, "0123456789") != "" {
		return 0, false
	}
	num, err := strconv.ParseUint(s, 10, 64)
	return num, err == nil
}

// setCurrent points CURRENT at the MANIFEST numbered num. The new contents
// are written to a temporary file that is synced and then renamed over
// CURRENT, so a crash leaves either the old or the new pointer in place.
func setCurrent(dir string, num uint64) error {
	contents := filepath.Base(manifestFileName(dir, num)) + "\n"
	tmp := filepath.Join(dir, tempFileName)
	if err := writeFileSync(tmp, []byte(contents)); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, currentFileName)); err != nil {
		return err
	}
	return wal.SyncDir(dir)
}

// readCurrent returns the number of the MANIFEST that CURRENT names. exists
// is false if there is no CURRENT, which marks a new database.
func readCurrent(dir string) (num uint64, exists bool, err error) {
	b, err := os.ReadFile(filepath.Join(dir, currentFileName))
	if errors.Is(err, fs.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	name, found := strings.CutSuffix(string(b), "\n")
	typ, num, ok := parseFileName(name)
	if !found || !ok || typ != fileTypeManifest {
		return 0, false, fmt.Errorf("%w: CURRENT holds %q", errBadManifest, b)
	}
	return num, true, nil
}

// writeFileSync creates or truncates the file at path, writes b to it and
// syncs it.
func writeFileSync(path string, b []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// lockDir takes an exclusive lock on the LOCK file in dir, failing with
// ErrLocked if another open file description holds it. The lock is released
// when the returned file is closed or the process exits.
func lockDir(dir string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, lockFileName), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrLocked
		}
		return nil, err
	}
	return f, nil
}
