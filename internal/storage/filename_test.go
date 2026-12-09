package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestParseFileName(t *testing.T) {
	dir := "db"
	tests := []struct {
		name string
		typ  fileType
		num  uint64
		ok   bool
	}{
		{filepath.Base(logFileName(dir, 5)), fileTypeLog, 5, true},
		{filepath.Base(tableFileName(dir, 1234567)), fileTypeTable, 1234567, true},
		{filepath.Base(manifestFileName(dir, 3)), fileTypeManifest, 3, true},
		{"CURRENT", fileTypeCurrent, 0, true},
		{"LOCK", fileTypeLock, 0, true},
		{"CURRENT.tmp", fileTypeTemp, 0, true},
		{"000005.txt", 0, 0, false},
		{".log", 0, 0, false},
		{"-5.log", 0, 0, false},
		{"+5.sst", 0, 0, false},
		{"5a.sst", 0, 0, false},
		{"MANIFEST-", 0, 0, false},
		{"99999999999999999999.log", 0, 0, false},
		{"notes", 0, 0, false},
	}
	for _, tt := range tests {
		typ, num, ok := parseFileName(tt.name)
		if ok != tt.ok || (ok && (typ != tt.typ || num != tt.num)) {
			t.Errorf("parseFileName(%q) = %v, %d, %v; want %v, %d, %v", tt.name, typ, num, ok, tt.typ, tt.num, tt.ok)
		}
	}
	if got := filepath.Base(logFileName(dir, 5)); got != "000005.log" {
		t.Errorf("logFileName = %q, want 000005.log", got)
	}
}

func TestCurrent(t *testing.T) {
	dir := t.TempDir()
	if _, exists, err := readCurrent(dir); exists || err != nil {
		t.Fatalf("readCurrent on empty dir = %v, %v; want false, nil", exists, err)
	}
	for _, num := range []uint64{1, 42} {
		if err := setCurrent(dir, num); err != nil {
			t.Fatalf("setCurrent: %v", err)
		}
		got, exists, err := readCurrent(dir)
		if err != nil || !exists || got != num {
			t.Fatalf("readCurrent = %d, %v, %v; want %d, true, nil", got, exists, err, num)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, tempFileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temporary file left behind: %v", err)
	}

	for _, bad := range []string{"", "MANIFEST-000001", "000001.log\n", "garbage\n"} {
		if err := os.WriteFile(filepath.Join(dir, currentFileName), []byte(bad), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, _, err := readCurrent(dir); !errors.Is(err, errBadManifest) {
			t.Errorf("readCurrent with CURRENT = %q: err = %v, want errBadManifest", bad, err)
		}
	}
}

func TestLockDir(t *testing.T) {
	dir := t.TempDir()
	f, err := lockDir(dir)
	if err != nil {
		t.Fatalf("lockDir: %v", err)
	}
	if _, err := lockDir(dir); err != ErrLocked {
		t.Fatalf("second lockDir: err = %v, want ErrLocked", err)
	}
	f.Close()
	f, err = lockDir(dir)
	if err != nil {
		t.Fatalf("lockDir after release: %v", err)
	}
	f.Close()
}
