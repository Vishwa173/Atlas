// Package wal implements an append-only log of checksummed records. It
// frames and recovers opaque payloads; what a payload means is up to the
// caller. The storage engine keeps write batches and MANIFEST edits in it,
// and Raft keeps its log and vote state.
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
)

// A WAL file is a sequence of records, each laid out as:
//
//	+-------------+-------------+-----------+--------------------+
//	| crc32c (4B) | length (4B) | type (1B) | payload (length B) |
//	+-------------+-------------+-----------+--------------------+
//
// The checksum covers the type and payload. Integers are little-endian.
const (
	recHeader     = 9        // size of crc + length + type
	recFull       = 1        // record type: a complete payload
	MaxRecordSize = 32 << 20 // upper bound on payload length (32 MiB)
)

// crcTable is the CRC-32C (Castagnoli) table, which has hardware support on
// modern CPUs.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

var errClosed = errors.New("wal: closed")

// ErrRecordTooLarge is returned by Append for a payload longer than the
// largest record Replay accepts.
var ErrRecordTooLarge = errors.New("wal: record too large")

// Log is an append-only write-ahead log. It is safe for concurrent use.
type Log struct {
	mu  sync.Mutex
	f   *os.File
	w   *bufio.Writer
	err error // first write, sync or close error; fails every later call
}

// Open opens the log at path for appending, creating it if it does not
// exist. An existing log should be recovered with Replay first.
func Open(path string) (*Log, error) {
	_, statErr := os.Stat(path)
	created := errors.Is(statErr, fs.ErrNotExist)

	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	// A newly created file is durable only once its directory entry is.
	if created {
		if err := SyncDir(filepath.Dir(path)); err != nil {
			f.Close()
			return nil, err
		}
	}
	return &Log{f: f, w: bufio.NewWriter(f)}, nil
}

// Append writes payload as a single record. If sync is true, Append returns
// only after the record has been flushed to stable storage.
//
// Errors are permanent: after a failed write or fsync the state of the file
// is unknown, and a retried fsync may report success without persisting data,
// so every later call returns the same error. The exception is
// ErrRecordTooLarge, which is reported before anything is written.
func (l *Log) Append(payload []byte, sync bool) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return l.err
	}
	if len(payload) > MaxRecordSize {
		return ErrRecordTooLarge
	}
	if err := l.append(payload, sync); err != nil {
		l.err = err
		return err
	}
	return nil
}

func (l *Log) append(payload []byte, sync bool) error {
	if _, err := l.w.Write(encodeRecord(recFull, payload)); err != nil {
		return err
	}
	if err := l.w.Flush(); err != nil {
		return err
	}
	if sync {
		return l.f.Sync()
	}
	return nil
}

// Sync makes every record appended so far durable, including those appended
// without sync. Like Append's, its errors are permanent.
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return l.err
	}
	err := l.w.Flush()
	if err == nil {
		err = l.f.Sync()
	}
	if err != nil {
		l.err = err
	}
	return err
}

// Close flushes and syncs buffered records, then closes the file.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err == errClosed {
		return l.err
	}
	err := l.w.Flush()
	if err == nil {
		err = l.f.Sync()
	}
	if cerr := l.f.Close(); err == nil {
		err = cerr
	}
	l.err = errClosed
	return err
}

// Replay reads the log at path and calls apply with each record's payload,
// in order. It stops at the first incomplete or corrupt record, which marks
// a write interrupted by a crash, and truncates the file there so that new
// records follow the last valid one. A missing file holds no records.
//
// I/O errors other than a short read are returned without modifying the file.
func Replay(path string, apply func(payload []byte) error) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()

	r := bufio.NewReader(f)
	hdr := make([]byte, recHeader)
	var offset int64 // end of the last valid record
	for {
		if _, err := io.ReadFull(r, hdr); err != nil {
			if isShortRead(err) {
				break
			}
			return err
		}
		n := binary.LittleEndian.Uint32(hdr[4:8])
		if n > MaxRecordSize {
			break // checked before allocating
		}
		body := make([]byte, 1+int(n)) // type + payload, the checksummed bytes
		body[0] = hdr[8]
		if _, err := io.ReadFull(r, body[1:]); err != nil {
			if isShortRead(err) {
				break
			}
			return err
		}
		if crc32.Checksum(body, crcTable) != binary.LittleEndian.Uint32(hdr[0:4]) {
			break
		}
		if body[0] != recFull {
			break
		}
		if err := apply(body[1:]); err != nil {
			return err
		}
		offset += recHeader + int64(n)
	}

	info, err := f.Stat()
	if err != nil {
		return err
	}
	if info.Size() == offset {
		return nil
	}
	if err := f.Truncate(offset); err != nil {
		return err
	}
	return f.Sync()
}

// Encode returns payload framed as one record, exactly as Append writes it.
// It is meant for tests and tools that build or damage log files directly.
func Encode(payload []byte) []byte {
	return encodeRecord(recFull, payload)
}

// encodeRecord returns payload framed with a record header.
func encodeRecord(kind byte, payload []byte) []byte {
	buf := make([]byte, recHeader+len(payload))
	binary.LittleEndian.PutUint32(buf[4:8], uint32(len(payload)))
	buf[8] = kind
	copy(buf[recHeader:], payload)
	binary.LittleEndian.PutUint32(buf[0:4], crc32.Checksum(buf[8:], crcTable))
	return buf
}

// isShortRead reports whether err means the file ended before a full read.
func isShortRead(err error) bool {
	return err == io.EOF || err == io.ErrUnexpectedEOF
}

// SyncDir flushes a directory's entries, making created or renamed files in
// it durable.
func SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}
