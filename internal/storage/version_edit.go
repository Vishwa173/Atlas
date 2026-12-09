package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
)

// A version edit is encoded as a sequence of tagged fields:
//
//	+---------------+-------+---------------+-------+-----+
//	| tag (uvarint) | value | tag (uvarint) | value | ... |
//	+---------------+-------+---------------+-------+-----+
//
// The tag determines the layout of the value that follows:
//
//	tagLogNum       num (uvarint)
//	tagNextFileNum  num (uvarint)
//	tagLastSeq      seq (uvarint)
//	tagDeleteFile   level (uvarint) | file num (uvarint)
//	tagAddFile      level (uvarint) | file num (uvarint) | size (uvarint) |
//	                smallest key len (uvarint) | smallest key |
//	                largest key len (uvarint) | largest key
//
// The scalar fields appear at most once; each deleted or added file is a
// separate field. Every field is optional, so an empty encoding is a valid
// edit that changes nothing.
const (
	tagLogNum      = 1
	tagNextFileNum = 2
	tagLastSeq     = 3
	tagDeleteFile  = 4
	tagAddFile     = 5
)

// numLevels is the number of levels in the LSM tree.
const numLevels = 7

var errBadEdit = errors.New("storage: malformed version edit")

// fileMeta describes an SSTable that is part of the database.
type fileMeta struct {
	num      uint64
	size     uint64
	smallest []byte // smallest internal key in the table
	largest  []byte // largest internal key in the table
}

// deletedFile identifies a table removed from a level.
type deletedFile struct {
	level int
	num   uint64
}

// newFile is a table added to a level.
type newFile struct {
	level int
	meta  fileMeta
}

// versionEdit is a change to the set of live files and the counters recorded
// with it. Edits are appended to the MANIFEST; replaying them in order
// reconstructs the current version.
type versionEdit struct {
	logNum         uint64 // logs numbered below this have been flushed
	nextFileNum    uint64
	lastSeq        uint64
	hasLogNum      bool
	hasNextFileNum bool
	hasLastSeq     bool

	deleted []deletedFile
	added   []newFile
}

func (e *versionEdit) setLogNum(num uint64) {
	e.logNum, e.hasLogNum = num, true
}

func (e *versionEdit) setNextFileNum(num uint64) {
	e.nextFileNum, e.hasNextFileNum = num, true
}

func (e *versionEdit) setLastSeq(seq uint64) {
	e.lastSeq, e.hasLastSeq = seq, true
}

func (e *versionEdit) deleteFile(level int, num uint64) {
	e.deleted = append(e.deleted, deletedFile{level: level, num: num})
}

func (e *versionEdit) addFile(level int, meta fileMeta) {
	e.added = append(e.added, newFile{level: level, meta: meta})
}

// encode returns the edit's encoding. Fields are written in a fixed order so
// that equal edits encode identically.
func (e *versionEdit) encode() []byte {
	var buf []byte
	if e.hasLogNum {
		buf = binary.AppendUvarint(buf, tagLogNum)
		buf = binary.AppendUvarint(buf, e.logNum)
	}
	if e.hasNextFileNum {
		buf = binary.AppendUvarint(buf, tagNextFileNum)
		buf = binary.AppendUvarint(buf, e.nextFileNum)
	}
	if e.hasLastSeq {
		buf = binary.AppendUvarint(buf, tagLastSeq)
		buf = binary.AppendUvarint(buf, e.lastSeq)
	}
	for _, d := range e.deleted {
		buf = binary.AppendUvarint(buf, tagDeleteFile)
		buf = binary.AppendUvarint(buf, uint64(d.level))
		buf = binary.AppendUvarint(buf, d.num)
	}
	for _, f := range e.added {
		buf = binary.AppendUvarint(buf, tagAddFile)
		buf = binary.AppendUvarint(buf, uint64(f.level))
		buf = binary.AppendUvarint(buf, f.meta.num)
		buf = binary.AppendUvarint(buf, f.meta.size)
		buf = appendLengthPrefixed(buf, f.meta.smallest)
		buf = appendLengthPrefixed(buf, f.meta.largest)
	}
	return buf
}

// appendLengthPrefixed appends b to dst preceded by its length as a uvarint.
func appendLengthPrefixed(dst, b []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(b)))
	return append(dst, b...)
}

// decodeVersionEdit parses an encoded edit. It rejects truncated input,
// unknown tags, repeated scalar fields, out-of-range levels and added files
// whose key range is malformed. The returned edit does not alias buf.
func decodeVersionEdit(buf []byte) (*versionEdit, error) {
	e := &versionEdit{}
	r := &editReader{buf: buf}
	for len(r.buf) > 0 && r.err == nil {
		switch tag := r.uvarint(); tag {
		case tagLogNum:
			if e.hasLogNum {
				return nil, errBadEdit
			}
			e.setLogNum(r.uvarint())
		case tagNextFileNum:
			if e.hasNextFileNum {
				return nil, errBadEdit
			}
			e.setNextFileNum(r.uvarint())
		case tagLastSeq:
			if e.hasLastSeq {
				return nil, errBadEdit
			}
			e.setLastSeq(r.uvarint())
		case tagDeleteFile:
			level := r.level()
			num := r.uvarint()
			e.deleteFile(level, num)
		case tagAddFile:
			level := r.level()
			var m fileMeta
			m.num = r.uvarint()
			m.size = r.uvarint()
			m.smallest = r.lengthPrefixed()
			m.largest = r.lengthPrefixed()
			if r.err == nil && !validRange(m.smallest, m.largest) {
				return nil, errBadEdit
			}
			e.addFile(level, m)
		default:
			if r.err == nil {
				return nil, errBadEdit
			}
		}
	}
	if r.err != nil {
		return nil, r.err
	}
	return e, nil
}

// validRange reports whether smallest and largest are well-formed internal
// keys with smallest ordered at or before largest.
func validRange(smallest, largest []byte) bool {
	if _, _, _, err := parseInternalKey(smallest); err != nil {
		return false
	}
	if _, _, _, err := parseInternalKey(largest); err != nil {
		return false
	}
	return compareInternal(smallest, largest) <= 0
}

// editReader consumes an encoded edit from the front. After the first
// failure it records errBadEdit and every later read returns a zero value,
// so callers may check err once after a sequence of reads.
type editReader struct {
	buf []byte
	err error
}

func (r *editReader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.buf)
	if n <= 0 {
		r.err = errBadEdit
		return 0
	}
	r.buf = r.buf[n:]
	return v
}

// lengthPrefixed reads a uvarint length followed by that many bytes and
// returns a copy of them.
func (r *editReader) lengthPrefixed() []byte {
	if r.err != nil {
		return nil
	}
	field, rest, ok := readLengthPrefixed(r.buf)
	if !ok {
		r.err = errBadEdit
		return nil
	}
	r.buf = rest
	return bytes.Clone(field)
}

// level reads a level number and checks that it is below numLevels.
func (r *editReader) level() int {
	l := r.uvarint()
	if r.err == nil && l >= numLevels {
		r.err = errBadEdit
		return 0
	}
	return int(l)
}
