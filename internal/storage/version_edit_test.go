package storage

import (
	"bytes"
	"encoding/binary"
	"reflect"
	"testing"
)

func testFile(num uint64, smallest, largest string) fileMeta {
	return fileMeta{
		num:      num,
		size:     num * 1000,
		smallest: makeInternalKey([]byte(smallest), 1, kindPut),
		largest:  makeInternalKey([]byte(largest), 1, kindPut),
	}
}

func fullEdit() *versionEdit {
	e := &versionEdit{}
	e.setLogNum(8)
	e.setNextFileNum(300)
	e.setLastSeq(maxSeq)
	e.deleteFile(0, 4)
	e.deleteFile(1, 1<<40)
	e.addFile(0, testFile(7, "apple", "melon"))
	e.addFile(numLevels-1, testFile(9, "", string(bytes.Repeat([]byte("z"), 200))))
	return e
}

func TestVersionEditRoundTrip(t *testing.T) {
	scalars := &versionEdit{}
	scalars.setLogNum(0)
	scalars.setLastSeq(5)

	tests := []struct {
		name string
		edit *versionEdit
	}{
		{"empty", &versionEdit{}},
		{"scalars", scalars},
		{"full", fullEdit()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			enc := tt.edit.encode()
			got, err := decodeVersionEdit(enc)
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if !reflect.DeepEqual(got, tt.edit) {
				t.Fatalf("round trip mismatch:\n got %+v\nwant %+v", got, tt.edit)
			}
			if again := got.encode(); !bytes.Equal(again, enc) {
				t.Fatalf("re-encoding differs:\n got %x\nwant %x", again, enc)
			}
		})
	}
}

func TestVersionEditEncoding(t *testing.T) {
	e := &versionEdit{}
	e.setLogNum(8)
	e.deleteFile(1, 300)
	want := []byte{tagLogNum, 0x08, tagDeleteFile, 0x01, 0xAC, 0x02}
	if got := e.encode(); !bytes.Equal(got, want) {
		t.Fatalf("encode = %x, want %x", got, want)
	}
}

func TestVersionEditTruncated(t *testing.T) {
	tests := []struct {
		name string
		edit *versionEdit
	}{
		{"delete", func() *versionEdit {
			e := &versionEdit{}
			e.deleteFile(1, 300)
			return e
		}()},
		{"add", func() *versionEdit {
			e := &versionEdit{}
			e.addFile(2, testFile(1<<20, "apple", "melon"))
			return e
		}()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			enc := tt.edit.encode()
			for i := 1; i < len(enc); i++ {
				if _, err := decodeVersionEdit(enc[:i]); err != errBadEdit {
					t.Fatalf("decode of %d/%d bytes: err = %v, want errBadEdit", i, len(enc), err)
				}
			}
		})
	}
}

func TestVersionEditCorrupt(t *testing.T) {
	key := func(s string) []byte { return makeInternalKey([]byte(s), 1, kindPut) }
	addFile := func(level uint64, smallest, largest []byte) []byte {
		buf := binary.AppendUvarint(nil, tagAddFile)
		buf = binary.AppendUvarint(buf, level)
		buf = binary.AppendUvarint(buf, 1)
		buf = binary.AppendUvarint(buf, 100)
		buf = appendLengthPrefixed(buf, smallest)
		return appendLengthPrefixed(buf, largest)
	}

	tests := []struct {
		name string
		buf  []byte
	}{
		{"unknown tag", []byte{99}},
		{"zero tag", []byte{0}},
		{"unknown tag after valid field", []byte{tagLogNum, 1, 6, 0}},
		{"duplicate log num", []byte{tagLogNum, 1, tagLogNum, 2}},
		{"duplicate next file num", []byte{tagNextFileNum, 1, tagNextFileNum, 2}},
		{"duplicate last seq", []byte{tagLastSeq, 1, tagLastSeq, 2}},
		{"uvarint overflow", append([]byte{tagLogNum}, bytes.Repeat([]byte{0xFF}, 10)...)},
		{"delete level out of range", []byte{tagDeleteFile, numLevels, 1}},
		{"add level out of range", addFile(numLevels, key("a"), key("b"))},
		{"smallest too short", addFile(0, []byte("a"), key("b"))},
		{"largest too short", addFile(0, key("a"), nil)},
		{"bad kind", addFile(0, makeInternalKey([]byte("a"), 1, kindSeek+1), key("b"))},
		{"inverted range", addFile(0, key("b"), key("a"))},
		{"key length past end", []byte{tagAddFile, 0, 1, 100, 50, 'a'}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if e, err := decodeVersionEdit(tt.buf); err != errBadEdit {
				t.Fatalf("decode = %+v, %v; want errBadEdit", e, err)
			}
		})
	}
}

func TestVersionEditSingleKeyRange(t *testing.T) {
	e := &versionEdit{}
	e.addFile(0, testFile(1, "k", "k"))
	if _, err := decodeVersionEdit(e.encode()); err != nil {
		t.Fatalf("decode of file with smallest == largest: %v", err)
	}
}

func TestVersionEditDoesNotAlias(t *testing.T) {
	enc := fullEdit().encode()
	got, err := decodeVersionEdit(enc)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	for i := range enc {
		enc[i] = 0xFF
	}
	if !reflect.DeepEqual(got, fullEdit()) {
		t.Fatalf("decoded edit changed after its input was overwritten: %+v", got)
	}
}
