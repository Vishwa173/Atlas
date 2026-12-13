package kv

import (
	"encoding/binary"
	"errors"
	"slices"
)

// OpKind identifies what an Op does to the store.
type OpKind uint8

const (
	OpGet OpKind = iota + 1
	OpPut
	OpDelete
	// OpAppend appends Value to the key's current value, or sets it if the
	// key has none.
	OpAppend
)

func (k OpKind) valid() bool {
	return k >= OpGet && k <= OpAppend
}

// Op is one client request as it travels through the Raft log. Every node
// decodes the same bytes and applies the same Op, in log order.
//
// ClientID and Seq identify the request for deduplication: a client numbers
// its requests 1, 2, 3, ... and retries a request with the same Seq until it
// gets an answer, so an Op whose Seq is not above the last one applied for
// its client is a duplicate.
type Op struct {
	Kind     OpKind
	ClientID uint64
	Seq      uint64
	Key      []byte
	Value    []byte // set only for OpPut and OpAppend
}

var errBadOp = errors.New("kv: malformed op")

// encodeOp serializes op as kind byte | uvarint clientID | uvarint seq |
// uvarint keylen | key | uvarint valuelen | value.
func encodeOp(op Op) []byte {
	buf := make([]byte, 0, 1+3*binary.MaxVarintLen64+len(op.Key)+len(op.Value))
	buf = append(buf, byte(op.Kind))
	buf = binary.AppendUvarint(buf, op.ClientID)
	buf = binary.AppendUvarint(buf, op.Seq)
	buf = binary.AppendUvarint(buf, uint64(len(op.Key)))
	buf = append(buf, op.Key...)
	buf = binary.AppendUvarint(buf, uint64(len(op.Value)))
	buf = append(buf, op.Value...)
	return buf
}

// decodeOp parses bytes written by encodeOp. The returned Op does not alias
// data. It rejects unknown kinds, truncated fields and trailing bytes.
func decodeOp(data []byte) (Op, error) {
	if len(data) == 0 || !OpKind(data[0]).valid() {
		return Op{}, errBadOp
	}
	op := Op{Kind: OpKind(data[0])}
	d := opDecoder{buf: data[1:]}
	op.ClientID = d.uvarint()
	op.Seq = d.uvarint()
	op.Key = d.bytes()
	op.Value = d.bytes()
	if d.err != nil || len(d.buf) != 0 {
		return Op{}, errBadOp
	}
	return op, nil
}

// opDecoder reads fields from buf in order. The first failure is sticky:
// later reads return zero values and the error is checked once at the end.
type opDecoder struct {
	buf []byte
	err error
}

func (d *opDecoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.buf)
	if n <= 0 {
		d.err = errBadOp
		return 0
	}
	d.buf = d.buf[n:]
	return v
}

func (d *opDecoder) bytes() []byte {
	n := d.uvarint()
	if d.err != nil {
		return nil
	}
	if n > uint64(len(d.buf)) {
		d.err = errBadOp
		return nil
	}
	b := slices.Clone(d.buf[:n])
	d.buf = d.buf[n:]
	return b
}
