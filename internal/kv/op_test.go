package kv

import (
	"bytes"
	"fmt"
	"testing"
)

func TestOpRoundTrip(t *testing.T) {
	ops := []Op{
		{Kind: OpGet, ClientID: 1, Seq: 1, Key: []byte("k")},
		{Kind: OpPut, ClientID: 7, Seq: 300, Key: []byte("key"), Value: []byte("value")},
		{Kind: OpPut, ClientID: 1 << 63, Seq: 1<<64 - 1, Key: []byte{}, Value: []byte{}},
		{Kind: OpDelete, ClientID: 2, Seq: 9, Key: bytes.Repeat([]byte("x"), 1000)},
		{Kind: OpAppend, ClientID: 3, Seq: 4, Key: []byte("k"), Value: []byte("tail")},
	}
	for _, want := range ops {
		got, err := decodeOp(encodeOp(want))
		if err != nil {
			t.Fatalf("decodeOp(%+v): %v", want, err)
		}
		if got.Kind != want.Kind || got.ClientID != want.ClientID || got.Seq != want.Seq ||
			!bytes.Equal(got.Key, want.Key) || !bytes.Equal(got.Value, want.Value) {
			t.Fatalf("round trip: got %+v, want %+v", got, want)
		}
	}
}

func TestDecodeOpDoesNotAlias(t *testing.T) {
	data := encodeOp(Op{Kind: OpPut, ClientID: 1, Seq: 1, Key: []byte("k"), Value: []byte("v")})
	op, err := decodeOp(data)
	if err != nil {
		t.Fatal(err)
	}
	for i := range data {
		data[i] = 0xff
	}
	if string(op.Key) != "k" || string(op.Value) != "v" {
		t.Fatalf("decoded op changed with its input: %+v", op)
	}
}

func TestDecodeOpRejectsMalformed(t *testing.T) {
	valid := encodeOp(Op{Kind: OpPut, ClientID: 5, Seq: 6, Key: []byte("key"), Value: []byte("value")})
	cases := map[string][]byte{
		"empty":          nil,
		"kind zero":      {0, 1, 1, 0, 0},
		"unknown kind":   {byte(OpAppend) + 1, 1, 1, 0, 0},
		"trailing bytes": append(append([]byte{}, valid...), 0),
		"bad varint":     {byte(OpGet), 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80},
	}
	for n := range len(valid) {
		cases[fmt.Sprintf("truncated to %d bytes", n)] = valid[:n]
	}
	for name, data := range cases {
		if _, err := decodeOp(data); err != errBadOp {
			t.Errorf("%s: decodeOp(%x) = %v, want errBadOp", name, data, err)
		}
	}
}
