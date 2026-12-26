package kv

import (
	"encoding/binary"
	"errors"
)

// An operation is stored as one WAL payload:
//
//	kind u8 | key length u16 | key | value
//
// The key length is little-endian. The value takes the rest of the payload,
// and a delete has none. The WAL already protects the payload with a checksum.
const opHeaderSize = 3

type opKind uint8

// These numbers are stored on disk. Do not change or reuse them.
const (
	opSet    opKind = 1
	opDelete opKind = 2
)

type op struct {
	kind  opKind
	key   string
	value string
}

var errInvalidOp = errors.New("invalid operation")

// encodeOp encodes o. The key must not be longer than MaxKeySize.
func encodeOp(o op) []byte {
	b := make([]byte, 0, opHeaderSize+len(o.key)+len(o.value))
	b = append(b, byte(o.kind))
	b = binary.LittleEndian.AppendUint16(b, uint16(len(o.key)))
	b = append(b, o.key...)
	return append(b, o.value...)
}

// decodeOp decodes payload. It does not check MaxKeySize and MaxValueSize, so
// lowering a limit does not make existing data unreadable.
func decodeOp(payload []byte) (op, error) {
	if len(payload) < opHeaderSize {
		return op{}, errInvalidOp
	}
	kind, rest := opKind(payload[0]), payload[opHeaderSize:]
	keyLen := int(binary.LittleEndian.Uint16(payload[1:]))
	if keyLen > len(rest) {
		return op{}, errInvalidOp
	}
	o := op{kind: kind, key: string(rest[:keyLen]), value: string(rest[keyLen:])}
	switch {
	case kind == opSet:
		return o, nil
	case kind == opDelete && o.value == "":
		return o, nil
	}
	return op{}, errInvalidOp
}
