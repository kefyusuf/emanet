package broker

import (
	"encoding/binary"
	"errors"
)

// A change is stored as one WAL payload: a kind byte, then the fields of that
// kind. Numbers are little-endian and times are Unix nanoseconds.
//
//	enqueue         queue length u8 | queue | type length u8 | type | payload
//	reserve, extend id u64 | attempt u32 | deadline i64
//	fail            id u64 | retry time i64
//	others          id u64
//
// The ID of a job is the LSN of its enqueue record, which therefore holds none.
// The payload takes the rest of the record.
const (
	maxNameSize    = 128
	maxPayloadSize = 512 << 10
)

type recordKind uint8

// These numbers are stored on disk. Do not change or reuse them.
const (
	kindEnqueue recordKind = 1
	kindReserve recordKind = 2
	kindExtend  recordKind = 3
	kindAck     recordKind = 4
	kindFail    recordKind = 5
	kindDead    recordKind = 6
	kindRequeue recordKind = 7
	kindDelete  recordKind = 8
)

// record is one change. Only the fields of its kind are set.
type record struct {
	kind    recordKind
	id      uint64
	attempt uint32
	at      int64 // Deadline of a lease, or the earliest time of a retry.
	queue   string
	jobType string
	payload []byte
}

var errInvalidRecord = errors.New("broker: invalid record")

// validName reports whether s can name a queue or a job type.
func validName(s string) bool {
	if len(s) == 0 || len(s) > maxNameSize {
		return false
	}
	for _, c := range []byte(s) {
		switch {
		case 'a' <= c && c <= 'z', '0' <= c && c <= '9', c == '.', c == '_', c == '-':
		default:
			return false
		}
	}
	return true
}

// encodeRecord encodes r. The names must be valid.
func encodeRecord(r record) []byte {
	b := []byte{byte(r.kind)}
	if r.kind == kindEnqueue {
		b = append(b, byte(len(r.queue)))
		b = append(b, r.queue...)
		b = append(b, byte(len(r.jobType)))
		b = append(b, r.jobType...)
		return append(b, r.payload...)
	}
	b = binary.LittleEndian.AppendUint64(b, r.id)
	switch r.kind {
	case kindReserve, kindExtend:
		b = binary.LittleEndian.AppendUint32(b, r.attempt)
		b = binary.LittleEndian.AppendUint64(b, uint64(r.at))
	case kindFail:
		b = binary.LittleEndian.AppendUint64(b, uint64(r.at))
	}
	return b
}

// decodeRecord decodes b. The payload of the result shares the memory of b.
// It enforces the limits on names and payloads, so they are part of the format:
// raising them is safe, but lowering them makes existing data unreadable.
func decodeRecord(b []byte) (record, error) {
	if len(b) == 0 {
		return record{}, errInvalidRecord
	}
	r := record{kind: recordKind(b[0])}
	b = b[1:]

	if r.kind == kindEnqueue {
		var ok bool
		if r.queue, b, ok = cutName(b); !ok {
			return record{}, errInvalidRecord
		}
		if r.jobType, b, ok = cutName(b); !ok || len(b) > maxPayloadSize {
			return record{}, errInvalidRecord
		}
		r.payload = b
		return r, nil
	}

	size := 8
	switch r.kind {
	case kindReserve, kindExtend:
		size = 8 + 4 + 8
	case kindFail:
		size = 8 + 8
	case kindAck, kindDead, kindRequeue, kindDelete:
	default:
		return record{}, errInvalidRecord
	}
	if len(b) != size {
		return record{}, errInvalidRecord
	}
	r.id = binary.LittleEndian.Uint64(b)
	if r.id == 0 {
		return record{}, errInvalidRecord
	}
	switch r.kind {
	case kindReserve, kindExtend:
		r.attempt = binary.LittleEndian.Uint32(b[8:])
		r.at = int64(binary.LittleEndian.Uint64(b[12:]))
		if r.attempt == 0 || r.at <= 0 {
			return record{}, errInvalidRecord
		}
	case kindFail:
		r.at = int64(binary.LittleEndian.Uint64(b[8:]))
		if r.at <= 0 {
			return record{}, errInvalidRecord
		}
	}
	return r, nil
}

// cutName reads a length byte and a name from the start of b.
func cutName(b []byte) (name string, rest []byte, ok bool) {
	if len(b) == 0 || int(b[0]) > len(b)-1 {
		return "", nil, false
	}
	end := 1 + int(b[0]) // A byte would overflow at 255.
	name, rest = string(b[1:end]), b[end:]
	return name, rest, validName(name)
}
