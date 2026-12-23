package wal

import (
	"errors"
	"io"
)

const (
	// headerSize is the encoded size of length, crc32c, and lsn.
	headerSize = 4 + 4 + 8

	// maxPayloadSize is the largest payload a record can hold.
	maxPayloadSize = 1 << 20
)

var (
	// errTruncated means the input ended in the middle of a record.
	errTruncated = errors.New("wal: truncated record")

	// errCorrupt means a record is invalid: its checksum does not match or its
	// length is above maxPayloadSize.
	errCorrupt = errors.New("wal: corrupt record")

	// errTooLarge means a payload is above maxPayloadSize.
	errTooLarge = errors.New("wal: payload too large")
)

// appendRecord appends an encoded record to dst and returns the extended slice.
//
// Layout, little-endian:
//
//	length  uint32  payload bytes, header excluded
//	crc32c  uint32  over length, lsn, and payload
//	lsn     uint64
//	payload
func appendRecord(dst []byte, lsn uint64, payload []byte) ([]byte, error) {
	return dst, errors.ErrUnsupported // TODO(#3): implement.
}

// readRecord reads the next record from r. It returns io.EOF if r ends cleanly
// before a record, errTruncated if r ends inside one, and errCorrupt if the
// record is invalid. Any other read error is returned as is, possibly wrapped.
func readRecord(r io.Reader) (lsn uint64, payload []byte, err error) {
	return 0, nil, errors.ErrUnsupported // TODO(#3): implement.
}
