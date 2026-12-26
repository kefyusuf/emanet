package wal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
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

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// appendRecord appends an encoded record to dst and returns the extended slice.
//
// Layout, little-endian:
//
//	length  uint32  payload bytes, header excluded
//	crc32c  uint32  over length, lsn, and payload
//	lsn     uint64
//	payload
func appendRecord(dst []byte, lsn uint64, payload []byte) ([]byte, error) {
	if len(payload) > maxPayloadSize {
		return dst, errTooLarge
	}

	var header [headerSize]byte
	binary.LittleEndian.PutUint32(header[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint64(header[8:16], lsn)
	binary.LittleEndian.PutUint32(header[4:8], checksum(&header, payload))

	dst = append(dst, header[:]...)
	return append(dst, payload...), nil
}

// readRecord reads the next record from r. It returns io.EOF if r ends cleanly
// before a record, errTruncated if r ends inside one, and errCorrupt if the
// record is invalid. Any other read error is returned as is, possibly wrapped.
func readRecord(r io.Reader) (lsn uint64, payload []byte, err error) {
	var header [headerSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		// io.EOF means that no bytes were read, which is a clean end.
		if err == io.ErrUnexpectedEOF {
			err = errTruncated
		}
		return 0, nil, err
	}

	// The checksum is not verified yet, so length cannot be trusted. Check it
	// before allocating.
	length := binary.LittleEndian.Uint32(header[0:4])
	if length > maxPayloadSize {
		return 0, nil, errCorrupt
	}

	payload = make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		// The header promised a payload, so io.EOF is not a clean end here.
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			err = errTruncated
		}
		return 0, nil, err
	}

	if checksum(&header, payload) != binary.LittleEndian.Uint32(header[4:8]) {
		return 0, nil, errCorrupt
	}
	return binary.LittleEndian.Uint64(header[8:16]), payload, nil
}

// checksum returns the CRC-32C of the length and lsn fields in header followed
// by payload. It skips the crc32c field itself.
func checksum(header *[headerSize]byte, payload []byte) uint32 {
	crc := crc32.Update(0, castagnoli, header[0:4])
	crc = crc32.Update(crc, castagnoli, header[8:16])
	return crc32.Update(crc, castagnoli, payload)
}
