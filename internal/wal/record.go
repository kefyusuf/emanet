package wal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

const (
	// headerSize is the encoded size of length, lsn, header_crc, and
	// payload_crc.
	headerSize = 4 + 8 + 4 + 4

	// maxPayloadSize is the largest payload a record can hold.
	maxPayloadSize = 1 << 20

	// lengthBits is how many bits of the length field hold the length. The rest
	// hold the number of unsynced records.
	lengthBits  = 21
	maxUnsynced = 1<<(32-lengthBits) - 1
)

var (
	// errTruncated means the input ended in the middle of a record.
	errTruncated = errors.New("wal: truncated record")

	// errCorrupt means a record is invalid: a checksum does not match or its
	// length is above maxPayloadSize.
	errCorrupt = errors.New("wal: corrupt record")

	// errTooLarge means a payload is above maxPayloadSize.
	errTooLarge = errors.New("wal: payload too large")
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// RecordSize returns how many bytes a record with payload takes in the log.
func RecordSize(payload []byte) int64 { return headerSize + int64(len(payload)) }

// appendRecord appends an encoded record to dst and returns the extended slice.
//
// Layout, little-endian:
//
//	length       uint32  payload bytes, header excluded, in the low 21 bits;
//	                     unsynced in the high 11 bits
//	lsn          uint64
//	header_crc   uint32  CRC-32C over length and lsn
//	payload_crc  uint32  CRC-32C over lsn and payload
//	payload
//
// The separate header_crc lets a reader trust length before it reads the
// payload, so a damaged length is not mistaken for a cut record. payload_crc
// covers lsn to tie the payload to its own header.
//
// unsynced is how many records directly before this one were not known to be
// durable when it was written. It must not be above maxUnsynced. Recovery uses
// it to tell an incomplete write from damage to a durable record.
func appendRecord(dst []byte, lsn uint64, unsynced uint32, payload []byte) ([]byte, error) {
	if len(payload) > maxPayloadSize {
		return dst, errTooLarge
	}

	var header [headerSize]byte
	binary.LittleEndian.PutUint32(header[0:4], unsynced<<lengthBits|uint32(len(payload)))
	binary.LittleEndian.PutUint64(header[4:12], lsn)
	binary.LittleEndian.PutUint32(header[12:16], headerChecksum(&header))
	binary.LittleEndian.PutUint32(header[16:20], payloadChecksum(&header, payload))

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

	length, _, lsn, ok := parseHeader(&header)
	if !ok {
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

	if payloadChecksum(&header, payload) != binary.LittleEndian.Uint32(header[16:20]) {
		return 0, nil, errCorrupt
	}
	return lsn, payload, nil
}

// parseHeader returns the length, unsynced, and lsn fields. ok is false if the header is
// damaged or length is above maxPayloadSize.
func parseHeader(header *[headerSize]byte) (length, unsynced uint32, lsn uint64, ok bool) {
	if headerChecksum(header) != binary.LittleEndian.Uint32(header[12:16]) {
		return 0, 0, 0, false
	}
	// A checksum detects accidental damage only, so still limit length. Readers
	// allocate that many bytes.
	field := binary.LittleEndian.Uint32(header[0:4])
	length = field & (1<<lengthBits - 1)
	if length > maxPayloadSize {
		return 0, 0, 0, false
	}
	return length, field >> lengthBits, binary.LittleEndian.Uint64(header[4:12]), true
}

// headerChecksum returns the CRC-32C of the length and lsn fields.
func headerChecksum(header *[headerSize]byte) uint32 {
	return crc32.Checksum(header[0:12], castagnoli)
}

// payloadChecksum returns the CRC-32C of the lsn field followed by payload.
func payloadChecksum(header *[headerSize]byte, payload []byte) uint32 {
	crc := crc32.Checksum(header[4:12], castagnoli)
	return crc32.Update(crc, castagnoli, payload)
}
