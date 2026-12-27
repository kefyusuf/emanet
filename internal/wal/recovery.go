package wal

import (
	"fmt"
	"io"
)

// maxRecordSize is the largest encoded record.
const maxRecordSize = headerSize + maxPayloadSize

// recoverTail removes an incomplete last record from the last segment. The size
// of the segment must be the offset of the first record that cannot be read,
// and cause the reason.
//
// Append syncs each record before the next one is written, so a crash can only
// damage the last record. recoverTail returns cause without changing the file
// if the damage does not fit that: removing it could then lose acknowledged
// records.
func (l *Log) recoverTail(cause error) error {
	s := l.last()
	// Read one byte too many to notice a tail that is too long.
	tail, err := io.ReadAll(io.NewSectionReader(s.file, s.size, maxRecordSize+1))
	if err != nil {
		return fmt.Errorf("wal: read segment: %w", err)
	}
	if len(tail) > maxRecordSize || l.hasLaterRecord(tail) {
		return cause
	}

	if err := s.file.Truncate(s.size); err != nil {
		return fmt.Errorf("wal: truncate segment: %w", err)
	}
	l.removed = int64(len(tail))
	return nil
}

// hasLaterRecord reports whether tail shows that the damage is not an
// incomplete last write.
//
// A valid header is enough evidence, even if its payload is damaged too: Append
// starts a record only after the one before it is durable. Not reading payloads
// also keeps the scan linear, whatever lengths the headers claim.
func (l *Log) hasLaterRecord(tail []byte) bool {
	// The damaged record may have lost its length, so a later record can start
	// at any offset.
	for i := 0; i+headerSize <= len(tail); i++ {
		_, n, ok := parseHeader((*[headerSize]byte)(tail[i:]))
		if !ok {
			continue
		}
		lsn := LSN(n)
		if i == 0 {
			// This is the damaged record itself. Another LSN means a gap in the
			// log, not an incomplete write.
			if lsn != l.next {
				return true
			}
			continue
		}
		// Payloads can contain bytes that look like a header. Ignore an LSN that
		// is too high for the number of records that fit before this offset.
		if lsn > l.next && lsn-l.next <= LSN(i/headerSize) {
			return true
		}
	}
	return false
}
