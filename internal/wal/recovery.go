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
// A crash can damage any record that was not synced, and later ones can still be
// intact. recoverTail removes them all, because the log must not have gaps. It
// returns cause without changing the file if a durable record may be damaged:
// Append keeps unsynced records within maxRecordSize, and later records show
// what was synced before them.
func (l *Log) recoverTail(cause error) error {
	s := l.last()
	// Read one byte too many to notice a tail that is too long.
	tail, err := io.ReadAll(io.NewSectionReader(s.file, s.size, maxRecordSize+1))
	if err != nil {
		return fmt.Errorf("wal: read segment: %w", err)
	}
	if len(tail) > maxRecordSize || l.durableRecordDamaged(tail) {
		return cause
	}

	if err := s.file.Truncate(s.size); err != nil {
		return fmt.Errorf("wal: truncate segment: %w", err)
	}
	l.removed = int64(len(tail))
	return nil
}

// durableRecordDamaged reports whether tail shows that the damaged record at its
// start was already durable, or that the log has a gap there.
//
// A valid header of a later record is enough evidence, even if its payload is
// damaged too. Not reading payloads also keeps the scan linear, whatever lengths
// the headers claim.
func (l *Log) durableRecordDamaged(tail []byte) bool {
	// The damaged record may have lost its length, so a later record can start
	// at any offset.
	for i := 0; i+headerSize <= len(tail); i++ {
		_, unsynced, n, ok := parseHeader((*[headerSize]byte)(tail[i:]))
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
		//
		// The records before lsn were synced, except for the last unsynced ones.
		if lsn > l.next && lsn-l.next <= LSN(i/headerSize) && lsn-l.next > LSN(unsynced) {
			return true
		}
	}
	return false
}
