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
	header := func(i int) (length int, unsynced, lsn LSN, ok bool) {
		if i+headerSize > len(tail) {
			return 0, 0, 0, false
		}
		n, u, id, ok := parseHeader((*[headerSize]byte)(tail[i:]))
		return int(n), LSN(u), LSN(id), ok
	}

	// Follow the intact headers first. They show where each payload ends, so
	// bytes in it that look like a header are not mistaken for one. Trust a
	// length only if the next record or the end of the file is there, because
	// bytes may be missing.
	start := 0
	length, unsynced, lsn, ok := header(start)
	if ok && lsn != l.next {
		return true // A gap in the log, not an incomplete write.
	}
	for ok {
		// The records before lsn were synced, except for the last unsynced ones.
		if lsn-l.next > unsynced {
			return true
		}
		end := start + headerSize + length
		if end == len(tail) {
			return false
		}
		want := lsn + 1
		length, unsynced, lsn, ok = header(end)
		if !ok || lsn != want {
			break
		}
		start = end
	}

	// From here on, a later record can start at any offset. Payloads can still
	// contain bytes that look like a header. Ignore an LSN that is too high for
	// the number of records that fit before the offset.
	for i := start + 1; i+headerSize <= len(tail); i++ {
		_, unsynced, lsn, ok := header(i)
		if ok && lsn > l.next && lsn-l.next <= LSN(i/headerSize) && lsn-l.next > unsynced {
			return true
		}
	}
	return false
}
