package wal

import (
	"bytes"
	"fmt"
	"io"
)

// maxRecordSize is the largest encoded record.
const maxRecordSize = headerSize + maxPayloadSize

// recoverTail removes an incomplete last record. l.size must be the offset of
// the first record that cannot be read, and cause the reason.
//
// Append syncs each record before the next one is written, so a crash can only
// damage the last record. recoverTail returns cause without changing the file
// if the damage does not fit that: removing it could then lose acknowledged
// records.
func (l *Log) recoverTail(cause error) error {
	// Read one byte too many to notice a tail that is too long.
	tail, err := io.ReadAll(io.NewSectionReader(l.file, l.size, maxRecordSize+1))
	if err != nil {
		return fmt.Errorf("wal: read segment: %w", err)
	}
	if len(tail) > maxRecordSize || l.hasLaterRecord(tail) {
		return cause
	}

	if err := l.file.Truncate(l.size); err != nil {
		return fmt.Errorf("wal: truncate segment: %w", err)
	}
	l.removed = int64(len(tail))
	return nil
}

// hasLaterRecord reports whether tail contains a valid record that shows that
// the damage is not an incomplete last write.
func (l *Log) hasLaterRecord(tail []byte) bool {
	// The damaged record may have lost its length, so a later record can start
	// at any offset.
	for i := 0; i+headerSize <= len(tail); i++ {
		lsn, _, err := readRecord(bytes.NewReader(tail[i:]))
		if err != nil {
			continue
		}
		// A valid record at the start was rejected because of its LSN. That is
		// a gap in the log, not an incomplete write.
		if i == 0 || LSN(lsn) > l.next {
			return true
		}
	}
	return false
}
