// Package wal implements a segmented, append-only write-ahead log.
//
// The log treats payloads as opaque bytes, so different stores can share the
// implementation while each keeps its own log directory.
package wal
