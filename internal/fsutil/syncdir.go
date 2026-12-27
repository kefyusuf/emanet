//go:build !windows

// Package fsutil has file system helpers for durable storage.
package fsutil

import (
	"errors"
	"os"
)

// SyncDir makes the entries of dir durable.
func SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}
