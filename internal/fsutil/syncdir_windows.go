package fsutil

// SyncDir does nothing because Go cannot sync a directory on Windows. New
// files may therefore not survive a power loss there.
func SyncDir(string) error { return nil }
