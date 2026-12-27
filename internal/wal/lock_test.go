package wal

import (
	"bufio"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestOpenLocksDirectory(t *testing.T) {
	dir := t.TempDir()
	first := mustOpen(t, dir)
	if l, err := Open(dir, Options{}); !errors.Is(err, ErrLocked) {
		if err == nil {
			l.Close()
		}
		t.Fatalf("second Open: err = %v, want ErrLocked", err)
	}
	// The refused Open must not have affected the first log.
	mustAppendLog(t, first, "a")

	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	mustOpen(t, dir)
}

func TestFailedOpenReleasesLock(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, segmentName(1))
	if err := os.WriteFile(path, rawRecord(2, nil), 0o600); err != nil {
		t.Fatal(err)
	}
	if l, err := Open(dir, Options{}); err == nil {
		l.Close()
		t.Fatal("Open accepted a log that starts at LSN 2")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	mustOpen(t, dir)
}

const lockHelperEnv = "EMANET_TEST_LOCK_DIR"

// TestLockHelperProcess is not a test. TestLockAcrossProcesses runs it in a
// child process, where it holds the lock until it is killed.
func TestLockHelperProcess(t *testing.T) {
	dir := os.Getenv(lockHelperEnv)
	if dir == "" {
		t.Skip("only runs as a child process")
	}
	if _, err := Open(dir, Options{}); err != nil {
		os.Stdout.WriteString("error: " + err.Error() + "\n")
		os.Exit(1)
	}
	os.Stdout.WriteString("locked\n")
	os.Stdin.Read(make([]byte, 1)) // Returns if the parent dies.
	os.Exit(0)
}

func TestLockAcrossProcesses(t *testing.T) {
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestLockHelperProcess$")
	cmd.Env = append(os.Environ(), lockHelperEnv+"="+dir)
	if _, err := cmd.StdinPipe(); err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, readErr := bufio.NewReader(stdout).ReadString('\n')

	l, openErr := Open(dir, Options{})
	if openErr == nil {
		l.Close()
	}
	cmd.Process.Kill()
	cmd.Wait()

	if line != "locked\n" {
		t.Fatalf("child printed %q (read error: %v), want \"locked\"", line, readErr)
	}
	if !errors.Is(openErr, ErrLocked) {
		t.Errorf("Open while the child holds the lock: err = %v, want ErrLocked", openErr)
	}
	mustOpen(t, dir) // The killed child no longer holds the lock.
}
