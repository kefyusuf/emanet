package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// startRun runs the program and returns its address and a function that stops
// it and returns its error.
func startRun(t *testing.T, args ...string) (addr string, stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	logs, stderr := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := run(ctx, args, stderr)
		stderr.Close()
		done <- err
	}()
	sc := bufio.NewScanner(logs)
	for sc.Scan() {
		var entry struct{ Msg, Addr string }
		if err := json.Unmarshal(sc.Bytes(), &entry); err != nil {
			t.Fatalf("log line %q: %v", sc.Text(), err)
		}
		if entry.Msg == "listening" {
			go io.Copy(io.Discard, logs)
			return entry.Addr, func() error { cancel(); return <-done }
		}
	}
	t.Fatalf("run stopped before listening: %v", <-done)
	return "", nil
}

func roundTrip(t *testing.T, addr, request, want string) {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.WriteString(c, request); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(want))
	if n, err := io.ReadFull(c, got); err != nil || string(got) != want {
		t.Fatalf("got %q, %v, want %q", got[:n], err, want)
	}
}

func TestRunKeepsData(t *testing.T) {
	args := []string{"-addr", "127.0.0.1:0", "-data", filepath.Join(t.TempDir(), "data")}
	addr, stop := startRun(t, args...)
	roundTrip(t, addr, "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n", "+OK\r\n")
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	addr, stop = startRun(t, args...)
	roundTrip(t, addr, "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n", "$1\r\nv\r\n")
	if err := stop(); err != nil {
		t.Fatal(err)
	}
}

// Only a log that does not sync every change marks a record as unsynced.
func TestRunSyncInterval(t *testing.T) {
	for interval, want := range map[string]byte{"0": 0, "1h": 1} {
		dir := filepath.Join(t.TempDir(), "data")
		addr, stop := startRun(t, "-addr", "127.0.0.1:0", "-data", dir, "-sync-interval", interval)
		const set = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"
		roundTrip(t, addr, set+set, "+OK\r\n+OK\r\n")
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		log, err := os.ReadFile(filepath.Join(dir, "00000000000000000001.wal"))
		if err != nil {
			t.Fatal(err)
		}
		// Bits 21 to 31 of the second record have the number of unsynced
		// records before it.
		if got := log[len(log)/2+2] >> 5; got != want {
			t.Errorf("-sync-interval %s: %d unsynced records, want %d", interval, got, want)
		}
	}
}

func TestDefaultAddressIsLocal(t *testing.T) {
	host, _, err := net.SplitHostPort(defaultAddr)
	if err != nil || host != "127.0.0.1" {
		t.Errorf("default address is %q, want 127.0.0.1", defaultAddr)
	}
}

func TestRunErrors(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	for name, args := range map[string][]string{
		"unknown flag":        {"-nope"},
		"unexpected argument": {"-data", dir, "extra"},
		"no connections":      {"-data", dir, "-max-conns", "0"},
		"no segment size":     {"-data", dir, "-segment-size", "0"},
		"no snapshot size":    {"-data", dir, "-snapshot-after", "0"},
		"negative interval":   {"-data", dir, "-sync-interval", "-1s"},
		"bad address":         {"-data", dir, "-addr", "127.0.0.1:notaport"},
		"missing parent":      {"-data", filepath.Join(dir, "a", "b")},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel() // Stop at once if run gets as far as serving.
			if err := run(ctx, args, io.Discard); err == nil {
				t.Error("run succeeded, want an error")
			}
		})
	}
	var usage strings.Builder
	if err := run(context.Background(), []string{"-h"}, &usage); !errors.Is(err, flag.ErrHelp) || !strings.Contains(usage.String(), "-data") {
		t.Errorf("-h: got %v and %q", err, usage.String())
	}
}
