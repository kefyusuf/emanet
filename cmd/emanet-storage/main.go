// Command emanet-storage serves the durable key-value store over TCP.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/kefyusuf/emanet/internal/kv"
	"github.com/kefyusuf/emanet/internal/kvserver"
	"github.com/kefyusuf/emanet/internal/wal"
)

const (
	// defaultAddr is local because the server has no authentication or TLS.
	defaultAddr = "127.0.0.1:7379"

	shutdownTimeout = 10 * time.Second
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := run(ctx, os.Args[1:], os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "emanet-storage:", err)
		os.Exit(1)
	}
}

// run serves until ctx ends. It writes logs to stderr.
func run(ctx context.Context, args []string, stderr io.Writer) (err error) {
	flags := flag.NewFlagSet("emanet-storage", flag.ContinueOnError)
	flags.SetOutput(stderr)
	addr := flags.String("addr", defaultAddr, "address to listen on")
	dir := flags.String("data", "data", "data directory; its parent must exist")
	maxConns := flags.Int("max-conns", 128, "largest number of open connections")
	segmentSize := flags.Int64("segment-size", wal.DefaultSegmentSize, "largest size of a log segment in bytes")
	snapshotAfter := flags.Int64("snapshot-after", kv.DefaultSnapshotAfter, "write a snapshot after this many bytes of changes")
	syncInterval := flags.Duration("sync-interval", 0, "how long an acknowledged change can stay unsynced and be lost on a power loss; 0 syncs every change first")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	if *maxConns < 1 {
		return errors.New("-max-conns must be at least 1")
	}
	if *segmentSize < 1 {
		return errors.New("-segment-size must be at least 1")
	}
	if *snapshotAfter < 1 {
		return errors.New("-snapshot-after must be at least 1")
	}
	if *syncInterval < 0 {
		return errors.New("-sync-interval must not be negative")
	}
	logger := slog.New(slog.NewJSONHandler(stderr, nil))

	logger.Info("opening store", "dir", *dir)
	store, err := kv.Open(*dir, kv.Options{
		SegmentSize:   *segmentSize,
		SyncInterval:  *syncInterval,
		SnapshotAfter: *snapshotAfter,
		Logger:        logger,
	})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	if n := store.RemovedBytes(); n > 0 {
		logger.Warn("removed incomplete records from the end of the log", "bytes", n)
	}

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	if a, ok := ln.Addr().(*net.TCPAddr); ok && !a.IP.IsLoopback() {
		logger.Warn("listening on a network address without authentication or TLS")
	}
	logger.Info("listening", "addr", ln.Addr().String())

	srv := kvserver.New(store, kvserver.Config{MaxConns: *maxConns, Logger: logger})
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	select {
	case err = <-served:
	case <-ctx.Done():
		logger.Info("shutting down")
	}
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	return errors.Join(err, srv.Shutdown(ctx))
}
