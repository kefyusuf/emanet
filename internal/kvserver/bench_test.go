package kvserver

import (
	"bufio"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kefyusuf/emanet/internal/kv"
)

// BenchmarkSet measures SET over TCP with values of 100 bytes. Each client waits
// for a reply before it sends the next command.
func BenchmarkSet(b *testing.B) {
	for _, mode := range []struct {
		name     string
		interval time.Duration
	}{{"always", 0}, {"interval=1s", time.Second}} {
		for _, clients := range []int{1, 8, 64} {
			b.Run(fmt.Sprintf("sync=%s/clients=%d", mode.name, clients), func(b *testing.B) {
				store, err := kv.Open(b.TempDir(), kv.Options{SyncInterval: mode.interval})
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { store.Close() })
				benchmarkSet(b, store, clients)
			})
		}
	}
}

func benchmarkSet(b *testing.B, store Store, clients int) {
	const keysPerClient = 1000
	server := start(b, store, Config{})
	value := strings.Repeat("x", 100)
	latencies := make([][]time.Duration, clients)
	var sent atomic.Int64
	var wg sync.WaitGroup
	begin := make(chan struct{})
	for id := range clients {
		conn := server.dial(b)
		conn.SetDeadline(time.Time{})
		wg.Go(func() {
			br := bufio.NewReader(conn)
			<-begin
			for i := 0; sent.Add(1) <= int64(b.N); i++ {
				request := command("SET", fmt.Sprintf("client%d-key%d", id, i%keysPerClient), value)
				start := time.Now()
				if _, err := io.WriteString(conn, request); err != nil {
					b.Error(err)
					return
				}
				if reply, err := br.ReadString('\n'); err != nil || reply != "+OK\r\n" {
					b.Errorf("got %q, %v, want OK", reply, err)
					return
				}
				latencies[id] = append(latencies[id], time.Since(start))
			}
		})
	}
	b.ResetTimer()
	close(begin)
	wg.Wait()
	b.StopTimer()

	all := slices.Concat(latencies...)
	if len(all) == 0 {
		return
	}
	slices.Sort(all)
	percentile := func(p int) float64 {
		return float64(all[(len(all)*p+99)/100-1].Microseconds()) / 1000
	}
	b.ReportMetric(float64(len(all))/b.Elapsed().Seconds(), "set/s")
	b.ReportMetric(percentile(50), "p50-ms")
	b.ReportMetric(percentile(99), "p99-ms")
	b.ReportMetric(float64(all[len(all)-1].Microseconds())/1000, "max-ms")
}
