package kv

import (
	"fmt"
	"maps"
	"strings"
	"testing"
)

// BenchmarkCopyForSnapshot measures how long writes wait when a snapshot
// starts. The values do not matter, because the copy shares them.
func BenchmarkCopyForSnapshot(b *testing.B) {
	for _, keys := range []int{10_000, 100_000, 1_000_000} {
		b.Run(fmt.Sprintf("keys=%d", keys), func(b *testing.B) {
			data := make(map[string]string)
			value := strings.Repeat("x", 100)
			for i := range keys {
				data[fmt.Sprint("key", i)] = value
			}
			for b.Loop() {
				_ = maps.Clone(data)
			}
		})
	}
}
