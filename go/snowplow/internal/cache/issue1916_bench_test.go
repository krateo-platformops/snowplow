//go:build unit || integration

// issue1916_bench_test.go — what a record and an eviction cost (#1916). It uses
// nothing the change adds, so the same file measures the code before it.

package cache

import (
	"context"
	"fmt"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

const deps1916 = 12 // dependencies of one answer

func bench1916(b *testing.B, held bool) (*DepTracker, []DepKey) {
	b.Helper()
	d := newDepTracker(1 << 40)
	g := schema.GroupVersionResource{Group: "bench1916.example.io", Version: "v1", Resource: "gadgets"}
	dks := make([]DepKey, deps1916)
	for i := range dks {
		dks[i] = DepKey{GVR: g, Namespace: "krateo-system", Name: fmt.Sprintf("object-%d", i)}
		for h := 0; held && h < 20; h++ {
			d.Record(context.Background(), fmt.Sprintf("holder-%d", h), g, dks[i].Namespace, dks[i].Name)
		}
	}
	return d, dks
}

func keys1916(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%064x", i)
	}
	return out
}

func record1916(ctx context.Context, d *DepTracker, key string, dks []DepKey) {
	for _, dk := range dks {
		d.Record(ctx, key, dk.GVR, dk.Namespace, dk.Name)
	}
}

// One operation is one answer: twelve records, or the removal of twelve.
func BenchmarkIssue1916(b *testing.B) {
	bg := context.Background()
	b.Run("RecordNew", func(b *testing.B) { // a new answer on dependencies others hold
		d, dks := bench1916(b, true)
		keys := keys1916(b.N)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			record1916(bg, d, keys[i], dks)
		}
	})
	b.Run("RecordAgain", func(b *testing.B) { // a refresh that reads what it read before
		d, dks := bench1916(b, true)
		key := keys1916(1)[0]
		record1916(bg, d, key, dks)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			record1916(WithL1KeyContext(bg, key), d, key, dks)
		}
	})
	b.Run("RemoveL1Key", func(b *testing.B) {
		d, dks := bench1916(b, true)
		keys := keys1916(b.N)
		for _, k := range keys {
			record1916(bg, d, k, dks)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			d.RemoveL1Key(keys[i])
		}
	})
	b.Run("AloneComeAndGo", func(b *testing.B) { // every record makes a bucket, every removal ends one
		d, dks := bench1916(b, false)
		key := keys1916(1)[0]
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			record1916(bg, d, key, dks)
			d.RemoveL1Key(key)
		}
	})
	parallel := func(b *testing.B, held bool) { // all processors on the same twelve
		d, dks := bench1916(b, held)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			key := fmt.Sprintf("%p", pb)
			for pb.Next() {
				record1916(bg, d, key, dks)
				d.RemoveL1Key(key)
			}
		})
	}
	b.Run("ParallelComeAndGo", func(b *testing.B) { parallel(b, true) })
	// Nobody else holds the twelve, so buckets end and return under competition. The
	// code before #1916 loses dependencies here: for information, not to compare.
	b.Run("ParallelAlone", func(b *testing.B) { parallel(b, false) })
}
