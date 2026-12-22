package index

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// batchTestVec returns a 256-dim unit vector distinguished by n.
func batchTestVec(n int) []float32 {
	v := make([]float32, 256)
	v[n%256] = 1
	return v
}

func batchTestDoc(id string) IndexEntry {
	return IndexEntry{
		ID: id, Kind: "event",
		Disposition: "new_issue", // SearchByEmbedding requires a disposition
		Timestamp:   time.Now(),
	}
}

// TestMemoryCellStore_ConcurrentDeleteAndSearch_NoRace exercises Delete
// racing both index read paths concurrently: run with `go test -race`. It makes
// no ordering assertions; the outcomes are inherently racy.
func TestMemoryCellStore_ConcurrentDeleteAndSearch_NoRace(t *testing.T) {
	store := newRawStore(nil)
	ctx := context.Background()
	const total = 50

	for i := 0; i < total; i++ {
		store.SeedFromEmbedding(batchTestDoc(fmt.Sprintf("race-cell-%d", i)), batchTestVec(i))
	}

	var wg sync.WaitGroup
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_ = store.Delete(ctx, fmt.Sprintf("race-cell-%d", i))
		}(i)
	}
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _ = store.SearchByEmbedding(ctx, "", batchTestVec(i%total), time.Time{}, 0, "")
			_ = store.searchAll(batchTestVec(i%total), 5, "")
		}(i)
	}
	wg.Wait()
}
