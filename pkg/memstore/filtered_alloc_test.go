package memstore

import (
	"fmt"
	"testing"

	memoryv1 "github.com/triageagent-dev/x-ray/v2/api/v1"
)

// A filter that keeps a few items does not take room for all of them.
func TestFiltered_TakesRoomForWhatItReturns(t *testing.T) {
	s := NewStore()
	items := make([]Item, 5000)
	for i := range items {
		kind := "note"
		if i < 3 {
			kind = "watch_item"
		}
		items[i] = Item{MemoryCellSpec: memoryv1.MemoryCellSpec{ID: fmt.Sprint("i", i), Kind: kind, Status: "active"}}
	}
	s.Restore(items)
	r := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if got := s.Filtered("active", "watch_item", "", "", "", 0); len(got) != 3 {
				b.Fatalf("%d items", len(got))
			}
		}
	})
	if r.AllocedBytesPerOp() > 64<<10 {
		t.Fatalf("%d bytes a call for 3 of 5000 items", r.AllocedBytesPerOp())
	}
	t.Logf("%d bytes a call", r.AllocedBytesPerOp())
}
