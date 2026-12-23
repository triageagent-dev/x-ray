package memstore

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	memoryv1 "github.com/triageagent-dev/x-ray/v2/api/v1"
)

// FilteredKeep gives what filtering the list of Filtered gives, in the same
// order, as copies, and takes room for that alone.
func TestFilteredKeep_IsFilteredOfWhatIsKept(t *testing.T) {
	s := NewStore()
	items := make([]Item, 3000)
	for i := range items {
		items[i] = Item{MemoryCellSpec: memoryv1.MemoryCellSpec{
			ID: fmt.Sprint("i", i), Kind: []string{"note", "watch_item"}[i%2], Status: []string{"active", "stale"}[i%3/2],
			Content: "text", Tags: []string{fmt.Sprint("service/s", i%500)},
		}}
	}
	s.Restore(items)
	keep := func(it Item) bool { return it.Tags[0] == "service/s7" }
	var want []Item
	for _, it := range s.Filtered("active", "watch_item", "", "", "", 0) {
		if keep(it) {
			want = append(want, it)
		}
	}
	got := s.FilteredKeep("active", "watch_item", keep)
	require.NotEmpty(t, want)
	require.Equal(t, want, got)
	require.Equal(t, s.Filtered("active", "note", "", "", "", 0), s.FilteredKeep("active", "note", nil))

	got[0].Tags[0] = "changed"
	require.Equal(t, want, s.FilteredKeep("active", "watch_item", keep), "a caller gets copies")

	r := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			s.FilteredKeep("active", "watch_item", keep)
		}
	})
	require.Less(t, r.AllocedBytesPerOp(), int64(16<<10))
}
