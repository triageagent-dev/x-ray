package memstore_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/triageagent-dev/x-ray/v2/pkg/memstore"
)

// distinctFacts are n comparable facts of about 60 words, none a duplicate of
// another: the most comparisons a full result list costs.
func distinctFacts(n int) []memstore.Item {
	items := make([]memstore.Item, n)
	for i := range items {
		var b strings.Builder
		for w := range 60 {
			fmt.Fprintf(&b, "word%dx%d ", i, w)
		}
		it := memstore.Item{}
		it.ID, it.Kind, it.Status = fmt.Sprintf("i%d", i), memstore.KindStableFact, "active"
		it.Title, it.Content = fmt.Sprintf("fact %d", i), b.String()
		items[i] = it
	}
	return items
}

func BenchmarkClusterNearDuplicates(b *testing.B) {
	for _, n := range []int{10, 40, 100} {
		items := distinctFacts(n)
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				memstore.ClusterNearDuplicates(items)
			}
		})
	}
}

// An item is split into words once, however many it is compared with.
func TestClusterNearDuplicates_SplitsEachItemOnce(t *testing.T) {
	per := func(n int) float64 {
		items := distinctFacts(n)
		return testing.AllocsPerRun(3, func() { memstore.ClusterNearDuplicates(items) }) / float64(n)
	}
	if few, many := per(10), per(80); many > 2*few {
		t.Errorf("%.0f allocations an item among 80, %.0f among 10", many, few)
	}
}
