package memstore

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func boundStore(n int) (*Store, []string) {
	items := restoreCorpus(n, 60)
	for i := range items {
		items[i].Kind = []string{"note", "watch_item", "stable_fact"}[i%7%3]
		if i%4 > 0 {
			items[i].Tags = []string{fmt.Sprintf("tenant/%d", i%4)}
		}
	}
	s := NewStore()
	s.Restore(items)
	var queries []string
	for i := 0; i < 80; i++ {
		toks := KwTokens(NormalizeQuery(items[(i*7919)%n].Content))
		queries = append(queries, strings.Join(toks[:min(len(toks), 1+i%8)], " "))
	}
	return s, queries
}

// Leaving out the items the trigram overlap cannot bring into the result changes
// nothing: a search with a limit is the head of the one that ranks every item.
func TestKeywordSearch_TheBoundLeavesOutNoResult(t *testing.T) {
	const n = 1500
	s, queries := boundStore(n)
	for _, q := range queries {
		all := s.KeywordSearch(q, "", "", n)
		for _, limit := range []int{1, 3, 10, 50} {
			require.Equal(t, idsOf(all[:min(limit, len(all))]), idsOf(s.KeywordSearch(q, "", "", limit)), "%q limit %d", q, limit)

			mine := func(p string) bool { return p == "1" }
			odd := func(it Item) bool { return it.ID[len(it.ID)-1]%2 == 1 }
			scoped, _, _ := s.KeywordSearchScoredKeep(q, "", "", n, mine, odd)
			got, _, _ := s.KeywordSearchScoredKeep(q, "", "", limit, mine, odd)
			require.Equal(t, idsOf(scoped[:min(limit, len(scoped))]), idsOf(got), "%q scoped %d", q, limit)

			require.Equal(t, idsOf(perKindHead(all, 20, limit)), idsOf(s.KeywordSearchPerKind(q, "", "", 20, limit)), "%q per kind %d", q, limit)
		}
	}
}

// The same with overlaps drawn at random, so that an item at the very edge of the
// bound does take a place.
func TestRankAndLimit_TheBoundIsWideEnough(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	words := []string{"vault", "secret", "probe", "rollout"}
	for range 300 {
		cands, overlaps := make([]Item, 60), map[string]float64{}
		for i := range cands {
			it := &cands[i]
			it.ID, it.Kind = fmt.Sprintf("m-%d", i), []string{"note", "fact"}[rng.Intn(2)]
			for _, w := range words {
				switch rng.Intn(4) {
				case 0:
					it.Title += w + " "
				case 1, 2:
					it.Content += w + " "
				}
			}
			overlaps[it.ID] = float64(rng.Intn(21)) / 20
		}
		overlap := func(it *Item) (float64, bool) { return overlaps[it.ID], false }
		weights := map[string]float64{}
		for _, w := range words {
			weights[w] = 0.2 + rng.Float64()
		}
		q := strings.Join(words, " ")
		all, _ := rankAndLimitPerKind(q, words, cands, nil, overlap, weights, len(cands), 0)
		for _, limit := range []int{1, 3, 10} {
			got, _ := rankAndLimitPerKind(q, words, cands, nil, overlap, weights, limit, 0)
			require.Equal(t, idsOf(all[:min(limit, len(all))]), idsOf(got))
			got, _ = rankAndLimitPerKind(q, words, cands, nil, overlap, weights, len(cands), limit)
			require.Equal(t, idsOf(perKindHead(all, len(all), limit)), idsOf(got))
		}
	}
}

// perKindHead is the first limit of items with at most perKind of a kind.
func perKindHead(items []Item, limit, perKind int) []Item {
	out, count := []Item{}, map[string]int{}
	for _, it := range items {
		if len(out) < limit && count[it.Kind] < perKind {
			count[it.Kind]++
			out = append(out, it)
		}
	}
	return out
}

// The overlap is worked out for the items near the last place, not for all.
func TestRankAndLimit_AsksTheOverlapOfFewItems(t *testing.T) {
	var cands []Item
	for i := range 200 {
		it := Item{}
		it.ID, it.Title = fmt.Sprintf("m-%d", i), "note"
		it.Content = "vault somewhere"
		if i < 20 {
			it.Title = "vault"
		}
		cands = append(cands, it)
	}
	asked := 0
	got, _ := rankAndLimitPerKind("vault", []string{"vault"}, cands, nil, func(*Item) (float64, bool) { asked++; return 0, false }, nil, 10, 0)
	require.Len(t, got, 10)
	require.Equal(t, 20, asked)
}

func BenchmarkKeywordSearch(b *testing.B) {
	for _, n := range []int{5000, 20000} {
		s, queries := boundStore(n)
		b.Run(fmt.Sprintf("items=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				s.KeywordSearch(queries[i%len(queries)], "", "", 10)
			}
		})
	}
}
