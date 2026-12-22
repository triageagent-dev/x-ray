package index

import (
	"fmt"
	"math/rand"
	"slices"
	"sort"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func only(partition string) func(string) bool { return func(p string) bool { return p == partition } }

func hitIDs(rs []CellSearchResult) []string {
	out := make([]string, len(rs))
	for i, r := range rs {
		out[i] = r.Document.ID
	}
	return out
}

// Random inserts, edits, moves between partitions and deletes, checked after
// each round against a plain comparison with every cell that should be there.
func TestCellStore_BlocksMatchAPlainScan(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	s := NewCellStore(nil, zerolog.Nop())
	type cell struct {
		doc IndexEntry
		vec []float32
	}
	want := map[string]cell{}
	parts := []string{"", "a", "b", "c"}
	for round := range 60 {
		for range 40 {
			id := fmt.Sprintf("id-%d", rng.Intn(150))
			if rng.Intn(4) == 0 {
				require.NoError(t, s.Delete(t.Context(), id))
				delete(want, id)
				continue
			}
			c := cell{IndexEntry{ID: id, Kind: fmt.Sprintf("k%d", rng.Intn(3)), Partition: parts[rng.Intn(4)], Subject: parts[rng.Intn(2)]}, randVec(rng, 12)}
			if rng.Intn(10) == 0 {
				c.doc.Tags = []string{SharedTag}
			}
			require.True(t, s.SeedFromEmbedding(c.doc, c.vec))
			want[id] = c
		}
		require.EqualValues(t, len(want), s.CollectionSize())
		q := randVec(rng, 12)
		for _, part := range parts[1:] {
			var exp []CellSearchResult
			for _, c := range want {
				if c.doc.Partition == "" || c.doc.Partition == part || slices.Contains(c.doc.Tags, SharedTag) {
					exp = append(exp, CellSearchResult{Document: c.doc, Score: 0.75 + cosineSim(q, c.vec)/4})
				}
			}
			sort.Slice(exp, func(i, j int) bool { return exp[i].Score > exp[j].Score })
			got := s.searchScoped(q, only(part), scan{})
			require.Equal(t, hitIDs(exp), hitIDs(got), "round %d partition %s", round, part)
			for i := range got {
				require.InDelta(t, exp[i].Score, got[i].Score, 1e-5)
			}
		}
	}
}

// Another partition's cells are not even looked at, and a cell the caller may
// not have takes no place of one it may.
func TestCellStore_AScopedSearchReadsItsOwnPartitionOnly(t *testing.T) {
	s := NewCellStore(nil, zerolog.Nop())
	for i := range 50 {
		require.True(t, s.SeedFromEmbedding(IndexEntry{ID: fmt.Sprintf("theirs-%d", i), Partition: "theirs"}, vec(1, 0, 0)))
	}
	require.True(t, s.SeedFromEmbedding(IndexEntry{ID: "mine", Partition: "mine"}, vec(0, 1, 0)))
	require.True(t, s.SeedFromEmbedding(IndexEntry{ID: "hidden", Partition: "mine"}, vec(1, 0, 0)))
	require.True(t, s.SeedFromEmbedding(IndexEntry{ID: "global"}, vec(0, 1, 1)))
	require.True(t, s.SeedFromEmbedding(IndexEntry{ID: "published", Partition: "theirs", Tags: []string{SharedTag}}, vec(0, 1, 2)))

	var asked []string
	keep := func(e *IndexEntry) bool { asked = append(asked, e.ID); return e.ID != "hidden" }
	got := s.searchScoped(vec(1, 0.5, 0), only("mine"), scan{topK: 3, keep: keep})
	assert.ElementsMatch(t, []string{"mine", "global", "published"}, hitIDs(got))
	for _, id := range asked {
		assert.NotContains(t, id, "theirs")
	}
	assert.Len(t, s.searchAll(vec(1, 0, 0), 0, ""), 54, "no scope reads all")
}

func TestDot_AnyLength(t *testing.T) {
	rng := rand.New(rand.NewSource(12))
	for n := range 40 {
		a, b := randVec(rng, n+1), randVec(rng, n+1)
		var want float32
		for i := range a {
			want += a[i] * b[i]
		}
		assert.InDelta(t, want, dot(a, b), 1e-3)
	}
}
