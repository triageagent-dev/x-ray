package memstore

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	xindex "github.com/triageagent-dev/x-ray/v2/pkg/memstore/index"
)

// sole is the one part of a store whose items are of no partition.
func (l *lexSet) sole() *lexPart {
	if len(l.parts) > 1 || len(l.parts) == 1 && l.parts[""] == nil {
		panic("the store has partitions")
	}
	if p := l.parts[""]; p != nil {
		return p
	}
	return &lexPart{kw: NewTrigramIndex(), vocab: newVocabIndex()}
}

func partitioned(id, title, content, partition string, tags ...string) Item {
	var it Item
	it.ID, it.Kind, it.Title, it.Content, it.Status, it.Confidence = id, "stable_fact", title, content, "active", "high"
	it.Tags = tags
	if partition != "" {
		it.Tags = append(it.Tags, PartitionTagPrefix+partition)
	}
	return it
}

// Every channel of a scoped search (words, exact name, meaning) reads the
// caller's partition, the common cells and the shared ones. The predicates are
// never even asked about a cell of another partition, and however many better
// matches others hold, the caller's own is found.
func TestHybridSearch_ReadsNoOtherPartition(t *testing.T) {
	var asked []string
	visible := func(tags []string, partition string) bool {
		p := PartitionFromTags(tags)
		return HasSharedTag(tags) || p == "" || p == partition
	}
	f := newFixture(t, SearchConfig{
		SamePartition: func(cell, partition string) bool { return cell == partition },
		Visible: func(it Item, partition string) bool {
			asked = append(asked, it.ID)
			return visible(it.Tags, partition)
		},
		DocVisible: func(doc xindex.IndexEntry, partition string) bool {
			asked = append(asked, doc.ID)
			return visible(doc.Tags, partition)
		},
	})
	f.vecs["kafka consumer lag"] = vec4(1, 0, 0, 0)
	put := func(it Item, v []float32) {
		f.store.Put(it)
		require.True(t, f.cells.SeedFromEmbedding(xindex.IndexEntry{ID: it.ID, Kind: it.Kind, Title: it.Title, Content: it.Content, Tags: it.Tags, Partition: PartitionFromTags(it.Tags)}, v))
	}
	for i := range 100 {
		put(partitioned(fmt.Sprintf("theirs-%d", i), "kafka consumer lag", "kafka consumer lag", "theirs"), vec4(1, 0, 0, 0))
	}
	put(partitioned("mine", "lag of a kafka consumer", "the consumer falls behind", "mine"), vec4(0.6, 0.8, 0, 0))
	put(partitioned("common", "consumer lag on kafka", "applies to all", ""), vec4(0.5, 0.5, 0.5, 0))
	put(partitioned("published", "kafka lag, consumer side", "published by another", "theirs", SharedTag), vec4(0.5, 0.5, 0, 0.5))

	for _, full := range []bool{false, true} {
		asked = nil
		var got []SearchResult
		if full {
			got = f.search.HybridSearchFull(context.Background(), "kafka consumer lag", "", "", "mine", 5)
		} else {
			got = f.search.HybridSearch(context.Background(), "kafka consumer lag", "", "", "mine", 5)
		}
		assert.ElementsMatch(t, []string{"mine", "common", "published"}, resultIDs(got), "full=%v", full)
		for _, id := range asked {
			require.NotContains(t, id, "theirs", "full=%v", full)
		}
	}
	asked = nil
	all := f.search.HybridSearchFull(context.Background(), "kafka consumer lag", "", "", PartitionAll, 20)
	require.NotEmpty(t, all)
	assert.Contains(t, all[0].Item.ID, "theirs", "the operator view reads all")
}

// An item that moves, is shared, expires, turns private or goes is found where it
// is now and nowhere else.
func TestLexSet_FollowsTheItem(t *testing.T) {
	s := NewStore()
	in := func(partition string) []string {
		items, _, _ := s.KeywordSearchScoredKeep("kafka lag", "", "", 10, func(p string) bool { return p == partition }, nil)
		exact := s.exactMatches("kafka lag", "", "", func(p string) bool { return p == partition })
		require.Equal(t, idsOf(items), idsOf(exact), "the two channels disagree")
		return idsOf(items)
	}
	it := partitioned("x", "Kafka lag", "c", "a")
	s.Put(it)
	assert.Equal(t, []string{"x"}, in("a"))
	assert.Empty(t, in("b"))

	it.Tags = []string{PartitionTagPrefix + "b"}
	s.Put(it)
	assert.Empty(t, in("a"))
	assert.Equal(t, []string{"x"}, in("b"))

	it.Tags = append(it.Tags, SharedTag)
	s.Put(it)
	assert.Equal(t, []string{"x"}, in("a"))

	it.Title = "Redis"
	s.Put(it)
	assert.Empty(t, in("a"))
	it.Title = "Kafka lag"
	s.Put(it)
	assert.Equal(t, []string{"x"}, in("a"))

	it.Scope = ScopePrivate
	s.Put(it)
	assert.Empty(t, in("a"))
	assert.False(t, s.Indexed("x"))
	it.Scope = ""
	s.Put(it)
	require.True(t, s.Expire("x"))
	assert.Empty(t, in("a"))
	assert.Empty(t, s.lex.parts, "nothing is left behind")
	assert.Empty(t, s.lex.home)
	assert.Empty(t, s.lex.private)
}
