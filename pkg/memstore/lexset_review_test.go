package memstore

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	memoryv1 "github.com/triageagent-dev/x-ray/v2/api/v1"
	xindex "github.com/triageagent-dev/x-ray/v2/pkg/memstore/index"
)

func only(partition string) func(string) bool {
	return func(p string) bool { return p == partition }
}

// A person's own items are weighed by how rare a word is among all notes: a word
// the shared ones are full of may be missing from the person's.
func TestKeywordSearchOwn_WeighsWordsByAllNotes(t *testing.T) {
	s := NewStore()
	for i := range 200 {
		s.Put(partitioned(fmt.Sprintf("shared-%d", i), "Status export pipeline", "status of the export pipeline", ""))
	}
	own := partitioned("own", "remember the gizmo", "it is in the drawer", "")
	own.Scope, own.Tags = ScopePrivate, []string{PrivateOwnerTagPrefix + "alice"}
	s.Put(own)
	assert.Equal(t, []string{"own"}, idsOf(s.KeywordSearchOwn("alice", "gizmo export pipeline status", "", 5)))
	assert.Empty(t, s.KeywordSearchOwn("bob", "gizmo export pipeline status", "", 5))
}

// Tags changed through Mutate move the item to its new partition.
func TestMutate_MovesTheItemToItsPartition(t *testing.T) {
	s := NewStore()
	s.Put(partitioned("x", "Kafka lag", "c", "a"))
	require.True(t, s.Mutate("x", func(it *Item) bool { it.Tags = []string{PartitionTagPrefix + "b"}; return true }))
	for partition, want := range map[string]int{"a": 0, "b": 1} {
		items, _, _ := s.KeywordSearchScoredKeep("kafka lag", "", "", 10, only(partition), nil)
		assert.Len(t, items, want, partition)
		assert.Len(t, s.exactMatches("kafka lag", "", "", only(partition)), want, partition)
	}
}

// Between reading the words of a part and reading its items an item can move, so
// an id can be stale or come from two parts.
func TestCandidates_AreWhereTheSearchMayReadAndOnce(t *testing.T) {
	s := NewStore()
	s.Put(partitioned("moved", "Kafka lag", "c", "b"))
	s.Put(partitioned("mine", "Kafka lag", "c", "a"))
	s.Put(partitioned("common", "Kafka lag", "c", ""))
	own := partitioned("own", "Kafka lag", "c", "")
	s.Put(own)
	all := func(Item) bool { return true }
	ids := []string{"moved", "mine", "gone", "mine", "common", "own"}
	assert.ElementsMatch(t, []string{"mine", "common", "own"}, idsOf(s.candidates(ids, []Item{own}, only("a"), all)))
	assert.ElementsMatch(t, []string{"moved", "mine", "common", "own"}, idsOf(s.candidates(ids, []Item{own}, nil, all)))
}

// The host may share its lock with the store, so its scope is asked without it.
func TestScope_IsAskedWithoutTheLock(t *testing.T) {
	s := NewStore()
	s.Put(partitioned("x", "Kafka lag", "c", "a"))
	scope := func(p string) bool {
		s.Put(partitioned("y", "Redis", "c", "a")) // takes the lock for writing
		return p == "a"
	}
	done := make(chan int)
	go func() {
		items, _, _ := s.KeywordSearchScoredKeep("kafka lag", "", "", 10, scope, nil)
		done <- len(items) + len(s.exactMatches("kafka lag", "", "", scope))
	}()
	select {
	case n := <-done:
		assert.Equal(t, 2, n)
	case <-time.After(10 * time.Second):
		t.Fatal("the scope was asked under the store's lock")
	}
}

// keep gets items that share their slices with the store, without the lock: a
// link replaced meanwhile must not change under it.
func TestKeep_SeesLinksThatDoNotChange(t *testing.T) {
	s := NewStore()
	s.Put(partitioned("x", "Kafka lag", "c", "a"))
	s.Put(partitioned("y", "Redis", "c", "a"))
	link := memoryv1.ThoughtLink{ToID: "y", Relation: ValidThoughtLinkRelationsOrdered[0], Weight: 1}
	require.True(t, s.AddLink("x", link))
	asked := false
	s.KeywordSearchScoredKeep("kafka lag", "", "", 10, nil, func(it Item) bool {
		asked = true
		before := it.Links[0].Weight
		link.Weight = 2
		require.True(t, s.AddLink("x", link))
		assert.Equal(t, before, it.Links[0].Weight)
		return true
	})
	assert.True(t, asked)
}

// A search routed to a subject keeps to the caller's partition as well.
func TestHybridSearch_SubjectRoutingReadsNoOtherPartition(t *testing.T) {
	f := newFixture(t, SearchConfig{
		SubjectRouting: true,
		SamePartition:  func(cell, partition string) bool { return cell == partition },
		Visible: func(it Item, partition string) bool {
			p := PartitionFromTags(it.Tags)
			return p == "" || p == partition
		},
	})
	f.vecs["how far behind is it"] = vec4(1, 0, 0, 0)
	put := func(id, partition string, v []float32) {
		it := partitioned(id, "title of "+id, "text", partition)
		it.Subject = "s"
		f.store.Put(it)
		require.True(t, f.cells.SeedFromEmbedding(xindex.IndexEntry{ID: id, Kind: it.Kind, Subject: "s", Tags: it.Tags, Partition: partition}, v))
	}
	for i := range 200 {
		put(fmt.Sprintf("theirs-%d", i), "theirs", vec4(1, 0, 0, 0))
	}
	put("a-common", "", vec4(1, 0, 0, 0)) // one hit it may see, so nothing falls back to a full scan
	put("mine", "mine", vec4(0.6, 0.8, 0, 0))
	assert.Equal(t, []string{"a-common", "mine"}, resultIDs(f.search.HybridSearch(context.Background(), "how far behind is it", "", "s", "mine", 5)))
}
