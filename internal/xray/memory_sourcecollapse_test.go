package xray

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
)

// ── Source collapse: rank on facts, read the episode ──

// TestMemoryStore_SourceCollapse_DanglingSourceKeepsFact: a fact whose source
// is missing or superseded is returned as itself rather than dropped.
func TestMemoryStore_SourceCollapse_DanglingSourceKeepsFact(t *testing.T) {
	s := newTestStore()
	seedLinkedItem(s, "gone", "episode", "public", "Superseded episode", "old", "", "superseded", nil)
	seedLinkedItem(s, "f1", "stable_fact", "public", "gizmo fact one", "gizmo fact one", "", "active",
		[]mcell.ThoughtLink{{ToID: "gone", Relation: "derived_from"}})
	seedLinkedItem(s, "f2", "stable_fact", "public", "gizmo fact two", "gizmo fact two", "", "active",
		[]mcell.ThoughtLink{{ToID: "missing", Relation: "derived_from"}})

	s.SetSourceCollapse("derived_from")
	results := s.Search(context.Background(), "gizmo", "", "", 10)
	ids := make([]string, 0, len(results))
	for _, r := range results {
		ids = append(ids, r.ID)
	}
	assert.ElementsMatch(t, []string{"f1", "f2"}, ids)
}

// TestMemoryStore_SourceCollapse_RespectsSubjectVisibility: an episode owned
// by another subject is never surfaced through a fact's link.
func TestMemoryStore_SourceCollapse_RespectsSubjectVisibility(t *testing.T) {
	s := newTestStore()
	seedLinkedItem(s, "ep-b", "episode", "public", "Episode of B", "narrative", "conv-b", "active", nil)
	seedLinkedItem(s, "f1", "stable_fact", "public", "gizmo fact", "gizmo fact", "conv-a", "active",
		[]mcell.ThoughtLink{{ToID: "ep-b", Relation: "derived_from"}})

	s.SetSourceCollapse("derived_from")
	results := s.Search(context.Background(), "gizmo", "", "conv-a", 10)
	require.Len(t, results, 1)
	assert.Equal(t, "f1", results[0].ID, "the cross-subject source is hidden; the fact stands in")
}

// TestMemoryStore_SourceCollapse_FanoutControlsSourceDiversity: with the
// candidate pool sized to exactly `limit` (fanout=1), every top-ranked
// candidate can come from the same source episode, so source-collapse
// returns only that one episode; a wider pool (fanout large enough) is
// needed to let a lower-ranked second episode's facts survive into the
// collapsed result. Ranking is pinned deterministically by the lexical
// scorer (ADR-030): episode A's facts match the query token in the title,
// which lexScore rewards twice — once for the whole-query title-contains
// bonus, once for the per-token title match — while episode B's facts match
// the token only in content, a single, much smaller bonus. That gap holds
// regardless of map iteration order, so A's facts always outrank B's.
func TestMemoryStore_SourceCollapse_FanoutControlsSourceDiversity(t *testing.T) {
	s := newTestStore()
	seedLinkedItem(s, "epA", "episode", "public", "Episode A", "narrative A", "", "active", nil)
	seedLinkedItem(s, "epB", "episode", "public", "Episode B", "narrative B", "", "active", nil)
	for _, id := range []string{"a1", "a2", "a3"} {
		seedLinkedItem(s, id, "stable_fact", "public", "gizmo "+id, "gizmo "+id, "", "active",
			[]mcell.ThoughtLink{{ToID: "epA", Relation: "derived_from"}})
	}
	for _, id := range []string{"b1", "b2"} {
		seedLinkedItem(s, id, "stable_fact", "public", "topic "+id, "mentions gizmo in "+id, "", "active",
			[]mcell.ThoughtLink{{ToID: "epB", Relation: "derived_from"}})
	}

	s.SetSourceCollapse("derived_from")
	const limit = 3

	s.SetCandidateFanout(1)
	narrow := s.Search(context.Background(), "gizmo", "", "", limit)
	narrowIDs := make([]string, 0, len(narrow))
	for _, r := range narrow {
		narrowIDs = append(narrowIDs, r.ID)
	}
	assert.Equal(t, []string{"epA"}, narrowIDs, "fanout=1: the top-limit pool is all epA facts, so only epA surfaces")

	s.SetCandidateFanout(10)
	wide := s.Search(context.Background(), "gizmo", "", "", limit)
	wideIDs := make([]string, 0, len(wide))
	for _, r := range wide {
		wideIDs = append(wideIDs, r.ID)
	}
	assert.ElementsMatch(t, []string{"epA", "epB"}, wideIDs, "a wider pool lets epB's lower-ranked facts survive the collapse")
}

// TestMemoryStore_SetLinks writes links onto an ephemeral item and reports
// false for an unknown id.
func TestMemoryStore_SetLinks(t *testing.T) {
	s := newTestStore()
	id := upsertItem(t, s, "f1", "stable_fact", "public", "fact", "fact body", "", nil)
	require.True(t, s.SetLinks(id, []mcell.ThoughtLink{{ToID: "ep1", Relation: "derived_from"}}))
	got := s.GetItem(id)
	require.Len(t, got.Links, 1)
	assert.Equal(t, "ep1", got.Links[0].ToID)
	assert.False(t, s.SetLinks("nope", nil))
}

func countID(ids []string, id string) int {
	n := 0
	for _, x := range ids {
		if x == id {
			n++
		}
	}
	return n
}
