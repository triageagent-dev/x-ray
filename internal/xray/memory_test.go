package xray

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/pkg/memstore"
)

func newTestStore() *MemoryStore {
	return NewMemoryStore()
}

func upsertItem(t *testing.T, s *MemoryStore, id, kind, scope, title, content, subject string, tags []string) string {
	t.Helper()
	res, errMsg := s.Upsert(context.Background(), id, kind, scope, title, content, subject, "", "", nil, tags)
	require.Empty(t, errMsg)
	return res.ID
}

// upsertEventItem is upsertItem plus an eventDate, for tests covering the
// event_time reader annotation (docs/todo/graphiti-comparison-refinement.md
// item #1).
func upsertEventItem(t *testing.T, s *MemoryStore, id, kind, scope, title, content, subject, eventDate string) string {
	t.Helper()
	res, errMsg := s.Upsert(context.Background(), id, kind, scope, title, content, subject, "", eventDate, nil, nil)
	require.Empty(t, errMsg)
	return res.ID
}

// seedLinkedItem writes a MemoryItem directly into the ephemeral store with
// an explicit Status and Links — Upsert has no parameter for either (nothing
// in this codebase currently writes ThoughtLinks through Upsert; see
// cellsync.go Persist's comment on Links having no MemoryItem counterpart),
// so tests covering Search's ThoughtLink expansion
// (docs/todo/graphiti-comparison-refinement.md item #4) bypass Upsert the
// same way seedSystemConfig does for its own unsettable field.
func seedLinkedItem(s *MemoryStore, id, kind, scope, title, content, subject, status string, links []mcell.ThoughtLink) {
	s.eng.Put(itemOfView(&MemoryItem{
		ID:      id,
		Kind:    kind,
		Scope:   scope,
		Subject: subject,
		Title:   title,
		Content: content,
		Status:  status,
		Links:   links,
	}, s.instance))
}

// seedSystemConfig writes a system_configuration item directly into s.items,
// bypassing the Upsert guard. Use only in tests that verify filtering behaviour.
func seedSystemConfig(s *MemoryStore, id, subject string, tags []string) {
	s.eng.Put(memstore.Item{MemoryCellSpec: mcell.MemoryCellSpec{
		ID:      id,
		Kind:    "system_configuration",
		Scope:   "global",
		Subject: subject,
		Title:   "Config",
		Content: "system prompt",
		Status:  "active",
		Tags:    tags,
	}})
}

// ── Upsert ────────────────────────────────────────────────────────────────────

func TestMemoryStore_UpsertUpdate(t *testing.T) {
	s := newTestStore()
	id := upsertItem(t, s, "", "stable_fact", "public", "Title", "v1", "", nil)

	res, errMsg := s.Upsert(context.Background(), id, "stable_fact", "public", "Title", "v2", "", "", "", nil, nil)
	assert.Empty(t, errMsg)
	assert.Equal(t, id, res.ID)
	assert.Equal(t, "updated", res.Status)

	it := s.GetItem(id)
	require.NotNil(t, it)
	assert.Equal(t, "v2", it.Content)
}

// TestMemoryStore_UpsertUpdatesCRBackedItem guards the restart case: an item may
// exist only as a cell (seeded by an earlier pod) and never have been written by
// this pod. Upsert-by-id must then report "updated", not "created", and preserve
// the original CreatedAt.
func TestMemoryStore_UpsertUpdatesCRBackedItem(t *testing.T) {
	created := time.Date(2026, 6, 2, 10, 19, 50, 0, time.UTC)
	cell := &mcell.MemoryCell{
		ObjectMeta: metav1.ObjectMeta{Name: "cell-prior", Namespace: "avatar"},
		Spec: mcell.MemoryCellSpec{
			ID: "prior-pod-id", Kind: "system_identity", Scope: "global",
			Subject: "Illia", Title: "Illia", Content: "v1",
			Status: "active", CreatedAt: metav1.NewTime(created),
		},
	}

	s := newTestStore()
	s.MirrorCell(cell)

	res, errMsg := s.Upsert(context.Background(), "prior-pod-id",
		"system_identity", "global", "Illia", "v2", "Illia", "", "", nil, nil)
	require.Empty(t, errMsg)
	assert.Equal(t, "prior-pod-id", res.ID)
	assert.Equal(t, "updated", res.Status, "CR-backed item must report updated, not created")
	require.NotNil(t, res.Item)
	assert.Equal(t, "v2", res.Item.Content)
	assert.True(t, res.Item.CreatedAt.Equal(created),
		"original CreatedAt must be preserved, got %s", res.Item.CreatedAt)
}

// TestMemoryStore_PrivateNoteOwnerScoped guards the SSE privacy model: a private
// note (scope=private) must never reach the shared broadcast that every client
// subscribes to, but it MUST reach its owner's own channel so the note appears
// live in their UI.
func TestMemoryStore_PrivateNoteOwnerScoped(t *testing.T) {
	s := newTestStore()
	shared, stopShared := s.hub.Subscribe("")        // anonymous / other clients (empty hash)
	owner, stopOwner := s.hub.Subscribe("user-hash") // the note's owner
	defer stopShared()
	defer stopOwner()

	// Control: a normal kind broadcasts an upsert event to all clients.
	upsertItem(t, s, "", "stable_fact", "public", "Public", "shared body", "", nil)
	select {
	case <-shared:
	case <-time.After(time.Second):
		t.Fatal("expected an upsert broadcast for a non-personal item")
	}
	<-owner // owner is also a client, so it receives the shared event too

	// A private note must NOT hit the shared/anonymous channel...
	upsertItem(t, s, "", "note", "private", "Secret", "private meeting plan", "user-hash", nil)
	select {
	case f := <-shared:
		t.Fatalf("private note must not be broadcast to other clients, got: %s", f.Data)
	case <-time.After(100 * time.Millisecond):
		// no event — correct.
	}

	// ...but it MUST reach the owner's channel.
	select {
	case f := <-owner:
		var got struct {
			Op   string
			Item MemoryItem
		}
		require.NoError(t, json.Unmarshal(f.Data, &got))
		assert.Equal(t, "upsert", got.Op)
		assert.Equal(t, "note", got.Item.Kind)
		assert.Equal(t, "private meeting plan", got.Item.Content)
	case <-time.After(time.Second):
		t.Fatal("owner must receive their own private note over SSE")
	}
}

func TestMemoryStore_UpsertValidation(t *testing.T) {
	s := newTestStore()
	tests := []struct {
		name, kind, scope, content string
	}{
		{"missing kind", "", "public", "body"},
		{"missing scope", "stable_fact", "", "body"},
		{"missing content", "stable_fact", "public", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, errMsg := s.Upsert(context.Background(), "", tt.kind, tt.scope, "t", tt.content, "", "", "", nil, nil)
			assert.NotEmpty(t, errMsg)
		})
	}
}

func TestMemoryStore_UpsertPreservesImageOnEmptyUpdate(t *testing.T) {
	s := newTestStore()
	id := upsertItem(t, s, "", "stable_fact", "public", "T", "body", "", nil)
	// First upsert with image
	imgData := map[string]mcell.DataEntry{"image": {Bytes: "imgdata", Mime: "image/jpeg"}}
	s.Upsert(context.Background(), id, "stable_fact", "public", "T", "body", "", "", "", imgData, nil) //nolint:errcheck

	// Second upsert with nil data — should not wipe existing image
	s.Upsert(context.Background(), id, "stable_fact", "public", "T", "body2", "", "", "", nil, nil) //nolint:errcheck

	it := s.GetItem(id)
	require.NotNil(t, it)
	img, ok := it.Data["image"]
	assert.True(t, ok, "image entry should be preserved when not re-supplied")
	assert.Equal(t, "imgdata", img.Bytes)
}

// ── Get / GetItem ─────────────────────────────────────────────────────────────

// ── Delete ────────────────────────────────────────────────────────────────────

func TestMemoryStore_Delete(t *testing.T) {
	s := newTestStore()
	id := upsertItem(t, s, "", "stable_fact", "public", "T", "body", "", nil)
	assert.True(t, s.Delete(id))
	assert.False(t, s.Delete(id), "second delete should return false")
	assert.Nil(t, s.Get(id))
}

// ── List ──────────────────────────────────────────────────────────────────────

func TestMemoryStore_List(t *testing.T) {
	s := newTestStore()
	upsertItem(t, s, "", "stable_fact", "public", "A", "a", "alice", nil)
	upsertItem(t, s, "", "recent_change", "public", "B", "b", "bob", nil)
	upsertItem(t, s, "", "stable_fact", "public", "C", "c", "alice", nil)

	all := s.List("", "", "", 100)
	assert.Len(t, all, 3)

	byKind := s.List("stable_fact", "", "", 100)
	assert.Len(t, byKind, 2)

	bySubject := s.List("", "", "alice", 100)
	assert.Len(t, bySubject, 2)

	limited := s.List("", "", "", 1)
	assert.Len(t, limited, 1)
}

func TestMemoryStore_List_HidesSystemConfiguration(t *testing.T) {
	s := newTestStore()
	seedSystemConfig(s, "cfg-1", "docs", nil)
	upsertItem(t, s, "", "stable_fact", "public", "Fact", "val", "", nil)

	all := s.List("", "", "", 100)
	assert.Len(t, all, 1, "system_configuration should be hidden from List with no kind filter")

	// system_configuration is reserved internal config — never shared via the
	// List API regardless of scope, so an explicit kind filter must NOT expose it
	// (isPrivateItem treats it as private). It is loaded only via ConfigWatcher.
	cfg := s.List("system_configuration", "", "", 100)
	assert.Empty(t, cfg, "system_configuration must stay hidden even with an explicit kind filter")
}

func TestMemoryStore_List_HidesAgentNotes(t *testing.T) {
	s := newTestStore()
	upsertItem(t, s, "", "note", "private", "Note", "ephemeral", "", nil)
	upsertItem(t, s, "", "stable_fact", "public", "Fact", "durable", "", nil)

	all := s.List("", "", "", 100)
	assert.Len(t, all, 1)
}

// ── Search (keyword mode) ─────────────────────────────────────────────────────

func TestMemoryStore_KeywordSearch(t *testing.T) {
	s := newTestStore()
	upsertItem(t, s, "", "stable_fact", "public", "Go concurrency", "channels and goroutines", "", nil)
	upsertItem(t, s, "", "stable_fact", "public", "Python async", "asyncio and coroutines", "", nil)

	results := s.Search(context.Background(), "goroutine", "", "", 10)
	require.Len(t, results, 1)
	assert.Equal(t, "Go concurrency", results[0].Title)
}

func TestMemoryStore_KeywordSearch_SubjectFilter(t *testing.T) {
	s := newTestStore()
	upsertItem(t, s, "", "stable_fact", "public", "Go", "content", "alice", nil)
	upsertItem(t, s, "", "stable_fact", "public", "Go", "content", "bob", nil)

	results := s.Search(context.Background(), "Go", "", "alice", 10)
	require.Len(t, results, 1)
	assert.Equal(t, "alice", results[0].Subject)
}

func TestMemoryStore_KeywordSearch_EmptyQuery(t *testing.T) {
	s := newTestStore()
	upsertItem(t, s, "", "stable_fact", "public", "T", "body", "", nil)
	assert.Nil(t, s.Search(context.Background(), "", "", "", 10))
}

func TestMemoryStore_KeywordSearch_HidesSystemConfiguration(t *testing.T) {
	s := newTestStore()
	seedSystemConfig(s, "cfg-2", "docs", nil)
	upsertItem(t, s, "", "stable_fact", "public", "Public fact", "open", "", nil)

	results := s.Search(context.Background(), "secret", "", "", 10)
	assert.Len(t, results, 0, "system_configuration must not appear in general search")
}

func TestMemoryStore_KeywordSearch_KindFilter(t *testing.T) {
	s := newTestStore()
	upsertItem(t, s, "", "stable_fact", "public", "Fact one", "alpha", "", nil)
	upsertItem(t, s, "", "recent_change", "public", "Change one", "alpha", "", nil)

	results := s.Search(context.Background(), "alpha", "stable_fact", "", 10)
	require.Len(t, results, 1)
	assert.Equal(t, "stable_fact", results[0].Kind)
}

// ── KeywordSearch (direct) ────────────────────────────────────────────────────

// TestMemoryStore_KeywordSearchPerKind_Fairness guards the fix for the graph
// search starving small categories: over a skewed store where one kind vastly
// outnumbers another and BOTH match the query, a flat limit fills with the
// dominant kind and the small kind never surfaces. Per-kind fairness caps each
// kind so the small category still appears. Mirrors the live "persona" case
// (97 events vs 36 concerns all matching, but the graph showed no concerns).
func TestMemoryStore_KeywordSearchPerKind_Fairness(t *testing.T) {
	s := newTestStore()
	// A dominant kind (60 events) and a small kind (10 concerns) all match
	// "persona". Events additionally carry the query word in the TITLE, so they
	// outrank the concerns (query in content only) — reproducing the live skew
	// where the dominant kind fills the top of the ranking.
	for i := 0; i < 60; i++ {
		upsertItem(t, s, "", "event", "public", "persona persona schedule", "persona persona detail", "", nil)
	}
	for i := 0; i < 10; i++ {
		upsertItem(t, s, "", "active_concern", "public", "incident report", "a persona-related concern", "", nil)
	}

	// Flat limit of 20 (no fairness): the 60 higher-ranked events fill all 20
	// slots, so not one concern surfaces.
	flat := s.KeywordSearch("persona", "", "", 20)
	flatConcerns := 0
	for _, it := range flat {
		if it.Kind == "active_concern" {
			flatConcerns++
		}
	}
	assert.Equal(t, 0, flatConcerns, "flat limit must starve concerns (events outrank and fill the limit)")

	// Per-kind fairness: at most 5 per kind → concerns are guaranteed to appear.
	fair := s.KeywordSearchPerKind("persona", "", "", 100, 5)
	fairEvents, fairConcerns := 0, 0
	for _, it := range fair {
		switch it.Kind {
		case "event":
			fairEvents++
		case "active_concern":
			fairConcerns++
		}
	}
	assert.LessOrEqual(t, fairEvents, 5, "events must be capped at perKind")
	assert.Equal(t, 5, fairConcerns, "per-kind fairness must surface concerns the flat limit starved")
}

func TestMemoryStore_KeywordSearch_UnderscoreInContent(t *testing.T) {
	s := newTestStore()
	upsertItem(t, s, "", "system_identity", "global", "Auth Service", "handles JWT token validation", "docs", nil)

	assert.Len(t, s.KeywordSearch("JWT_token", "", "", 10), 1, "underscore in content query must match")
}

// ── AllItems ─────────────────────────────────────────────────

func TestMemoryStore_AllItems(t *testing.T) {
	s := newTestStore()
	upsertItem(t, s, "", "stable_fact", "public", "T1", "b", "alice", nil)
	upsertItem(t, s, "", "stable_fact", "public", "T2", "b", "bob", nil)
	seedSystemConfig(s, "cfg-3", "docs", nil)

	all := s.AllItems("alice")
	assert.Len(t, all, 1)
	assert.Empty(t, s.AllItems("nobody"))
}

// ── Concurrency ───────────────────────────────────────────────────────────────

func TestMemoryStore_ConcurrentUpsert(t *testing.T) {
	s := newTestStore()
	s.SetWriteDedup(false) // fifty identical writes must stay fifty cells here
	var wg sync.WaitGroup
	const n = 50
	ids := make([]string, n)
	var mu sync.Mutex

	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, _ := s.Upsert(context.Background(), "", "stable_fact", "public", "T", "body", "", "", "", nil, nil)
			mu.Lock()
			ids[i] = res.ID
			mu.Unlock()
		}(i)
	}
	wg.Wait()

	seen := make(map[string]struct{})
	for _, id := range ids {
		assert.NotEmpty(t, id)
		seen[id] = struct{}{}
	}
	assert.Len(t, seen, n, "each concurrent upsert should produce a unique ID")
}

// ── private note tenant isolation ─────────────────────────────────────────────

// TestSearchMemoryNoAgentNoteLeakAcrossUsers verifies that a private note
// belonging to user A is never returned when searching as user B (kind=""
// general search).
func TestSearchMemoryNoAgentNoteLeakAcrossUsers(t *testing.T) {
	s := newTestStore()
	userA := stableUserID("azure:user-a-oid")
	userB := stableUserID("azure:user-b-oid")

	// User A has a personal note (scope=private).
	upsertItem(t, s, "", "note", "private", "Meeting note", "discussed project timelines", userA, nil)
	// Some shared knowledge both users can see.
	upsertItem(t, s, "", "stable_fact", "public", "Shared fact", "discussed project timelines", "", nil)

	// subject=userB search — A's note must not leak; userB has no own items so result is empty.
	results := s.Search(context.Background(), "discussed", "", userB, 10)
	for _, r := range results {
		assert.NotEqual(t, "private", r.Scope, "private notes must never leak through general search")
		assert.NotEqual(t, userA, r.Subject, "userA's items must not appear in userB search")
	}

	// subject="" (no filter) — shared fact IS reachable, the private note must still be hidden.
	all := s.Search(context.Background(), "discussed", "", "", 10)
	allTitles := make([]string, len(all))
	for i, r := range all {
		allTitles[i] = r.Title
		assert.NotEqual(t, "private", r.Scope, "private notes must not appear in kind-agnostic search")
	}
	assert.Contains(t, allTitles, "Shared fact", "shared stable_fact must appear in subject-agnostic search")

	// Explicit kind=note + correct subject — user A can find own note.
	own := s.Search(context.Background(), "discussed", "note", userA, 10)
	require.Len(t, own, 1)
	assert.Equal(t, userA, own[0].Subject)

	// Storage-layer privacy: a private cell is hidden whenever subject is empty,
	// regardless of the requested kind. The tenant boundary is enforced by the
	// scope=private guard, so callers cannot reach another user's note by passing
	// kind=note with an empty subject.
	unscoped := s.Search(context.Background(), "discussed", "note", "", 10)
	require.Empty(t, unscoped, "private note must not be returned when subject is empty")
}

// TestKeywordSearchMapSubjectEquality verifies that subject filtering uses exact
// equality, not substring match (e.g. "abc" must not match "abcd").
func TestKeywordSearchMapSubjectEquality(t *testing.T) {
	s := newTestStore()
	short := stableUserID("azure:short")
	// Craft a subject that is a prefix of `short` to simulate the old Contains bug.
	prefix := short[:8]

	upsertItem(t, s, "", "note", "private", "Private note", "secret content", short, nil)

	// Search with the prefix subject — must return nothing (exact match required).
	results := s.KeywordSearch("secret", "note", prefix, 10)
	assert.Empty(t, results, "partial subject match must not return items")

	// Exact subject — must return the note.
	exact := s.KeywordSearch("secret", "note", short, 10)
	assert.Len(t, exact, 1)
}

// ── debounced stats flusher (ADR-047) ────────────────────────────────────────

// TestStatsFlusher_SearchMarksDirtyNotFlushSync proves the hot path only flips a
// flag — it does NOT write synchronously. N searches collapse to one pending
// flush, not N etcd writes.
func TestStatsFlusher_SearchMarksDirtyNotFlushSync(t *testing.T) {
	s := newTestStore()
	assert.False(t, s.statsDirty.Load(), "fresh store starts clean")

	for range 10 {
		s.Search(context.Background(), "anything", "", "", 5)
	}
	// All ten searches set the same flag — coalesced, not ten writes.
	assert.True(t, s.statsDirty.Load(), "search marks stats dirty")
}

// TestStatsFlusher_VoiceAndFlushStatsMarkDirty: voice tracking and the exported
// FlushStats (wired to login/logout) both go through the dirty flag.
func TestStatsFlusher_VoiceAndFlushStatsMarkDirty(t *testing.T) {
	s := newTestStore()
	s.TrackVoiceCall()
	assert.True(t, s.statsDirty.Load(), "voice call marks dirty")

	s.statsDirty.Store(false)
	s.FlushStats() // exported entry point used by the session store
	assert.True(t, s.statsDirty.Load(), "FlushStats marks dirty (no synchronous write)")
}

// TestStatsFlusher_TickConsumesDirty: the background loop clears the flag when it
// flushes. With no writer wired, flushStats is a no-op, but the Swap still runs —
// so after a tick the store is clean again and an idle next tick does nothing.
func TestStatsFlusher_TickConsumesDirty(t *testing.T) {
	s := newTestStore()
	ctx, cancel := context.WithCancel(context.Background())
	s.markStatsDirty()
	require.True(t, s.statsDirty.Load())

	// Fast tick so the test is quick; the loop Swaps the flag to false on flush.
	s.StartStatsFlusher(ctx, 10*time.Millisecond)
	assert.Eventually(t, func() bool { return !s.statsDirty.Load() }, time.Second, 5*time.Millisecond,
		"flusher tick consumes the dirty flag")
	cancel()
}

// TestStatsFlusher_DisabledOnZeroInterval: a non-positive interval starts no loop.
func TestStatsFlusher_DisabledOnZeroInterval(t *testing.T) {
	s := newTestStore()
	s.markStatsDirty()
	s.StartStatsFlusher(context.Background(), 0) // disabled
	// Nothing consumes the flag — it stays set (loop never started).
	assert.True(t, s.statsDirty.Load(), "zero interval disables the flusher")
}

// An id names a private item for its subject only: another caller cannot overwrite
// it, turn it public or take over its subject by upserting that id.
func TestUpsert_PrivateItemIsNotWritableBySomeoneElse(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	res, msg := s.Upsert(ctx, "note-1", "note", "private", "mine", "original", "alice", "", "", nil, nil)
	require.Empty(t, msg)
	require.Equal(t, "note-1", res.ID)

	_, msg = s.Upsert(ctx, "note-1", "note", "public", "taken", "overwritten", "mallory", "", "", nil, nil)
	assert.Equal(t, "id is not available", msg)

	got := s.GetItem("note-1")
	require.NotNil(t, got)
	assert.Equal(t, "original", got.Content)
	assert.Equal(t, "private", got.Scope)
	assert.Equal(t, "alice", got.Subject)

	// The owner can still update it.
	_, msg = s.Upsert(ctx, "note-1", "note", "private", "mine", "edited", "alice", "", "", nil, nil)
	assert.Empty(t, msg)
	assert.Equal(t, "edited", s.GetItem("note-1").Content)
}
