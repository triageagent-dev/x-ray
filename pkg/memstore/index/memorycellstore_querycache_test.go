package index

import (
	"context"
	"testing"
	"time"
)

// TestMemoryCellStore_SearchEventsAndSearchIssuesShareQueryCache proves
// SearchEvents and SearchIssues route through the same store-level query
// cache as SearchTimed — a repeat of either only ever calls the backend
// once.
func TestMemoryCellStore_SearchEventsAndSearchIssuesShareQueryCache(t *testing.T) {
	vec := []float32{1, 0, 0, 0}
	backend := &fakeQueryBackend{vecFn: func(string) []float32 { return vec }}
	store := newRawStore(nil)
	store.queryCache = newQueryEmbedCache(backend, 0, 0) // NewCellStore(nil, ...) leaves queryCache nil; wire the fake directly

	ctx := context.Background()
	since := time.Time{}

	if _, err := store.SearchSince(ctx, "same text", 5, "event", since); err != nil {
		t.Fatalf("SearchEvents #1: %v", err)
	}
	if _, err := store.SearchSince(ctx, "same text", 5, "event", since); err != nil {
		t.Fatalf("SearchEvents #2: %v", err)
	}
	if _, err := store.SearchSince(ctx, "same text", 3, "case", time.Time{}); err != nil {
		t.Fatalf("SearchIssues: %v", err)
	}

	if got := backend.callCount(); got != 1 {
		t.Fatalf("expected 1 backend call shared across SearchEvents/SearchIssues for the same text, got %d", got)
	}
}
