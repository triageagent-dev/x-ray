package engine

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestWatchStoredNotes_SQLiteStoreIsNotPolled(t *testing.T) {
	st, err := OpenSQLiteNotes(filepath.Join(t.TempDir(), "n.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, ok := any(st).(interface {
		Versions(context.Context) (map[string]string, error)
	}); ok {
		t.Fatal("the SQLite store serves one replica and has no version")
	}
	r := NewRegistry(nil, EmbedFingerprint{}, 1, 0, false, testLogger())
	r.SetNotesStore(st)
	done := make(chan struct{})
	go func() { r.WatchStoredNotes(context.Background(), time.Hour); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Watch should return at once for a store with no version")
	}
	if err := r.ReloadStoredNotes(context.Background()); err != nil {
		t.Fatal(err)
	}
}
