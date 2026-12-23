package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// heldStore stops the first Sync for which stop says so, before it writes, until
// release is closed.
type heldStore struct {
	*SQLiteNotes
	stop          func(NotesData) bool
	once          sync.Once
	held, release chan struct{}
}

func (h *heldStore) Sync(ctx context.Context, label string, d NotesData) error {
	if h.stop(d) {
		h.once.Do(func() { close(h.held); <-h.release })
	}
	return h.SQLiteNotes.Sync(ctx, label, d)
}

func has(d NotesData, key string) bool { _, ok := d.Files["memory/"+key+".md"]; return ok }

// Two notes saved at the same moment are both in the store when both calls have
// returned.
func TestRemember_TwoAtOnceAreBothStored(t *testing.T) {
	ctx := context.Background()
	r, st, _ := storeRegistry(t, filepath.Join(t.TempDir(), "x.db"))
	h := &heldStore{SQLiteNotes: st, held: make(chan struct{}), release: make(chan struct{}),
		stop: func(d NotesData) bool { return has(d, "p/one") && !has(d, "p/two") }}
	r.SetNotesStore(h)
	save := func(key string) chan struct{} {
		done := make(chan struct{})
		go func() {
			defer close(done)
			if _, err := r.Remember(ctx, "mem.t", Note{Text: "note " + key, Key: key}); err != nil {
				t.Errorf("remember %s: %v", key, err)
			}
		}()
		return done
	}
	<-save("p/seed")
	one := save("p/one")
	<-h.held
	two := save("p/two")
	select { // it may wait for the first write; give it the chance not to
	case <-two:
	case <-time.After(100 * time.Millisecond):
	}
	close(h.release)
	<-one
	<-two
	d, err := st.Load(ctx, "mem.t")
	if err != nil || d == nil || !has(*d, "p/seed") || !has(*d, "p/one") || !has(*d, "p/two") {
		t.Fatalf("a saved note is not in the store: %v", err)
	}
}

// The same for a map kept in a snapshot file.
func TestRemember_ManyAtOnceAreAllInTheFile(t *testing.T) {
	ctx := context.Background()
	for range 5 {
		emb := &quietEmbedder{}
		r := NewRegistry(emb, EmbedFingerprint{Model: "q", Dims: 4}, 1, 0, true, testLogger())
		dir := t.TempDir()
		r.SetSnapshotDir(dir)
		var wg sync.WaitGroup
		for i := range 12 {
			wg.Go(func() {
				if _, err := r.Remember(ctx, "notes", Note{Text: fmt.Sprint("note ", i), Key: fmt.Sprint("p/", i)}); err != nil {
					t.Errorf("remember %d: %v", i, err)
				}
			})
		}
		wg.Wait()
		snap, err := ReadSnapshotWith(snapshotPathFor(dir, "notes"), SnapshotKeys{})
		if err != nil {
			t.Fatal(err)
		}
		if len(snap.Body.Files) != 12 {
			t.Fatalf("%d of 12 saved notes are in the file", len(snap.Body.Files))
		}
	}
}

// quietEmbedder is safe for calls at once.
type quietEmbedder struct{}

func (quietEmbedder) EmbedBatch(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, s := range texts {
		out[i] = []float32{float32(len(s)), 1, 2, 3}
	}
	return out, nil
}

func (quietEmbedder) EmbedQuery(context.Context, string) ([]float32, error) {
	return []float32{1, 1, 2, 3}, nil
}

// A write that is under way when its map is removed does not bring it back.
func TestRemoveNotesMap_AWriteUnderWayDoesNotBringItBack(t *testing.T) {
	ctx := context.Background()
	r, st, _ := storeRegistry(t, filepath.Join(t.TempDir(), "x.db"))
	h := &heldStore{SQLiteNotes: st, held: make(chan struct{}), release: make(chan struct{}),
		stop: func(d NotesData) bool { return has(d, "p/one") }}
	r.SetNotesStore(h)
	saved := make(chan struct{})
	go func() {
		defer close(saved)
		_, _ = r.Remember(ctx, "mem.t", Note{Text: "one", Key: "p/one"})
	}()
	<-h.held
	removed := make(chan error, 1)
	go func() { _, err := r.RemoveNotesMap(ctx, "mem.t"); removed <- err }()
	time.Sleep(50 * time.Millisecond)
	close(h.release)
	<-saved
	if err := <-removed; err != nil {
		t.Fatal(err)
	}
	if d, err := st.Load(ctx, "mem.t"); err != nil || d != nil {
		t.Fatalf("the removed map is in the store: %v", err)
	}
}

// A write that failed is made by the next one.
func TestRemember_AFailedWriteIsMadeByTheNext(t *testing.T) {
	ctx := context.Background()
	r, st, _ := storeRegistry(t, filepath.Join(t.TempDir(), "x.db"))
	f := &failOnce{SQLiteNotes: st}
	r.SetNotesStore(f)
	if _, err := r.Remember(ctx, "mem.t", Note{Text: "one", Key: "p/one"}); err == nil || !strings.Contains(err.Error(), "store is away") {
		t.Fatalf("the failure must reach the caller: %v", err)
	}
	r.FlushAll(ctx)
	if d, err := st.Load(ctx, "mem.t"); err != nil || d == nil || !has(*d, "p/one") {
		t.Fatalf("the note is not in the store: %v", err)
	}
}

type failOnce struct {
	*SQLiteNotes
	failed bool
}

func (f *failOnce) Sync(ctx context.Context, label string, d NotesData) error {
	if !f.failed {
		f.failed = true
		return fmt.Errorf("the store is away")
	}
	return f.SQLiteNotes.Sync(ctx, label, d)
}
