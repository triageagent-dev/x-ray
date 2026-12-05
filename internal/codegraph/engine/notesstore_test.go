package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/index"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
)

func storeRegistry(t *testing.T, dbPath string) (*Registry, *SQLiteNotes, *stubEmbedder) {
	t.Helper()
	emb := &stubEmbedder{dims: 32}
	fp := EmbedFingerprint{Model: "stub", Dims: emb.dims, MaxInputChars: 8192}
	r := NewRegistry(emb, fp, 1, 0, true, testLogger())
	st, err := OpenSQLiteNotes(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	r.SetNotesStore(st)
	return r, st, emb
}

func TestNotesStore_SyncWritesOnlyTheDifference(t *testing.T) {
	ctx := context.Background()
	st, err := OpenSQLiteNotes(filepath.Join(t.TempDir(), "n.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	r, _, _ := storeRegistry(t, filepath.Join(t.TempDir(), "x.db"))
	for _, txt := range []string{"alpha one", "beta two"} {
		if _, err := r.Remember(ctx, "m", Note{Text: txt}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Millisecond) // a note's name is its millisecond
	}
	d := r.entry("m").ixr.NotesState()
	if len(d.Files) != 2 || len(d.Cache) == 0 {
		t.Fatalf("state: %d files, %d vectors", len(d.Files), len(d.Cache))
	}
	if err := st.Sync(ctx, "m", d); err != nil {
		t.Fatal(err)
	}
	got, err := st.Load(ctx, "m")
	if err != nil || got == nil || len(got.Files) != 2 || len(got.Cache) != len(d.Cache) {
		t.Fatalf("load: %v %+v", err, got)
	}
	for text, v := range d.Cache {
		if len(got.Cache[text]) != len(v) || got.Cache[text][0] != v[0] {
			t.Fatalf("vector of %q did not round-trip", text)
		}
	}

	// Drop one note: its row and its vector go.
	for rel := range d.Files {
		delete(d.Files, rel)
		break
	}
	if err := st.Sync(ctx, "m", NotesData{Files: d.Files, Cache: map[string][]float32{}}); err != nil {
		t.Fatal(err)
	}
	got, _ = st.Load(ctx, "m")
	if got == nil || len(got.Files) != 1 || len(got.Cache) != 0 {
		t.Fatalf("after delete: %+v", got)
	}
	if none, err := st.Load(ctx, "nope"); err != nil || none != nil {
		t.Fatalf("unknown label: %v %v", err, none)
	}
}

func TestRemember_WithAStore_SurvivesARestartWithoutEmbedding(t *testing.T) {
	ctx := context.Background()
	db := filepath.Join(t.TempDir(), "x.db")

	r1, st1, _ := storeRegistry(t, db)
	got, err := r1.Remember(ctx, "session", Note{Text: "alpha decided to keep notes in sqlite", Title: "Decision"})
	if err != nil {
		t.Fatalf("remember: %v", err)
	}
	if _, err := r1.Forget(ctx, "session", got.QN); err != nil {
		t.Fatal(err)
	}
	keep, err := r1.Remember(ctx, "session", Note{Text: "beta kept after the restart"})
	if err != nil {
		t.Fatal(err)
	}
	st1.Close()

	// A new process: nothing in memory, the store has the rows.
	r2, _, emb2 := storeRegistry(t, db)
	emb2.panicBatch = true // a stored note must not be embedded again
	if err := r2.LoadStoredNotes(ctx); err != nil {
		t.Fatalf("load: %v", err)
	}
	res, err := r2.ResolveByQN(ctx, keep.QN)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if _, ok := res.Graph.Get(keep.QN); !ok {
		t.Fatalf("note %s missing after restart", keep.QN)
	}
	if _, ok := res.Graph.Get(got.QN); ok {
		t.Fatalf("forgotten note came back")
	}
	if hits := memoryHits(t, r2, "session", "beta kept", index.Order{}); len(hits) != 1 {
		t.Fatalf("search after restart: %+v", hits)
	}
}

func TestImportNotesFile_CopiesOnceAndLeavesTheFile(t *testing.T) {
	ctx := context.Background()
	// A notes map as today's server leaves it: a snapshot file.
	r0, dir, _ := memoryRegistry(t, true)
	if _, err := r0.Remember(ctx, "session", Note{Text: "alpha written before the store existed"}); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "session.graph.gob.gz")
	before, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}

	r, _, emb := storeRegistry(t, filepath.Join(t.TempDir(), "x.db"))
	if err := r.AddSnapshot(file); err != nil {
		t.Fatal(err)
	}
	ok, err := r.ImportNotesFile(ctx, "session")
	if err != nil || !ok {
		t.Fatalf("import: %v %v", ok, err)
	}
	emb.panicBatch = true
	if hits := memoryHits(t, r, "session", "alpha written", index.Order{}); len(hits) != 1 {
		t.Fatalf("imported note not found: %+v", hits)
	}
	if again, err := r.ImportNotesFile(ctx, "session"); err != nil || again {
		t.Fatalf("second import must do nothing: %v %v", again, err)
	}
	after, _ := os.ReadFile(file)
	if string(before) != string(after) {
		t.Fatal("the snapshot file was changed")
	}
}

func TestStoreHoldsTheMapAFileOnlyShadows(t *testing.T) {
	ctx := context.Background()
	r0, dir, _ := memoryRegistry(t, true)
	_, _ = r0.Remember(ctx, "session", Note{Text: "from the old file"})
	file := filepath.Join(dir, "session.graph.gob.gz")

	r, _, _ := storeRegistry(t, filepath.Join(t.TempDir(), "x.db"))
	if _, err := r.Remember(ctx, "session", Note{Text: "from the store"}); err != nil {
		t.Fatal(err)
	}
	if err := r.AddSnapshot(file); err != nil { // the watcher would do this
		t.Fatal(err)
	}
	res, _ := r.Resolve(ctx, "session", "")
	if len(res) != 1 || res[0].Graph.Stats().Nodes != 1 {
		t.Fatalf("the store's map must stay served, got %+v", res)
	}
}

func TestLabelFilter_HidesOtherTenantsMemory(t *testing.T) {
	ctx := context.Background()
	r, _, _ := storeRegistry(t, filepath.Join(t.TempDir(), "x.db"))
	for _, tenant := range []string{"den", "codex"} {
		if _, err := r.Remember(ctx, TenantMapLabel(tenant), Note{Text: "alpha note of " + tenant}); err != nil {
			t.Fatal(err)
		}
	}
	den := WithLabelFilter(ctx, TenantVisibility("den"))
	if res, err := r.Resolve(den, "mem.den", ""); err != nil || len(res) != 1 {
		t.Fatalf("own map: %v %+v", err, res)
	}
	if res, err := r.Resolve(den, "mem.codex", "alpha note"); err == nil && len(res) == 1 && res[0].Label == "mem.codex" {
		t.Fatalf("another tenant's map resolved by name")
	}
	if _, err := r.ResolveByQN(den, "mem.codex//memory/x.md::x"); err == nil {
		t.Fatal("another tenant's map resolved by qn")
	}
	// A routed query (no map named) must not land in the other tenant's map either.
	res, _ := r.Resolve(den, "", "alpha note of codex")
	for _, x := range res {
		if x.Label == "mem.codex" {
			t.Fatal("routing reached another tenant's map")
		}
	}
	// A caller with no tenant sees none.
	none := WithLabelFilter(ctx, TenantVisibility(""))
	if _, err := r.Resolve(none, "mem.den", ""); err == nil {
		res, _ := r.Resolve(none, "mem.den", "")
		if len(res) == 1 && res[0].Label == "mem.den" {
			t.Fatal("a caller with no tenant read a tenant's map")
		}
	}
}

func TestRemember_WithAKeyReplacesTheMemory(t *testing.T) {
	ctx := context.Background()
	r, _, _ := storeRegistry(t, filepath.Join(t.TempDir(), "x.db"))
	for _, body := range []string{"first version alpha", "second version beta"} {
		got, err := r.Remember(ctx, "mem.den", Note{Text: body, Key: "-Users-den/rule-one", TTL: mcpserver.TTLNever,
			Attrs: map[string]string{"project": "-Users-den", "name": "rule-one"}})
		if err != nil {
			t.Fatal(err)
		}
		if got.QN != "mem.den//memory/-Users-den/rule-one.md::rule-one" || !got.Expires.IsZero() || got.Notes != 1 {
			t.Fatalf("receipt: %+v", got)
		}
	}
	res := mustResolved(t, r, "mem.den")
	n, ok := res.Graph.Get("mem.den//memory/-Users-den/rule-one.md::rule-one")
	if !ok || n.Content != "second version beta" || n.Attrs["expires"] != "" {
		t.Fatalf("node: %+v", n)
	}
	if _, err := r.ForgetKey(ctx, "mem.den", "-Users-den/rule-one"); err != nil {
		t.Fatal(err)
	}
	if res := mustResolved(t, r, "mem.den"); res.Graph.Stats().Nodes != 0 {
		t.Fatalf("still %d nodes", res.Graph.Stats().Nodes)
	}
	if _, err := r.ForgetKey(ctx, "mem.den", "-Users-den/rule-one"); err == nil {
		t.Fatal("forgetting twice must say so")
	}
}

func TestRemember_IntoAFileMapWithoutWritableIsRefused(t *testing.T) {
	ctx := context.Background()
	r0, dir, _ := memoryRegistry(t, true)
	if _, err := r0.Remember(ctx, "session", Note{Text: "alpha in a file"}); err != nil {
		t.Fatal(err)
	}
	emb := &stubEmbedder{dims: 32}
	r := NewRegistry(emb, EmbedFingerprint{Model: "stub", Dims: 32, MaxInputChars: 8192}, 1, 0, false, testLogger())
	st, err := OpenSQLiteNotes(filepath.Join(t.TempDir(), "x.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	r.SetNotesStore(st)
	if err := r.AddSnapshot(filepath.Join(dir, "session.graph.gob.gz")); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Remember(ctx, "session", Note{Text: "would be lost"}); err == nil {
		t.Fatal("a note into a read-only file map must be refused, not kept in memory only")
	}
	// A map the store holds takes it.
	if _, err := r.Remember(ctx, "mem.den", Note{Text: "alpha kept"}); err != nil {
		t.Fatal(err)
	}
}

type failingEmbedder struct {
	*stubEmbedder
	refuse func(text string) bool
}

func (f failingEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	for _, t := range texts {
		if f.refuse(t) {
			return nil, fmt.Errorf("input is larger than the embedder's window")
		}
	}
	return f.stubEmbedder.EmbedBatch(ctx, texts)
}

func TestRemember_ALongNoteIsEmbeddedByItsOpeningAndKeptWhole(t *testing.T) {
	ctx := context.Background()
	long := strings.Repeat("alpha sentence about the design of the store. ", 200) // ~9000 chars
	emb := failingEmbedder{stubEmbedder: &stubEmbedder{dims: 32}, refuse: func(s string) bool { return len([]rune(s)) > 2000 }}
	r := NewRegistry(emb, EmbedFingerprint{Model: "stub", Dims: 32, MaxInputChars: 8192}, 1, 0, true, testLogger())
	r.SetSnapshotDir(t.TempDir())

	got, err := r.Remember(ctx, "mem.den", Note{Text: long, Key: "p/long"})
	if err != nil {
		t.Fatalf("a long memory must save: %v", err)
	}
	n, ok := mustResolved(t, r, "mem.den").Graph.Get(got.QN)
	if !ok || len([]rune(n.Content)) > memoryEmbedChars || n.Body != long {
		t.Fatalf("content %d chars, body kept whole: %v", len([]rune(n.Content)), n.Body == long)
	}
}

func TestRemember_AFailedEmbedLeavesNoNodeBehind(t *testing.T) {
	ctx := context.Background()
	emb := failingEmbedder{stubEmbedder: &stubEmbedder{dims: 32}, refuse: func(s string) bool { return strings.Contains(s, "POISON") }}
	r := NewRegistry(emb, EmbedFingerprint{Model: "stub", Dims: 32, MaxInputChars: 8192}, 1, 0, true, testLogger())
	r.SetSnapshotDir(t.TempDir())
	if _, err := r.Remember(ctx, "m", Note{Text: "alpha fine", Key: "p/ok"}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Remember(ctx, "m", Note{Text: "POISON text", Key: "p/bad"}); err == nil {
		t.Fatal("the embedder refused; remember must say so")
	}
	if _, err := r.Remember(ctx, "m", Note{Text: "POISON again", Key: "p/ok"}); err == nil { // an update that fails
		t.Fatal("expected a failure")
	}
	g := mustResolved(t, r, "m").Graph
	if g.Stats().Nodes != 1 {
		t.Fatalf("%d nodes after two failures", g.Stats().Nodes)
	}
	n, _ := g.Get("m//memory/p/ok.md::ok")
	if n == nil || n.Content != "alpha fine" {
		t.Fatalf("the failed update must leave the earlier text: %+v", n)
	}
}

func TestRemoveNotesMap_DropsRowsAndMemoryButNeverASnapshot(t *testing.T) {
	ctx := context.Background()
	r, st, _ := storeRegistry(t, filepath.Join(t.TempDir(), "x.db"))
	if _, err := r.Remember(ctx, "mem.acme", Note{Text: "alpha acme note"}); err != nil {
		t.Fatal(err)
	}
	ok, err := r.RemoveNotesMap(ctx, "mem.acme")
	if err != nil || !ok {
		t.Fatalf("remove: %v %v", ok, err)
	}
	if r.entry("mem.acme") != nil {
		t.Fatal("still registered")
	}
	if d, _ := st.Load(ctx, "mem.acme"); d != nil {
		t.Fatalf("rows remain: %+v", d)
	}
	if ok, err := r.RemoveNotesMap(ctx, "mem.acme"); err != nil || ok {
		t.Fatalf("second remove: %v %v", ok, err)
	}
	// A map from a file is not the store's to delete.
	r0, dir, _ := memoryRegistry(t, true)
	_, _ = r0.Remember(ctx, "session", Note{Text: "alpha in a file"})
	if err := r.AddSnapshot(filepath.Join(dir, "session.graph.gob.gz")); err != nil {
		t.Fatal(err)
	}
	if _, err := r.RemoveNotesMap(ctx, "session"); err == nil {
		t.Fatal("a snapshot-backed map was removable")
	}
}

// A map cell or map file may not register, replace or drop a tenant's memory:
// with a store, mem.<tenant> belongs to the store alone (audit T3).
func TestTenantMemoryLabelIsReservedToTheStore(t *testing.T) {
	ctx := context.Background()
	r, _, _ := storeRegistry(t, filepath.Join(t.TempDir(), "x.db"))
	if _, err := r.Remember(ctx, "mem.acme", Note{Text: "acme keeps this"}); err != nil {
		t.Fatal(err)
	}
	gob := func(label string) []byte {
		b, err := EncodeSnapshot(&Snapshot{Header: SnapshotHeader{Version: snapshotVersion, Label: label, RepoPath: "x", Fingerprint: r.fingerprint, Summary: "s"}})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	// Replace the existing tenant map, and squat on one not created yet.
	for _, label := range []string{"mem.acme", "MEM.beta"} {
		if err := r.AddSnapshotBytes(ctx, gob(label)); err == nil {
			t.Errorf("AddSnapshotBytes(%q) registered a map over a tenant's label", label)
		}
	}
	file := filepath.Join(t.TempDir(), "mem.gamma.graph.gob.gz")
	if err := os.WriteFile(file, gob("mem.gamma"), 0o600); err != nil {
		t.Fatal(err)
	}
	// At run time (the directory watcher) a mem.* file is refused.
	if err := r.addSnapshotFile(file, false); !errors.Is(err, ErrReservedLabel) {
		t.Errorf("the watcher registered a file under a tenant's label: %v", err)
	}
	// A watched file at a store-held map's path is removed: the map stays.
	r.mu.Lock()
	r.entries["mem.acme"].snapshotPath = file
	r.mu.Unlock()
	r.RemoveSnapshotByPath(file)
	r.RemoveSnapshotByLabel("mem.acme")
	res, err := r.Resolve(ctx, "mem.acme", "")
	if err != nil || len(res) != 1 || res[0].Graph.Stats().Nodes != 1 {
		t.Fatalf("tenant memory must survive a map cell naming it: %v %+v", err, res)
	}
	// An ordinary map still registers.
	if err := r.AddSnapshotBytes(ctx, gob("shared")); err != nil {
		t.Fatalf("an ordinary map: %v", err)
	}
}

// -store-import copies a file-held tenant memory into the store at start-up,
// and a mem.* file that is not imported is not served in its place.
func TestStartupImport_TenantMemoryFile(t *testing.T) {
	ctx := context.Background()
	r0, dir, _ := memoryRegistry(t, true)
	if _, err := r0.Remember(ctx, "mem.cc", Note{Text: "from the old file"}); err != nil {
		t.Fatal(err)
	}
	if _, err := r0.Remember(ctx, "mem.zz", Note{Text: "not imported"}); err != nil {
		t.Fatal(err)
	}
	r, _, _ := storeRegistry(t, filepath.Join(t.TempDir(), "x.db"))
	for _, l := range []string{"mem.cc", "mem.zz"} {
		if err := r.AddSnapshot(filepath.Join(dir, l+".graph.gob.gz")); err != nil {
			t.Fatalf("start-up registration of %s: %v", l, err)
		}
	}
	if err := r.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	if ok, err := r.ImportNotesFile(ctx, "mem.cc"); err != nil || !ok {
		t.Fatalf("import mem.cc: %v %v", ok, err)
	}
	if got := r.DropUnstoredTenantMaps(); len(got) != 1 || got[0] != "mem.zz" {
		t.Fatalf("dropped %v, want [mem.zz]", got)
	}
	res, err := r.Resolve(ctx, "mem.cc", "")
	if err != nil || len(res) != 1 || res[0].Graph.Stats().Nodes != 1 {
		t.Fatalf("mem.cc after import: %v %+v", err, res)
	}
}

func TestRemoveNotesMap_RemovesRowsOfAMapThisProcessNeverLoaded(t *testing.T) {
	ctx := context.Background()
	db := filepath.Join(t.TempDir(), "x.db")
	r1, _, _ := storeRegistry(t, db)
	if _, err := r1.Remember(ctx, "mem.acme", Note{Text: "alpha acme note"}); err != nil {
		t.Fatal(err)
	}
	// Another replica on the same store: it never loaded mem.acme.
	r2, st, _ := storeRegistry(t, db)
	if r2.entry("mem.acme") != nil {
		t.Fatal("the second registry must not hold the map")
	}
	if ok, err := r2.RemoveNotesMap(ctx, "mem.acme"); err != nil || ok {
		t.Fatalf("remove: %v %v", ok, err)
	}
	if d, _ := st.Load(ctx, "mem.acme"); d != nil {
		t.Fatalf("rows remain: %+v", d)
	}
	// The tenant is created again and the pods restart: the map starts empty.
	r3, _, _ := storeRegistry(t, db)
	if err := r3.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	if r3.entry("mem.acme") != nil {
		t.Fatal("the deleted tenant's notes came back after a restart")
	}
}

// A sweep that picked up the map before tenant_delete removed it must not
// write the map's rows back when it flushes afterwards.
func TestRemoveNotesMap_ASweepInFlightDoesNotBringTheRowsBack(t *testing.T) {
	ctx := context.Background()
	r, st, _ := storeRegistry(t, filepath.Join(t.TempDir(), "x.db"))
	if _, err := r.Remember(ctx, "mem.acme", Note{Text: "alpha short-lived", Key: "short", TTL: time.Minute}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Remember(ctx, "mem.acme", Note{Text: "alpha kept", Key: "kept"}); err != nil {
		t.Fatal(err)
	}
	e := r.entry("mem.acme") // the sweep holds this entry when the removal runs
	if ok, err := r.RemoveNotesMap(ctx, "mem.acme"); err != nil || !ok {
		t.Fatalf("remove: %v %v", ok, err)
	}
	if _, err := r.sweepExpired(ctx, e, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if d, _ := st.Load(ctx, "mem.acme"); d != nil {
		t.Fatalf("the sweep wrote a removed map back: %d files", len(d.Files))
	}
}
