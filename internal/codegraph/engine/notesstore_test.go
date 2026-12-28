package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/index"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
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

// otherModel stands for another embedding model of the same dimensions: its
// vectors are not stubEmbedder's.
type otherModel struct{ *stubEmbedder }

func (o otherModel) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	out, err := o.stubEmbedder.EmbedBatch(ctx, texts)
	for _, v := range out {
		negate(v)
	}
	return out, err
}

func (o otherModel) EmbedQuery(ctx context.Context, text string) ([]float32, error) {
	v, err := o.stubEmbedder.EmbedQuery(ctx, text)
	negate(v)
	return v, err
}

func negate(v []float32) {
	for i := range v {
		v[i] = -v[i]
	}
}

// modelRegistry is storeRegistry with the embedder emb serving the model named
// model, of dims dimensions, with the store's maps registered.
func modelRegistry(t *testing.T, dbPath string, emb index.Embedder, model string, dims int) (*Registry, *SQLiteNotes, EmbedFingerprint) {
	t.Helper()
	fp := EmbedFingerprint{Model: model, Dims: dims, MaxInputChars: 8192}
	r := NewRegistry(emb, fp, 1, 0, true, testLogger())
	st, err := OpenSQLiteNotes(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	r.SetNotesStore(st)
	if err := r.LoadStoredNotes(context.Background()); err != nil {
		t.Fatalf("load: %v", err)
	}
	return r, st, fp
}

func TestNotesStore_AVectorKeepsTheFingerprintItWasWrittenWith(t *testing.T) {
	ctx := context.Background()
	st, err := OpenSQLiteNotes(filepath.Join(t.TempDir(), "n.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	rel, res, _ := noteResult(Note{Text: "alpha one"}, time.Now(), time.Time{})
	text := res.Nodes[0].Content
	d := NotesData{
		Files:        map[string]parser.Result{rel: res},
		Cache:        map[string][]float32{text: {0.5, -1.25, 3}},
		Fingerprints: map[string]string{text: "model-a"},
	}
	if err := st.Sync(ctx, "m", d); err != nil {
		t.Fatal(err)
	}
	if got, _ := st.Load(ctx, "m"); got == nil || got.Fingerprints[text] != "model-a" {
		t.Fatalf("fingerprint after a load: %+v", got)
	}
	// The same vector under another fingerprint is written again.
	d.Fingerprints[text] = "model-b"
	if err := st.Sync(ctx, "m", d); err != nil {
		t.Fatal(err)
	}
	if got, _ := st.Load(ctx, "m"); got == nil || got.Fingerprints[text] != "model-b" {
		t.Fatalf("a changed fingerprint was not written: %+v", got)
	}
}

// remembered writes notes into the map session of a fresh store at db, with
// the stub model of 32 dimensions, and returns their receipts.
func remembered(t *testing.T, db string, notes ...Note) []Remembered {
	t.Helper()
	r, st, _ := storeRegistry(t, db)
	var out []Remembered
	for _, n := range notes {
		got, err := r.Remember(context.Background(), "session", n)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, got)
		time.Sleep(2 * time.Millisecond) // a note's name is its millisecond
	}
	st.Close()
	return out
}

func storedFingerprint(t *testing.T, st *SQLiteNotes, text string) string {
	t.Helper()
	d, err := st.Load(context.Background(), "session")
	if err != nil || d == nil {
		t.Fatalf("load: %v", err)
	}
	return d.Fingerprints[text]
}

func TestEmbedStoredNotes_AVectorOfAnotherModelServesUntilItIsReplacedAndWrittenBack(t *testing.T) {
	ctx := context.Background()
	db := filepath.Join(t.TempDir(), "x.db")
	got := remembered(t, db, Note{Text: "alpha decided to keep notes in sqlite"})[0]

	// The server restarts with another model of the same dimensions.
	b := otherModel{&stubEmbedder{dims: 32}}
	r2, st2, fp2 := modelRegistry(t, db, b, "other", 32)
	if hits := memoryHits(t, r2, "session", "keep notes in sqlite", index.Order{}); len(hits) != 1 {
		t.Fatalf("the old vector must serve until it is replaced: %+v", hits)
	}
	if b.batchCalled {
		t.Fatal("a request waited for the notes to be embedded")
	}
	r2.EmbedStoredNotes(ctx)
	n, _ := mustResolved(t, r2, "session").Graph.Get(got.QN)
	want, _ := b.EmbedBatch(ctx, []string{n.Content})
	if !slices.Equal(n.Vec, want[0]) {
		t.Fatal("the note kept the vector of the previous model")
	}
	if storedFingerprint(t, st2, n.Content) != fp2.Digest() {
		t.Fatal("the new vector was not written back with its fingerprint")
	}
	b.batchCalled = false
	r2.EmbedStoredNotes(ctx)
	if b.batchCalled {
		t.Fatal("a map with every vector of this model was embedded again")
	}
	st2.Close()

	// Written back once: the next start embeds nothing.
	r3, _, _ := modelRegistry(t, db, otherModel{&stubEmbedder{dims: 32, panicBatch: true}}, "other", 32)
	r3.EmbedStoredNotes(ctx)
	if hits := memoryHits(t, r3, "session", "keep notes in sqlite", index.Order{}); len(hits) != 1 {
		t.Fatalf("search after the second restart: %+v", hits)
	}
}

func TestEmbedStoredNotes_AVectorStoredBeforeFingerprintsIsReplacedOnce(t *testing.T) {
	ctx := context.Background()
	db := filepath.Join(t.TempDir(), "x.db")
	// A database as an X-Ray without vector fingerprints left it.
	raw, err := sql.Open("sqlite", db)
	if err != nil {
		t.Fatal(err)
	}
	rel, res, name := noteResult(Note{Text: "alpha stored before fingerprints"}, time.Now(), time.Time{})
	blob, _ := json.Marshal(res)
	text := res.Nodes[0].Content
	for _, q := range []string{
		`CREATE TABLE notes (label TEXT NOT NULL, rel TEXT NOT NULL, hash TEXT NOT NULL, result BLOB NOT NULL, updated_at INTEGER NOT NULL, PRIMARY KEY (label, rel))`,
		`CREATE TABLE vecs (label TEXT NOT NULL, key TEXT NOT NULL, text TEXT NOT NULL, vec BLOB NOT NULL, PRIMARY KEY (label, key))`,
	} {
		if _, err := raw.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := raw.Exec(`INSERT INTO notes VALUES ('session', ?, ?, ?, 0)`, rel, sum(blob), blob); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`INSERT INTO vecs VALUES ('session', ?, ?, ?)`, sum([]byte(text)), text, encodeVec(vecFor(text, 32))); err != nil {
		t.Fatal(err)
	}
	raw.Close()

	emb := &stubEmbedder{dims: 32}
	r1, st, fp := modelRegistry(t, db, emb, "stub", 32)
	r1.EmbedStoredNotes(ctx)
	if !emb.batchCalled {
		t.Fatal("a vector stored without a fingerprint was taken as current")
	}
	if storedFingerprint(t, st, text) != fp.Digest() {
		t.Fatal("the fingerprint was not written back")
	}
	st.Close()

	r2, _, _ := modelRegistry(t, db, &stubEmbedder{dims: 32, panicBatch: true}, "stub", 32)
	r2.EmbedStoredNotes(ctx)
	if _, ok := mustResolved(t, r2, "session").Graph.Get(repoRelPath("session", rel+"::"+name)); !ok {
		t.Fatal("the note is missing after the second start")
	}
}

func TestEmbedStoredNotes_AFailingEmbedderKeepsTheOldVectorUntilItSucceeds(t *testing.T) {
	ctx := context.Background()
	db := filepath.Join(t.TempDir(), "x.db")
	got := remembered(t, db, Note{Text: "alpha decided to keep notes in sqlite"})[0]

	down := true
	emb := failingEmbedder{stubEmbedder: &stubEmbedder{dims: 32}, refuse: func(string) bool { return down }}
	r2, st2, fp2 := modelRegistry(t, db, emb, "other", 32)
	r2.EmbedStoredNotes(ctx)
	n, _ := mustResolved(t, r2, "session").Graph.Get(got.QN)
	if n == nil || !slices.Equal(n.Vec, vecFor(n.Content, 32)) {
		t.Fatalf("a failed embed must leave the old vector: %+v", n)
	}
	if fp := storedFingerprint(t, st2, n.Content); fp == fp2.Digest() || fp == "" {
		t.Fatalf("the old vector must stay stored as the old model's: %q", fp)
	}
	if hits := memoryHits(t, r2, "session", "keep notes in sqlite", index.Order{}); len(hits) != 1 {
		t.Fatalf("the note must stay searchable: %+v", hits)
	}

	down = false
	r2.EmbedStoredNotes(ctx)
	if storedFingerprint(t, st2, n.Content) != fp2.Digest() {
		t.Fatal("the next attempt did not replace the vector")
	}
}

func TestEmbedStoredNotes_ANoteTheModelRefusesDoesNotHoldUpTheOthers(t *testing.T) {
	ctx := context.Background()
	db := filepath.Join(t.TempDir(), "x.db")
	remembered(t, db, Note{Text: "alpha fine"}, Note{Text: "POISON text"})

	// Another model of other dimensions: no stored vector serves, and it
	// refuses one note.
	emb := failingEmbedder{stubEmbedder: &stubEmbedder{dims: 16}, refuse: func(s string) bool { return strings.Contains(s, "POISON") }}
	r2, st2, fp2 := modelRegistry(t, db, emb, "other", 16)
	r2.EmbedStoredNotes(ctx)
	if storedFingerprint(t, st2, "alpha fine") != fp2.Digest() {
		t.Fatal("a refused note held up the others")
	}
	if _, err := r2.Remember(ctx, "session", Note{Text: "gamma written after"}); err != nil {
		t.Fatalf("remember must not fail for another note's missing vector: %v", err)
	}
	if storedFingerprint(t, st2, "gamma written after") != fp2.Digest() {
		t.Fatal("the new note was not stored with its vector")
	}
}

func TestForget_WorksWhileStoredNotesWaitForTheirVectors(t *testing.T) {
	ctx := context.Background()
	db := filepath.Join(t.TempDir(), "x.db")
	got := remembered(t, db, Note{Text: "alpha to forget"}, Note{Text: "beta to keep"})

	down := func(string) bool { return true }
	r2, st2, _ := modelRegistry(t, db, failingEmbedder{stubEmbedder: &stubEmbedder{dims: 16}, refuse: down}, "other", 16)
	if _, err := r2.Forget(ctx, "session", got[0].QN); err != nil {
		t.Fatalf("forget with the embedder down: %v", err)
	}
	st2.Close()
	r3, _, _ := modelRegistry(t, db, failingEmbedder{stubEmbedder: &stubEmbedder{dims: 16}, refuse: down}, "other", 16)
	g := mustResolved(t, r3, "session").Graph
	if _, ok := g.Get(got[0].QN); ok {
		t.Fatal("the forgotten note came back after a restart")
	}
	if _, ok := g.Get(got[1].QN); !ok {
		t.Fatal("the other note is gone")
	}
}

func TestSweepMemory_WorksWhileStoredNotesWaitForTheirVectors(t *testing.T) {
	ctx := context.Background()
	db := filepath.Join(t.TempDir(), "x.db")
	got := remembered(t, db, Note{Text: "alpha expires"}, Note{Text: "beta never expires", TTL: mcpserver.TTLNever})

	down := func(string) bool { return true }
	r2, st2, _ := modelRegistry(t, db, failingEmbedder{stubEmbedder: &stubEmbedder{dims: 16}, refuse: down}, "other", 16)
	if n, err := r2.SweepMemory(ctx, "session", time.Now().Add(30*24*time.Hour)); err != nil || n != 1 {
		t.Fatalf("sweep with the embedder down: %d %v", n, err)
	}
	st2.Close()
	r3, _, _ := modelRegistry(t, db, failingEmbedder{stubEmbedder: &stubEmbedder{dims: 16}, refuse: down}, "other", 16)
	g := mustResolved(t, r3, "session").Graph
	if _, ok := g.Get(got[0].QN); ok {
		t.Fatal("the swept note came back after a restart")
	}
	if _, ok := g.Get(got[1].QN); !ok {
		t.Fatal("the note that never expires is gone")
	}
}

// slowModel is another model whose embed of the texts it holds back waits
// until release is closed.
type slowModel struct {
	otherModel
	holds   string
	started chan struct{}
	release chan struct{}
}

func (m slowModel) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	if slices.Contains(texts, m.holds) {
		close(m.started)
		<-m.release
	}
	return m.otherModel.EmbedBatch(ctx, texts)
}

func TestRemember_DuringAReEmbedLosesNothing(t *testing.T) {
	ctx := context.Background()
	db := filepath.Join(t.TempDir(), "x.db")
	remembered(t, db, Note{Text: "alpha stored before"})

	emb := slowModel{otherModel: otherModel{&stubEmbedder{dims: 32}}, holds: "alpha stored before", started: make(chan struct{}), release: make(chan struct{})}
	r2, st2, fp2 := modelRegistry(t, db, emb, "other", 32)
	done := make(chan struct{})
	go func() { r2.EmbedStoredNotes(ctx); close(done) }()
	select {
	case <-emb.started:
	case <-done:
		t.Fatal("the stored note was not embedded again")
	}

	wrote := make(chan error, 1)
	go func() { _, err := r2.Remember(ctx, "session", Note{Text: "beta written meanwhile"}); wrote <- err }()
	select {
	case err := <-wrote:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("remember waited for the re-embed of other notes")
	}
	close(emb.release)
	<-done
	for _, text := range []string{"alpha stored before", "beta written meanwhile"} {
		if storedFingerprint(t, st2, text) != fp2.Digest() {
			t.Fatalf("%q is not stored with this model's vector", text)
		}
	}
}

func TestStartNotesEmbedder_ACancelledRequestDoesNotStopTheReEmbed(t *testing.T) {
	ctx := context.Background()
	db := filepath.Join(t.TempDir(), "x.db")
	remembered(t, db, Note{Text: "alpha stored before"})

	r2, st2, fp2 := modelRegistry(t, db, otherModel{&stubEmbedder{dims: 32}}, "other", 32)
	req, cancel := context.WithCancel(ctx)
	cancel() // the request that loads the map gives up
	_, _ = r2.Resolve(req, "session", "")

	server, stop := context.WithCancel(ctx)
	wait := r2.StartNotesEmbedder(server, 10*time.Millisecond)
	defer func() { stop(); wait() }()
	deadline := time.Now().Add(5 * time.Second)
	for storedFingerprint(t, st2, "alpha stored before") != fp2.Digest() {
		if time.Now().After(deadline) {
			t.Fatal("the background re-embed did not finish")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestImportNotesFile_VectorsOfAnotherModelNameAreReplaced(t *testing.T) {
	ctx := context.Background()
	r0, dir, _ := memoryRegistry(t, true)
	if _, err := r0.Remember(ctx, "session", Note{Text: "alpha written by another model"}); err != nil {
		t.Fatal(err)
	}
	emb := &stubEmbedder{dims: 32}
	r, st, fp := modelRegistry(t, filepath.Join(t.TempDir(), "x.db"), emb, "renamed", 32)
	if err := r.AddSnapshot(filepath.Join(dir, "session.graph.gob.gz")); err != nil { // the model name is advisory for a file
		t.Fatal(err)
	}
	if ok, err := r.ImportNotesFile(ctx, "session"); err != nil || !ok {
		t.Fatalf("import: %v %v", ok, err)
	}
	if fp := storedFingerprint(t, st, "alpha written by another model"); fp != (EmbedFingerprint{Model: "stub", Dims: 32, MaxInputChars: 8192}).Digest() {
		t.Fatalf("the imported vector must be stored as the file's model's: %q", fp)
	}
	r.EmbedStoredNotes(ctx)
	if !emb.batchCalled || storedFingerprint(t, st, "alpha written by another model") != fp.Digest() {
		t.Fatal("the imported vector was not replaced by this model's")
	}
}

// flakyStore is a NotesStore whose next failSyncs writes fail.
type flakyStore struct {
	NotesStore
	failSyncs int
}

func (f *flakyStore) Sync(ctx context.Context, label string, d NotesData) error {
	if f.failSyncs > 0 {
		f.failSyncs--
		return errors.New("the store is unreachable")
	}
	return f.NotesStore.Sync(ctx, label, d)
}

func TestEmbedStoredNotes_AFailedWriteBackIsRetriedWithoutEmbeddingAgain(t *testing.T) {
	ctx := context.Background()
	db := filepath.Join(t.TempDir(), "x.db")
	remembered(t, db, Note{Text: "alpha stored before"})

	b := otherModel{&stubEmbedder{dims: 32}}
	fp := EmbedFingerprint{Model: "other", Dims: 32, MaxInputChars: 8192}
	r := NewRegistry(b, fp, 1, 0, true, testLogger())
	st, err := OpenSQLiteNotes(db)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	flaky := &flakyStore{NotesStore: st}
	r.SetNotesStore(flaky)
	if err := r.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	flaky.failSyncs = 1
	r.EmbedStoredNotes(ctx)
	if storedFingerprint(t, st, "alpha stored before") == fp.Digest() {
		t.Fatal("the write was meant to fail")
	}
	b.batchCalled = false
	r.EmbedStoredNotes(ctx)
	if b.batchCalled {
		t.Fatal("the next pass embedded the note again")
	}
	if storedFingerprint(t, st, "alpha stored before") != fp.Digest() {
		t.Fatal("the failed write-back was not retried")
	}
}

// downEmbedder fails every call and counts them.
type downEmbedder struct {
	*stubEmbedder
	calls *int
}

func (d downEmbedder) EmbedBatch(context.Context, []string) ([][]float32, error) {
	*d.calls++
	return nil, errors.New("connection refused")
}

func TestEmbedEach_StopsWhenTheEmbedderFailsThreeTimesInARow(t *testing.T) {
	calls := 0
	texts := []string{"a", "b", "c", "d", "e", "f", "g", "h"}
	got, err := embedEach(context.Background(), downEmbedder{&stubEmbedder{dims: 4}, &calls}, texts)
	if err == nil || len(got) != 0 {
		t.Fatalf("a down embedder: %v %v", got, err)
	}
	if calls != 1+embedEachFailures {
		t.Fatalf("%d calls for %d texts: one batch, then %d one by one", calls, len(texts), embedEachFailures)
	}
}

// Free notes saved within one millisecond are all kept: each has a name of its own.
func TestRemember_FreeNotesOfOneMomentHaveNamesOfTheirOwn(t *testing.T) {
	at, seen := time.Now(), map[string]bool{}
	for range 1000 {
		rel, _, _ := noteResult(Note{Text: "x", Title: "same"}, at, time.Time{})
		if seen[rel] {
			t.Fatalf("two notes are named %s", rel)
		}
		seen[rel] = true
	}
}

// Notes are about everything, so their map is close to any question. A search that names
// no map goes to the one that is about it; the notes are taken by name, or when they are
// all there is.
func TestResolve_NotesDoNotTakeThePlaceOfAMap(t *testing.T) {
	ctx := context.Background()
	// The test embedder puts a text with "alpha" in it near the summary of mem.alpha.
	r, _ := ownedRegistry(t, filepath.Join(t.TempDir(), "x.db"), "m")
	if _, err := r.Remember(ctx, "mem.alpha", Note{Text: "a note"}); err != nil {
		t.Fatal(err)
	}
	if got := routedTo(r, "about alpha"); got != "mem.alpha" {
		t.Fatalf("with nothing else: %q", got)
	}
	if _, err := r.PutOwnedMap(ctx, "alpha", "docs", aboutMap(t, "beta handbook", "text"), roomy, always); err != nil {
		t.Fatal(err)
	}
	r.EmbedOwnedMaps(ctx)
	if got := routedTo(r, "about alpha"); got != "map.alpha/docs" {
		t.Errorf("went to %q", got)
	}
	if got := routedTo(r, "look in mem.alpha"); got != "mem.alpha" {
		t.Errorf("named, but went to %q", got)
	}
}
