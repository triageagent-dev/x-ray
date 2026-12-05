package main

import (
	"context"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/memfiles"
)

func syncFixture(t *testing.T) (*memorySync, string, *engine.Registry) {
	t.Helper()
	m, mem, reg, _ := syncFixtureStore(t)
	return m, mem, reg
}

func syncFixtureStore(t *testing.T) (*memorySync, string, *engine.Registry, engine.NotesStore) {
	t.Helper()
	emb := hashEmbedder{dims: 16}
	reg := engine.NewRegistry(emb, engine.EmbedFingerprint{Model: "hash", Dims: 16, MaxInputChars: 8192}, 1, 0, false, zerolog.Nop())
	st, err := engine.OpenSQLiteNotes(filepath.Join(t.TempDir(), "x.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	reg.SetNotesStore(st)
	dir := t.TempDir()
	mem := filepath.Join(dir, "-Users-den-code-x", "memory")
	if err := os.MkdirAll(mem, 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(name, body string) {
		if err := os.WriteFile(filepath.Join(mem, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("MEMORY.md", "- [A](a.md) — first\n- [B](b.md) — second\n")
	write("a.md", "---\nname: a\ndescription: \"First memory\"\nmetadata:\n  type: feedback\n  originSessionId: s1\n---\n\nBody of a.\n")
	write("b.md", "# Plain note\n\nBody of b.\n")
	write("bad name.md", "ignored")
	return &memorySync{reg: reg, tenant: "den", dir: dir, sink: &memfiles.Writer{Dir: dir}, logger: zerolog.Nop()}, mem, reg, st
}

func nodeOf(t *testing.T, reg *engine.Registry, key string) (string, map[string]string) {
	t.Helper()
	res, err := reg.ResolveMap(context.Background(), "mem.den")
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range res.Graph.Nodes() {
		if n.Attrs["project"]+"/"+n.Attrs["name"] == key {
			return n.Content, n.Attrs
		}
	}
	return "", nil
}

func TestMemorySync_ReadsFilesAddsEditsAndKeepsTheNewest(t *testing.T) {
	ctx := context.Background()
	m, mem, reg := syncFixture(t)

	c, err := m.scan(ctx)
	if err != nil || c.added != 2 || c.skipped != 1 {
		t.Fatalf("first scan: %+v %v", c, err)
	}
	if body, attrs := nodeOf(t, reg, "-Users-den-code-x/a"); body != "Body of a." || attrs["type"] != "feedback" || attrs["description"] != "First memory" {
		t.Fatalf("a: %q %v", body, attrs)
	}
	if _, attrs := nodeOf(t, reg, "-Users-den-code-x/b"); attrs["type"] != "reference" || attrs["description"] != "Plain note" {
		t.Fatalf("b: %v", attrs)
	}

	if c, _ := m.scan(ctx); c.any() {
		t.Fatalf("an unchanged directory changed the map: %+v", c)
	}

	// An edit in an editor: the file is newer than the map's copy.
	time.Sleep(1100 * time.Millisecond) // note times are whole seconds in the map
	if err := os.WriteFile(filepath.Join(mem, "a.md"), []byte("---\nname: a\ndescription: \"First memory\"\nmetadata:\n  type: feedback\n---\n\nBody of a, edited.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if c, _ := m.scan(ctx); c.updated != 1 {
		t.Fatalf("edit not read: %+v", c)
	}
	if body, _ := nodeOf(t, reg, "-Users-den-code-x/a"); body != "Body of a, edited." {
		t.Fatalf("a after edit: %q", body)
	}

	// A file older than the map's copy loses: the map writes itself back.
	old := time.Now().Add(-48 * time.Hour)
	bpath := filepath.Join(mem, "b.md")
	if err := os.WriteFile(bpath, []byte("# Stale\n\nOld text.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(bpath, old, old); err != nil {
		t.Fatal(err)
	}
	if c, _ := m.scan(ctx); c.rewritten != 1 {
		t.Fatalf("map-newer case: %+v", c)
	}
	raw, _ := os.ReadFile(bpath)
	if !strings.Contains(string(raw), "Body of b.") || strings.Contains(string(raw), "Old text") {
		t.Fatalf("file was not restored from the map:\n%s", raw)
	}

	// The index keeps its other lines.
	idx, _ := os.ReadFile(filepath.Join(mem, "MEMORY.md"))
	if !strings.Contains(string(idx), "- [A](a.md) — first") {
		t.Fatalf("index: %s", idx)
	}
}

// A symlink in the memory directory is not read into the map: a file linked
// from elsewhere, or a project directory that is a link (audit T7).
func TestMemorySync_SkipsSymlinks(t *testing.T) {
	ctx := context.Background()
	m, mem, reg := syncFixture(t)
	outside := t.TempDir()
	secret := filepath.Join(outside, "secret.md")
	if err := os.WriteFile(secret, []byte("outside secret text"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secret, filepath.Join(mem, "linked.md")); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(outside, "memory"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "memory", "far.md"), []byte("far away text"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(m.dir, "linkedproject")); err != nil {
		t.Fatal(err)
	}
	if _, err := m.scan(ctx); err != nil {
		t.Fatal(err)
	}
	res, err := reg.ResolveMap(ctx, "mem.den")
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range res.Graph.Nodes() {
		if strings.Contains(n.Content, "outside secret") || strings.Contains(n.Content, "far away") {
			t.Errorf("a linked file was read into the map: %v", n.Attrs)
		}
	}
}

// A scan that runs after its tenant was deleted leaves no memory map behind:
// the files stay, the map is not recreated (audit T14).
func TestMemorySync_DeletedTenantIsNotRecreated(t *testing.T) {
	ctx := context.Background()
	m, _, reg := syncFixture(t)
	m.alive = func() bool { return false }
	if _, err := m.scan(ctx); err != nil {
		t.Fatal(err)
	}
	for _, l := range reg.Labels() {
		if l == "mem.den" {
			t.Fatal("a scan for a deleted tenant created its memory map")
		}
	}
}

// The real delete: the tenant goes and the sync's context is cancelled while a
// scan runs. The cleanup must still remove the map, from memory and from the
// store, though its own context is already cancelled (review of audit T14).
func TestMemorySync_DeletedTenantCleanupSurvivesCancel(t *testing.T) {
	m, _, reg, st := syncFixtureStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	deleted := false
	m.alive = func() bool {
		if !deleted {
			// The first Remember goes through; then the tenant is deleted and
			// its sync cancelled, as tenant_delete does.
			deleted = true
			return true
		}
		cancel()
		return false
	}
	_, _ = m.scan(ctx)
	for _, l := range reg.Labels() {
		if l == "mem.den" {
			t.Fatal("the deleted tenant's memory map is still registered")
		}
	}
	if d, err := st.Load(context.Background(), "mem.den"); err != nil || d != nil {
		t.Fatalf("the deleted tenant's rows are still in the store: %v %v", d != nil, err)
	}
}

// A running server stops serving the memory of a tenant another process
// deleted: reconcile drops the map from the registry (review of audit T14).
func TestReconcile_DropsDeletedTenantsMap(t *testing.T) {
	ctx := context.Background()
	m, _, reg := syncFixture(t)
	if _, err := m.scan(ctx); err != nil { // creates mem.den
		t.Fatal(err)
	}
	st, err := access.OpenSQLite(filepath.Join(t.TempDir(), "a.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	svc := access.NewService(st) // no tenant "den": it was deleted elsewhere
	if err := svc.Load(ctx); err != nil {
		t.Fatal(err)
	}
	sm := &syncManager{reg: reg, svc: svc, logger: zerolog.Nop(), running: map[string]*runningSync{}}
	sm.reconcile(ctx)
	for _, l := range reg.Labels() {
		if l == "mem.den" {
			t.Fatal("reconcile kept serving a deleted tenant's memory")
		}
	}
}

// A memory file over the note cap is not read into the map (review of audit T9).
func TestMemorySync_SkipsOversizedFiles(t *testing.T) {
	ctx := context.Background()
	m, mem, reg := syncFixture(t)
	big := "---\nname: big\ndescription: d\nmetadata:\n  type: project\n---\n\n" + strings.Repeat("z", 300<<10) + "\n"
	if err := os.WriteFile(filepath.Join(mem, "big.md"), []byte(big), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := m.scan(ctx); err != nil {
		t.Fatal(err)
	}
	if body, _ := nodeOf(t, reg, "-Users-den-code-x/big"); body != "" {
		t.Fatal("a 300 KiB memory file was read into the map")
	}
}
