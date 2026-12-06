package cellstore

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"errors"
	"fmt"
	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/index"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"reflect"
	"strconv"
	"sync"
)

type counts struct{ create, update, del int }

func fakeCluster(t *testing.T) (client.Client, *counts) {
	t.Helper()
	s := runtime.NewScheme()
	if err := mcell.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	n := &counts{}
	c := interceptor.NewClient(fake.NewClientBuilder().WithScheme(s).Build(), interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.CreateOption) error {
			n.create++
			return cl.Create(ctx, o, opts...)
		},
		Update: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			n.update++
			return cl.Update(ctx, o, opts...)
		},
		Delete: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.DeleteOption) error {
			n.del++
			return cl.Delete(ctx, o, opts...)
		},
	})
	return c, n
}

func note(rel, text string) (string, parser.Result) {
	return rel, parser.Result{Nodes: []parser.NodeInfo{{Kind: "Memory", Name: strings.TrimSuffix(rel, ".md"), FilePath: rel, Content: text, Body: text,
		Attrs: map[string]string{"title": "t-" + rel, "project": "p"}}}}
}

func TestNotes_RoundTripDiffAndDelete(t *testing.T) {
	ctx := context.Background()
	c, n := fakeCluster(t)
	st := NewNotes(c, "xray")

	d := engine.NotesData{Files: map[string]parser.Result{}, Cache: map[string][]float32{}}
	for _, txt := range []string{"alpha one", "beta two"} {
		rel, res := note("memory/"+txt[:5]+".md", txt)
		d.Files[rel] = res
		d.Cache[txt] = []float32{0.5, -1.25, 3}
	}
	if err := st.Sync(ctx, "mem.den", d); err != nil {
		t.Fatal(err)
	}
	if n.create != 2 {
		t.Fatalf("created %d cells for two notes", n.create)
	}
	var cells mcell.MemoryCellList
	if err := c.List(ctx, &cells); err != nil {
		t.Fatal(err)
	}
	for _, cl := range cells.Items {
		if cl.Spec.Scope != "private" {
			t.Fatalf("note cell %s has scope %q: a tenant's notes must never be public", cl.Name, cl.Spec.Scope)
		}
	}
	got, err := st.Load(ctx, "mem.den")
	if err != nil || got == nil || len(got.Files) != 2 {
		t.Fatalf("load: %v %+v", err, got)
	}
	for txt, v := range d.Cache {
		if len(got.Cache[txt]) != 3 || got.Cache[txt][1] != v[1] {
			t.Fatalf("vector of %q did not round-trip: %v", txt, got.Cache[txt])
		}
	}
	// An unchanged sync writes nothing; one changed note writes one cell.
	before := *n
	if err := st.Sync(ctx, "mem.den", d); err != nil {
		t.Fatal(err)
	}
	if *n != before {
		t.Fatalf("an unchanged sync wrote: %+v -> %+v", before, *n)
	}
	rel, res := note("memory/alpha.md", "alpha one, edited")
	d.Files[rel] = res
	d.Cache["alpha one, edited"] = []float32{1, 1, 1}
	if err := st.Sync(ctx, "mem.den", d); err != nil {
		t.Fatal(err)
	}
	if n.update != before.update+1 || n.create != before.create {
		t.Fatalf("one edit must be one update: %+v", *n)
	}
	// Another map is its own set; one note gone means one cell gone.
	xrel, xres := note("memory/x.md", "x")
	if err := st.Sync(ctx, "session", engine.NotesData{Files: map[string]parser.Result{xrel: xres}}); err != nil {
		t.Fatal(err)
	}
	for k := range d.Files {
		if strings.HasPrefix(k, "memory/beta") {
			delete(d.Files, k)
		}
	}
	if err := st.Sync(ctx, "mem.den", d); err != nil {
		t.Fatal(err)
	}
	if got, _ := st.Load(ctx, "mem.den"); len(got.Files) != 1 {
		t.Fatalf("after a delete: %d notes", len(got.Files))
	}
	labels, _ := st.Labels(ctx)
	if len(labels) != 2 || labels[0] != "mem.den" || labels[1] != "session" {
		t.Fatalf("labels: %v", labels)
	}
	if err := st.Delete(ctx, "mem.den"); err != nil {
		t.Fatal(err)
	}
	if got, _ := st.Load(ctx, "mem.den"); got != nil {
		t.Fatalf("map not deleted: %+v", got)
	}
	if got, _ := st.Load(ctx, "session"); got == nil {
		t.Fatal("deleting one map removed another")
	}
}

type stubEmb struct{}

func (stubEmb) EmbedBatch(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, t := range texts {
		out[i] = []float32{float32(len(t)), 1, 2, 3}
	}
	return out, nil
}
func (stubEmb) EmbedQuery(_ context.Context, t string) ([]float32, error) {
	return []float32{float32(len(t)), 1, 2, 3}, nil
}

type panicEmb struct{ stubEmb }

func (panicEmb) EmbedBatch(context.Context, []string) ([][]float32, error) {
	panic("a stored note must not be embedded again")
}

func TestRegistryOnCells_SurvivesARestartWithoutEmbedding(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	fp := engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}
	log := zerologNop()

	r1 := engine.NewRegistry(stubEmb{}, fp, 1, 0, false, log)
	r1.SetNotesStore(NewNotes(c, "xray"))
	got, err := r1.Remember(ctx, "mem.den", engine.Note{Text: "alpha lives in etcd", Key: "p/one", Attrs: map[string]string{"project": "p", "name": "one"}})
	if err != nil {
		t.Fatalf("remember: %v", err)
	}
	if _, err := r1.Remember(ctx, "mem.den", engine.Note{Text: "beta goes away", Key: "p/two"}); err != nil {
		t.Fatal(err)
	}
	if _, err := r1.ForgetKey(ctx, "mem.den", "p/two"); err != nil {
		t.Fatal(err)
	}

	// A new pod: nothing in memory, the cells have the rows and the vectors.
	r2 := engine.NewRegistry(panicEmb{}, fp, 1, 0, false, log)
	r2.SetNotesStore(NewNotes(c, "xray"))
	if err := r2.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	res, err := r2.ResolveByQN(ctx, got.QN)
	if err != nil {
		t.Fatal(err)
	}
	if n, ok := res.Graph.Get(got.QN); !ok || n.Content != "alpha lives in etcd" {
		t.Fatalf("note after restart: %+v %v", n, ok)
	}
	if res.Graph.Stats().Nodes != 1 {
		t.Fatalf("the forgotten note came back: %d nodes", res.Graph.Stats().Nodes)
	}
}

func TestAccessOnCells_TheSameFlowsAsSQLite(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	svc := access.NewService(NewAccess(c, "xray"))
	if err := svc.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", ""); err != nil {
		t.Fatal(err)
	}
	tok, err := svc.CreateAgent(ctx, "bot", []string{"acme"}, false, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if a, ok := svc.Authenticate(ctx, tok); !ok || !a.Allows("acme") || a.ExpiresAt.IsZero() {
		t.Fatalf("authenticate: %+v %v", a, ok)
	}
	// A second pod (a second Service on the same cluster) sees it after a Watch tick.
	svc2 := access.NewService(NewAccess(c, "xray"))
	_ = svc2.Load(ctx)
	if _, ok := svc2.Authenticate(ctx, tok); !ok {
		t.Fatal("another process does not see the agent")
	}
	// The cluster holds the hash, never the token.
	var l mcell.MemoryCellList
	_ = c.List(ctx, &l, client.InNamespace("xray"))
	for _, cell := range l.Items {
		for _, e := range cell.Spec.Data {
			if strings.Contains(e.Bytes, tok) {
				t.Fatalf("cell %s holds the token", cell.Name)
			}
		}
	}
	// Grants follow a tenant's deletion; rotation kills the old token.
	_, _ = svc.CreateTenant(ctx, "beta", "", "")
	_ = svc.Grant(ctx, "bot", "beta", false)
	if err := svc.DeleteTenant(ctx, "beta"); err != nil {
		t.Fatal(err)
	}
	if a, _ := svc.Authenticate(ctx, tok); a.Allows("beta") || !a.Allows("acme") {
		t.Fatalf("grants after deleting a tenant: %+v", a)
	}
	tok2, _ := svc.RotateAgent(ctx, "bot", 0)
	if _, ok := svc.Authenticate(ctx, tok); ok {
		t.Fatal("the old token survived a rotation")
	}
	if a, ok := svc.Authenticate(ctx, tok2); !ok || !a.ExpiresAt.IsZero() {
		t.Fatalf("rotated token: %+v %v", a, ok)
	}
	// Version moves on every write and holds still otherwise.
	st := NewAccess(c, "xray")
	v1, _ := st.Version(ctx)
	v2, _ := st.Version(ctx)
	if v1 != v2 {
		t.Fatal("version changed with no write")
	}
	_, _ = svc.CreateTenant(ctx, "gamma", "", "")
	if v3, _ := st.Version(ctx); v3 == v1 {
		t.Fatal("version did not change after a write")
	}
	tok, err = svc.EnsureAdmin(ctx, 0)
	if err != nil || tok == "" {
		t.Fatalf("first admin on cells: %q %v", tok, err)
	}
	if a, ok := svc.Authenticate(ctx, tok); !ok || !a.Admin {
		t.Fatal("first admin on cells does not authenticate")
	}
}

func TestRegistryOnCells_RemoveNotesMapDropsCellsOfAMapThisPodNeverLoaded(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	fp := engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}
	log := zerologNop()

	r1 := engine.NewRegistry(stubEmb{}, fp, 1, 0, false, log)
	r1.SetNotesStore(NewNotes(c, "xray"))
	if _, err := r1.Remember(ctx, "mem.den", engine.Note{Text: "alpha lives in etcd", Key: "p/one"}); err != nil {
		t.Fatal(err)
	}

	// Another replica: it never loaded mem.den, and is asked to delete it.
	r2 := engine.NewRegistry(panicEmb{}, fp, 1, 0, false, log)
	st := NewNotes(c, "xray")
	r2.SetNotesStore(st)
	if ok, err := r2.RemoveNotesMap(ctx, "mem.den"); err != nil || ok {
		t.Fatalf("remove: %v %v", ok, err)
	}
	if d, err := st.Load(ctx, "mem.den"); err != nil || d != nil {
		t.Fatalf("cells remain: %+v %v", d, err)
	}

	// The tenant is created again and the pods restart: the map starts empty.
	r3 := engine.NewRegistry(panicEmb{}, fp, 1, 0, false, log)
	r3.SetNotesStore(NewNotes(c, "xray"))
	if err := r3.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	for _, l := range r3.Labels() {
		if l == "mem.den" {
			t.Fatal("the deleted tenant's notes came back after a restart")
		}
	}
}

// Two replicas over the same cluster: a change on one must not be undone by a
// change on the other before its copy catches up.
func TestAccessOnCells_StaleReplicaDoesNotUndoARotation(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	a := access.NewService(NewAccess(c, "xray"))
	b := access.NewService(NewAccess(c, "xray"))
	_ = a.Load(ctx)
	for _, k := range []string{"acme", "beta"} {
		if _, err := a.CreateTenant(ctx, k, "", ""); err != nil {
			t.Fatal(err)
		}
	}
	for name, change := range map[string]func(*access.Service) error{
		"grant":      func(s *access.Service) error { return s.Grant(ctx, "bot", "beta", false) },
		"set expiry": func(s *access.Service) error { _, err := s.SetExpiry(ctx, "bot", time.Hour); return err },
	} {
		t.Run(name, func(t *testing.T) {
			old, err := a.CreateAgent(ctx, "bot", []string{"acme"}, false, 0)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = a.DeleteAgent(ctx, "bot") })
			if err := b.Load(ctx); err != nil {
				t.Fatal(err)
			}
			cur, err := a.RotateAgent(ctx, "bot", 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := change(b); err != nil { // b's copy still has the old hash
				t.Fatal(err)
			}
			for _, s := range []*access.Service{a, b} {
				if err := s.Load(ctx); err != nil {
					t.Fatal(err)
				}
				if _, ok := s.Authenticate(ctx, old); ok {
					t.Fatal("the token that was rotated away works again")
				}
				if _, ok := s.Authenticate(ctx, cur); !ok {
					t.Fatal("the current token stopped working")
				}
			}
		})
	}
}

func TestAccessOnCells_UpdateRetriesOnConflict(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	st := NewAccess(c, "xray")
	if err := st.PutAgent(ctx, access.Agent{Name: "bot", Hash: "h0", Tenants: []string{"acme"}}); err != nil {
		t.Fatal(err)
	}
	raced := false
	err := st.UpdateAgent(ctx, "bot", func(g *access.Agent) {
		if !raced { // another replica writes between this read and this write
			raced = true
			_ = st.PutAgent(ctx, access.Agent{Name: "bot", Hash: "h1", Tenants: []string{"acme"}})
		}
		g.Tenants = append(g.Tenants, "beta")
	})
	if err != nil {
		t.Fatal(err)
	}
	ags, _ := st.Agents(ctx)
	if len(ags) != 1 || ags[0].Hash != "h1" || len(ags[0].Tenants) != 2 {
		t.Fatalf("the racing write was overwritten: %+v", ags)
	}
}

// Deleting a tenant changes each agent granted it in place: a rotation another
// replica makes between the agent list and the write is kept, so the old token
// hash does not come back.
func TestAccessOnCells_DeleteTenantKeepsAConcurrentRotation(t *testing.T) {
	ctx := context.Background()
	s := runtime.NewScheme()
	if err := mcell.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	base := fake.NewClientBuilder().WithScheme(s).Build()
	other := access.NewService(NewAccess(base, "xray"))
	_ = other.Load(ctx)
	for _, k := range []string{"acme", "beta"} {
		if _, err := other.CreateTenant(ctx, k, "", ""); err != nil {
			t.Fatal(err)
		}
	}
	old, err := other.CreateAgent(ctx, "bot", []string{"acme", "beta"}, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	var cur string
	rotated := false
	// The deleting replica lists the agents; right after, the other rotates bot.
	c := interceptor.NewClient(base, interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
			err := cl.List(ctx, l, opts...)
			if !rotated {
				rotated = true
				if cur, err = other.RotateAgent(ctx, "bot", 0); err != nil {
					return err
				}
			}
			return err
		},
	})
	if err := NewAccess(c, "xray").DeleteTenant(ctx, "beta"); err != nil {
		t.Fatal(err)
	}
	check := access.NewService(NewAccess(base, "xray"))
	if err := check.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := check.Authenticate(ctx, old); ok {
		t.Fatal("tenant_delete brought the rotated-away token back")
	}
	a, ok := check.Authenticate(ctx, cur)
	if !ok {
		t.Fatal("the rotated token stopped working")
	}
	if a.Allows("beta") || !a.Allows("acme") {
		t.Fatalf("grants after delete: %v", a.Tenants)
	}
}

// countEmb counts the notes sent to the embedder.
type countEmb struct {
	stubEmb
	n *int
}

func (e countEmb) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	*e.n += len(texts)
	return e.stubEmb.EmbedBatch(ctx, texts)
}

// twoPods is two registries over one cluster: the replicas of serve-snapshots.
// embedsB counts what pod b sends to its embedder.
func twoPods(t *testing.T) (ctx context.Context, a, b *engine.Registry, embedsB *int, c client.Client) {
	t.Helper()
	ctx = context.Background()
	c, _ = fakeCluster(t)
	fp := engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}
	a = engine.NewRegistry(stubEmb{}, fp, 1, 0, false, zerologNop())
	a.SetNotesStore(NewNotes(c, "xray"))
	embedsB = new(int)
	b = engine.NewRegistry(countEmb{n: embedsB}, fp, 1, 0, false, zerologNop())
	b.SetNotesStore(NewNotes(c, "xray"))
	return ctx, a, b, embedsB, c
}

// notesIn is the note text of every note the registry serves for label, by file.
func notesIn(t *testing.T, ctx context.Context, r *engine.Registry, label string) map[string]string {
	t.Helper()
	res, err := r.ResolveMap(ctx, label)
	if err != nil {
		t.Fatalf("resolve %s: %v", label, err)
	}
	out := map[string]string{}
	for _, n := range res.Graph.Nodes() {
		out[n.FilePath] = n.Content
	}
	return out
}

func wantTexts(t *testing.T, got map[string]string, want ...string) {
	t.Helper()
	have := map[string]int{}
	for _, v := range got {
		have[v]++
	}
	if len(got) != len(want) {
		t.Fatalf("notes = %v, want texts %v", have, want)
	}
	for _, w := range want {
		if have[w] != 1 {
			t.Fatalf("notes = %v, want texts %v", have, want)
		}
	}
}

func TestNotesReload_OtherReplicaSeesNewReplacedAndForgottenNotes(t *testing.T) {
	ctx, a, b, embedsB, _ := twoPods(t)
	if _, err := a.Remember(ctx, "mem.t", engine.Note{Text: "first", Key: "p/one"}); err != nil {
		t.Fatal(err)
	}
	if err := b.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	wantTexts(t, notesIn(t, ctx, b, "mem.t"), "first")
	*embedsB = 0

	steps := []struct {
		name string
		do   func() error
		want []string
	}{
		{"new", func() error {
			_, err := a.Remember(ctx, "mem.t", engine.Note{Text: "second", Key: "p/two"})
			return err
		}, []string{"first", "second"}},
		{"replace", func() error {
			_, err := a.Remember(ctx, "mem.t", engine.Note{Text: "second, revised", Key: "p/two"})
			return err
		}, []string{"first", "second, revised"}},
		{"forget", func() error { _, err := a.ForgetKey(ctx, "mem.t", "p/two"); return err }, []string{"first"}},
	}
	for _, s := range steps {
		if err := s.do(); err != nil {
			t.Fatalf("%s: %v", s.name, err)
		}
		if err := b.ReloadStoredNotes(ctx); err != nil {
			t.Fatalf("%s: reload: %v", s.name, err)
		}
		wantTexts(t, notesIn(t, ctx, b, "mem.t"), s.want...)
	}
	if *embedsB != 0 {
		t.Fatalf("pod b embedded %d notes; the stored vectors should serve", *embedsB)
	}
}

func TestNotesReload_OwnWriteAfterReloadNeitherErasesNorResurrects(t *testing.T) {
	ctx, a, b, _, c := twoPods(t)
	for _, n := range []engine.Note{{Text: "keep", Key: "p/keep"}, {Text: "gone", Key: "p/gone"}} {
		if _, err := a.Remember(ctx, "mem.t", n); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	// a forgets one and adds one; b reloads, then writes its own note.
	if _, err := a.ForgetKey(ctx, "mem.t", "p/gone"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Remember(ctx, "mem.t", engine.Note{Text: "from a", Key: "p/a"}); err != nil {
		t.Fatal(err)
	}
	if err := b.ReloadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Remember(ctx, "mem.t", engine.Note{Text: "from b", Key: "p/b"}); err != nil {
		t.Fatal(err)
	}
	// b's write kept a's note and did not bring the forgotten one back; a sees b's.
	if err := a.ReloadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	want := []string{"keep", "from a", "from b"}
	wantTexts(t, notesIn(t, ctx, a, "mem.t"), want...)
	wantTexts(t, notesIn(t, ctx, b, "mem.t"), want...)
	// and the cluster holds exactly that, as a pod starting now would load it.
	fresh := engine.NewRegistry(stubEmb{}, engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}, 1, 0, false, zerologNop())
	fresh.SetNotesStore(NewNotes(c, "xray"))
	if err := fresh.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	wantTexts(t, notesIn(t, ctx, fresh, "mem.t"), want...)
}

func TestNotesWatch_PicksUpAnotherReplicasWriteWithinTheInterval(t *testing.T) {
	ctx, a, b, _, _ := twoPods(t)
	if _, err := a.Remember(ctx, "mem.t", engine.Note{Text: "first", Key: "p/one"}); err != nil {
		t.Fatal(err)
	}
	if err := b.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go b.WatchStoredNotes(wctx, 10*time.Millisecond)
	if _, err := a.Remember(ctx, "mem.t", engine.Note{Text: "second", Key: "p/two"}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(notesIn(t, ctx, b, "mem.t")) != 2 {
		if time.Now().After(deadline) {
			t.Fatalf("b never saw a's note: %v", notesIn(t, ctx, b, "mem.t"))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestNotesReload_ConcurrentWithOwnWritesLosesNone(t *testing.T) {
	ctx, a, b, _, _ := twoPods(t)
	if _, err := a.Remember(ctx, "mem.t", engine.Note{Text: "seed", Key: "p/seed"}); err != nil {
		t.Fatal(err)
	}
	if err := b.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				_ = b.ReloadStoredNotes(ctx)
			}
		}
	}()
	want := []string{"seed"}
	for i := 0; i < 30; i++ {
		text := "own " + strings.Repeat("x", i)
		if _, err := b.Remember(ctx, "mem.t", engine.Note{Text: text, Key: "p/own" + strings.Repeat("x", i)}); err != nil {
			t.Fatal(err)
		}
		want = append(want, text)
	}
	close(stop)
	<-done
	if err := b.ReloadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	wantTexts(t, notesIn(t, ctx, b, "mem.t"), want...)
}

func TestNotesVersions_PerMap(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	st := NewNotes(c, "xray")
	rel0, res0 := note("b.md", "big")
	if err := st.Sync(ctx, "big", engine.NotesData{Files: map[string]parser.Result{rel0: res0}}); err != nil {
		t.Fatal(err)
	}
	rel, res := note("a.md", "one")
	if err := st.Sync(ctx, "small", engine.NotesData{Files: map[string]parser.Result{rel: res}}); err != nil {
		t.Fatal(err)
	}
	v1, err := st.Versions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(v1) != 2 || v1["big"] == "" || v1["small"] == "" {
		t.Fatalf("versions: %v", v1)
	}
	if labels, _ := st.Labels(ctx); len(labels) != 2 || labels[0] != "big" || labels[1] != "small" {
		t.Fatalf("labels: %v", labels)
	}
	rel, res = note("a.md", "one, edited")
	if err := st.Sync(ctx, "small", engine.NotesData{Files: map[string]parser.Result{rel: res}}); err != nil {
		t.Fatal(err)
	}
	v2, _ := st.Versions(ctx)
	if v2["small"] == v1["small"] || v2["big"] != v1["big"] {
		t.Fatalf("a write must move its own map only: %v -> %v", v1, v2)
	}
	if v3, _ := st.Versions(ctx); v3["small"] != v2["small"] || v3["big"] != v2["big"] {
		t.Fatalf("no write, version moved: %v -> %v", v2, v3)
	}
}

// pagedClient serves a metadata list in pages of at most 500, as the API server does, and counts the calls.
func pagedClient(c client.WithWatch, lists *int) client.Client {
	return interceptor.NewClient(c, interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
			if pl, ok := l.(*metav1.PartialObjectMetadataList); ok {
				*lists++
				var lo client.ListOptions
				lo.ApplyOptions(opts)
				start := 0
				if lo.Continue != "" {
					start, _ = strconv.Atoi(lo.Continue)
				}
				if err := cl.List(ctx, pl, client.InNamespace(lo.Namespace), client.MatchingLabelsSelector{Selector: lo.LabelSelector}); err != nil {
					return err
				}
				total := len(pl.Items)
				end := min(start+500, total)
				pl.Items, pl.Continue = pl.Items[start:end], ""
				if end < total {
					pl.Continue = strconv.Itoa(end)
				}
				return nil
			}
			return cl.List(ctx, l, opts...)
		},
	})
}

func TestNotesVersions_FollowsContinueAcrossPages(t *testing.T) {
	ctx := context.Background()
	sch := runtime.NewScheme()
	if err := mcell.AddToScheme(sch); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(sch).Build()
	files := map[string]parser.Result{}
	for i := 0; i < 1200; i++ {
		rel, res := note(fmt.Sprintf("n%d.md", i), "text")
		files[rel] = res
	}
	if err := NewNotes(c, "xray").Sync(ctx, "big", engine.NotesData{Files: files}); err != nil {
		t.Fatal(err)
	}
	lists := 0
	paged := NewNotes(pagedClient(c, &lists), "xray")
	got, err := paged.Versions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := NewNotes(c, "xray").Versions(ctx)
	if lists < 3 || got["big"] != want["big"] {
		t.Fatalf("lists=%d (want 3 pages), hash over all cells %s vs %s", lists, got["big"], want["big"])
	}
}

// spyStore wraps the cell store: it counts Load per map and can fail one map's Load.
type spyStore struct {
	*Notes
	mu    sync.Mutex
	loads map[string]int
	fail  string
	// hold: after reading label's rows, Load tells `held` and waits for `release`,
	// so a test can run another operation while a reload is half done.
	hold          string
	held, release chan struct{}
	afterSync     func()
	synced        engine.NotesData // the last NotesData handed to Sync
	deleted       chan string      // when set, Delete reports the map it removes
}

func (s *spyStore) Load(ctx context.Context, label string) (*engine.NotesData, error) {
	s.mu.Lock()
	s.loads[label]++
	fail := s.fail == label
	s.mu.Unlock()
	if fail {
		return nil, errors.New("boom")
	}
	d, err := s.Notes.Load(ctx, label)
	if s.hold == label {
		s.held <- struct{}{}
		<-s.release
	}
	return d, err
}

// Sync runs afterSync once the store has written, to inject another replica's write.
func (s *spyStore) Sync(ctx context.Context, label string, d engine.NotesData) error {
	s.mu.Lock()
	s.synced = d
	s.mu.Unlock()
	err := s.Notes.Sync(ctx, label, d)
	if s.afterSync != nil {
		s.afterSync()
	}
	return err
}

func (s *spyStore) Delete(ctx context.Context, label string) error {
	if s.deleted != nil {
		s.deleted <- label
	}
	return s.Notes.Delete(ctx, label)
}

func (s *spyStore) count(l string) int { s.mu.Lock(); defer s.mu.Unlock(); return s.loads[l] }

func TestNotesReload_OnlyTheMovedMapIsLoaded_AndAFailingMapDoesNotBlockTheOthers(t *testing.T) {
	ctx, a, _, _, c := twoPods(t)
	fp := engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}
	spy := &spyStore{Notes: NewNotes(c, "xray"), loads: map[string]int{}}
	b := engine.NewRegistry(stubEmb{}, fp, 1, 0, false, zerologNop())
	b.SetNotesStore(spy)
	for _, l := range []string{"mem.x", "mem.y"} {
		if _, err := a.Remember(ctx, l, engine.Note{Text: "one", Key: "p/one"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	if err := b.ReloadStoredNotes(ctx); err != nil { // nothing moved since the load
		t.Fatal(err)
	}
	if spy.count("mem.x") != 1 || spy.count("mem.y") != 1 {
		t.Fatalf("a reload with nothing moved loaded maps: %v", spy.loads)
	}

	if _, err := a.Remember(ctx, "mem.y", engine.Note{Text: "two", Key: "p/two"}); err != nil {
		t.Fatal(err)
	}
	if err := b.ReloadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	if spy.count("mem.x") != 1 || spy.count("mem.y") != 2 {
		t.Fatalf("only mem.y moved, loads: %v", spy.loads)
	}

	// both move; mem.x cannot be loaded: mem.y still reloads, and mem.x is retried.
	for _, l := range []string{"mem.x", "mem.y"} {
		if _, err := a.Remember(ctx, l, engine.Note{Text: "three", Key: "p/three"}); err != nil {
			t.Fatal(err)
		}
	}
	spy.mu.Lock()
	spy.fail = "mem.x"
	spy.mu.Unlock()
	if err := b.ReloadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	if got := notesIn(t, ctx, b, "mem.y"); len(got) != 3 {
		t.Fatalf("mem.y blocked by mem.x: %v", got)
	}
	if got := notesIn(t, ctx, b, "mem.x"); len(got) != 1 {
		t.Fatalf("mem.x changed though its load failed: %v", got)
	}
	spy.mu.Lock()
	spy.fail = ""
	spy.mu.Unlock()
	if err := b.ReloadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	if got := notesIn(t, ctx, b, "mem.x"); len(got) != 2 {
		t.Fatalf("mem.x not retried: %v", got)
	}
}

// reloadHalfDone starts a reload of mem.t on a pod whose store holds the rows
// back after reading them, and returns once it has read them. release lets it finish.
func reloadHalfDone(t *testing.T) (ctx context.Context, spy *spyStore, b *engine.Registry, c client.Client, release func(), reloaded chan struct{}) {
	t.Helper()
	ctx, a, _, _, c := twoPods(t)
	spy = &spyStore{Notes: NewNotes(c, "xray"), loads: map[string]int{}, hold: "mem.t", held: make(chan struct{}), release: make(chan struct{})}
	b = engine.NewRegistry(stubEmb{}, engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}, 1, 0, false, zerologNop())
	b.SetNotesStore(spy)
	if _, err := a.Remember(ctx, "mem.t", engine.Note{Text: "stays", Key: "p/stays", TTL: -1}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Remember(ctx, "mem.t", engine.Note{Text: "dies", Key: "p/dies", TTL: time.Minute}); err != nil {
		t.Fatal(err)
	}
	spy.mu.Lock()
	spy.hold = "" // not while b starts
	spy.mu.Unlock()
	if err := b.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	spy.mu.Lock()
	spy.hold = "mem.t"
	spy.mu.Unlock()
	if _, err := a.Remember(ctx, "mem.t", engine.Note{Text: "noise", Key: "p/noise", TTL: -1}); err != nil { // moves the version
		t.Fatal(err)
	}
	reloaded = make(chan struct{})
	go func() { _ = b.ReloadStoredNotes(ctx); close(reloaded) }()
	<-spy.held
	return ctx, spy, b, c, func() { close(spy.release) }, reloaded
}

func TestNotesReload_RemovedMapIsNotResurrected(t *testing.T) {
	ctx, spy, b, c, release, reloaded := reloadHalfDone(t)
	spy.deleted = make(chan string, 1)
	removed := make(chan struct{})
	go func() { _, _ = b.RemoveNotesMap(ctx, "mem.t"); close(removed) }() // a tenant_delete, while the reload holds stale rows
	// The store's Delete is the first thing the removal does after taking its lock. It must not
	// run until the reload has finished. A bounded wait cannot prove absence, so this can only
	// miss the bug (the removal goroutine not yet scheduled), never fail a correct build; without
	// the lock the removal reaches Delete within microseconds and the test fails.
	select {
	case <-spy.deleted:
		release()
		t.Fatal("the removal ran while a reload held rows read before it")
	case <-time.After(200 * time.Millisecond):
	}
	release()
	<-reloaded
	<-removed
	if got := <-spy.deleted; got != "mem.t" {
		t.Fatalf("deleted %q", got)
	}
	if _, err := b.ResolveMap(ctx, "mem.t"); err == nil {
		t.Fatal("the removed map came back in memory")
	}
	if l, _ := NewNotes(c, "xray").Labels(ctx); len(l) != 0 {
		t.Fatalf("the removed map's cells are still there: %v", l)
	}
}

func TestNotesReload_SweepRacingReloadDoesNotResurrectAnExpiredNote(t *testing.T) {
	ctx, spy, b, c, release, reloaded := reloadHalfDone(t)
	flushed := make(chan struct{}, 1)
	spy.afterSync = func() {
		select {
		case flushed <- struct{}{}:
		default:
		}
	}
	swept := make(chan struct{})
	go func() { _, _ = b.SweepMemory(ctx, "mem.t", time.Now().Add(time.Hour)); close(swept) }() // while the reload holds stale rows
	// The sweep drops the expired note and flushes it with Sync, which must wait for the reload.
	// Same limit as the removal test: a bounded wait can miss the bug, never fail a correct build.
	select {
	case <-flushed:
		release()
		t.Fatal("the sweep flushed while a reload held rows read before it")
	case <-time.After(200 * time.Millisecond):
	}
	release()
	<-reloaded
	<-swept
	if _, err := b.Remember(ctx, "mem.t", engine.Note{Text: "later", Key: "p/later", TTL: -1}); err != nil { // flushes whatever b holds
		t.Fatal(err)
	}
	fresh := engine.NewRegistry(stubEmb{}, engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}, 1, 0, false, zerologNop())
	fresh.SetNotesStore(NewNotes(c, "xray"))
	if err := fresh.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	for _, v := range notesIn(t, ctx, fresh, "mem.t") {
		if v == "dies" {
			t.Fatal("the expired note is back in the cells")
		}
	}
}

// applyNotes skips a note whose stored result equals the one in memory, so a reload after a pod's
// own write rebuilds nothing. That only works if the store's JSON round trip gives back an equal result.
func TestNotesStore_StoredResultEqualsTheOneThatWasWritten(t *testing.T) {
	ctx, _, _, _, c := twoPods(t)
	spy := &spyStore{Notes: NewNotes(c, "xray"), loads: map[string]int{}}
	r := engine.NewRegistry(stubEmb{}, engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}, 1, 0, false, zerologNop())
	r.SetNotesStore(spy)
	for _, n := range []engine.Note{{Text: "plain", Key: "p/a", TTL: -1}, {Text: "with ünï\n# heading\n\ncode `x`", Key: "p/b"}} {
		if _, err := r.Remember(ctx, "mem.z", n); err != nil {
			t.Fatal(err)
		}
	}
	loaded, err := NewNotes(c, "xray").Load(ctx, "mem.z")
	if err != nil {
		t.Fatal(err)
	}
	if len(spy.synced.Files) != 2 || len(loaded.Files) != 2 {
		t.Fatalf("written %d, loaded %d notes", len(spy.synced.Files), len(loaded.Files))
	}
	for rel, res := range spy.synced.Files {
		if !reflect.DeepEqual(res, loaded.Files[rel]) {
			t.Fatalf("%s differs after the round trip:\nwritten %#v\nloaded  %#v", rel, res, loaded.Files[rel])
		}
	}
}

func TestNotesReload_MapDeletedOnAnotherReplicaIsEmptiedHere(t *testing.T) {
	ctx, a, b, _, _ := twoPods(t)
	if _, err := a.Remember(ctx, "mem.t", engine.Note{Text: "first", Key: "p/one", TTL: -1}); err != nil {
		t.Fatal(err)
	}
	if err := b.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	if ok, err := a.RemoveNotesMap(ctx, "mem.t"); err != nil || !ok {
		t.Fatalf("remove: %v %v", ok, err)
	}
	if err := b.ReloadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	if got := notesIn(t, ctx, b, "mem.t"); len(got) != 0 {
		t.Fatalf("b still serves the deleted map's notes: %v", got)
	}
}

// failEmb fails while *fail is set and counts what it embeds otherwise.
type failEmb struct {
	stubEmb
	fail *bool
	n    *int
}

func (e failEmb) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	if *e.fail {
		return nil, errors.New("embedder unavailable")
	}
	*e.n += len(texts)
	return e.stubEmb.EmbedBatch(ctx, texts)
}

// A reload whose embed fails is retried at the next poll. The notes are applied
// before the embed, so without the retry the next poll finds the rows equal,
// marks the map seen and the notes are never embedded.
func TestNotesReload_AFailedEmbedIsRetriedAtTheNextPoll(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	fp := engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}
	a := engine.NewRegistry(stubEmb{}, fp, 1, 0, false, zerologNop())
	a.SetNotesStore(NewNotes(c, "xray"))
	fail, embeds := new(bool), new(int)
	b := engine.NewRegistry(failEmb{fail: fail, n: embeds}, fp, 1, 0, false, zerologNop())
	b.SetNotesStore(NewNotes(c, "xray"))
	if _, err := a.Remember(ctx, "mem.t", engine.Note{Text: "first", Key: "p/one"}); err != nil {
		t.Fatal(err)
	}
	if err := b.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Remember(ctx, "mem.t", engine.Note{Text: "second", Key: "p/two"}); err != nil {
		t.Fatal(err)
	}
	// The stored row of the new note carries no vector (written by a pod whose
	// embed had not finished, or by another embedder), so pod b embeds it itself.
	st := NewNotes(c, "xray")
	d, err := st.Load(ctx, "mem.t")
	if err != nil || d == nil {
		t.Fatalf("load: %v", err)
	}
	d.Cache = nil
	if err := st.Sync(ctx, "mem.t", *d); err != nil {
		t.Fatal(err)
	}
	*fail = true
	if err := b.ReloadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	wantTexts(t, notesIn(t, ctx, b, "mem.t"), "first", "second")
	if *embeds != 0 {
		t.Fatalf("precondition: nothing embedded while the embedder is down, got %d", *embeds)
	}
	*fail = false
	if err := b.ReloadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	if *embeds == 0 {
		t.Fatal("the reload after a failed embed embedded nothing; the new note stays without a vector")
	}
	after := *embeds
	if err := b.ReloadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	if *embeds != after {
		t.Fatalf("a reload with nothing pending embedded %d more", *embeds-after)
	}
}

// blockEmb blocks every embed while *on is set, until block is closed, and
// reports on entered that one is waiting.
type blockEmb struct {
	stubEmb
	on      *atomic.Bool
	match   string // when set, only a batch with a text containing it blocks
	entered chan struct{}
	block   chan struct{}
}

func (e blockEmb) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	hit := e.match == ""
	for _, t := range texts {
		hit = hit || strings.Contains(t, e.match)
	}
	if e.on.Load() && hit {
		select {
		case e.entered <- struct{}{}:
		default:
		}
		<-e.block
	}
	return e.stubEmb.EmbedBatch(ctx, texts)
}

// A reload stuck in its embed holds up only its own map: a forget in another
// tenant's map goes through at once. The store read and the embed run outside
// the notes locks.
func TestNotesReload_AStalledEmbedDoesNotBlockWritesToOtherMaps(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	fp := engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}
	a := engine.NewRegistry(stubEmb{}, fp, 1, 0, false, zerologNop())
	a.SetNotesStore(NewNotes(c, "xray"))
	on := new(atomic.Bool)
	emb := blockEmb{on: on, entered: make(chan struct{}, 1), block: make(chan struct{})}
	b := engine.NewRegistry(emb, fp, 1, 0, false, zerologNop())
	b.SetNotesStore(NewNotes(c, "xray"))
	for _, m := range []string{"mem.x", "mem.y"} {
		if _, err := a.Remember(ctx, m, engine.Note{Text: "first in " + m, Key: "p/one", TTL: -1}); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	// A new note in mem.x whose stored row has no vector, so b must embed it.
	if _, err := a.Remember(ctx, "mem.x", engine.Note{Text: "second", Key: "p/two", TTL: -1}); err != nil {
		t.Fatal(err)
	}
	st := NewNotes(c, "xray")
	d, err := st.Load(ctx, "mem.x")
	if err != nil || d == nil {
		t.Fatalf("load: %v", err)
	}
	d.Cache = nil
	if err := st.Sync(ctx, "mem.x", *d); err != nil {
		t.Fatal(err)
	}
	on.Store(true)
	reloaded := make(chan struct{})
	go func() { _ = b.ReloadStoredNotes(ctx); close(reloaded) }()
	select {
	case <-emb.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the reload never reached the embedder")
	}
	forgot := make(chan error, 1)
	go func() { _, err := b.ForgetKey(ctx, "mem.y", "p/one"); forgot <- err }()
	select {
	case err := <-forgot:
		if err != nil {
			t.Fatalf("forget in another map: %v", err)
		}
	case <-time.After(5 * time.Second):
		close(emb.block)
		t.Fatal("a forget in another map waited for a reload stuck in its embed")
	}
	close(emb.block)
	<-reloaded
	wantTexts(t, notesIn(t, ctx, b, "mem.x"), "first in mem.x", "second")
}

// A write of this pod during a reload waits for the reload's read and swap, so
// it writes on top of the rows it read: it neither undoes the reload nor deletes
// the note another replica wrote. The cells store writes a map as a diff against
// the rows it last read, which is why the read and the swap stay one step.
func TestNotesReload_OwnWriteDuringAReloadKeepsTheOtherReplicasNote(t *testing.T) {
	ctx, spy, b, c, release, reloaded := reloadHalfDone(t)
	spy.mu.Lock()
	spy.hold = "" // only the reload's read is held; this pod's own reads go through
	spy.mu.Unlock()
	wrote := make(chan error, 1)
	go func() {
		_, err := b.Remember(ctx, "mem.t", engine.Note{Text: "mine", Key: "p/mine", TTL: -1})
		wrote <- err
	}()
	release()
	<-reloaded
	if err := <-wrote; err != nil {
		t.Fatal(err)
	}
	wantTexts(t, notesIn(t, ctx, b, "mem.t"), "stays", "dies", "noise", "mine")
	fresh := engine.NewRegistry(stubEmb{}, engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}, 1, 0, false, zerologNop())
	fresh.SetNotesStore(NewNotes(c, "xray"))
	if err := fresh.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	wantTexts(t, notesIn(t, ctx, fresh, "mem.t"), "stays", "dies", "noise", "mine")
}

// A write of this pod stuck in its embed holds up only its own map, even while
// a reload of that map waits for it: a remember in another tenant's map goes
// through at once. With one lock for every map, the waiting reload queued
// every other tenant's remember and forget behind the stalled embed.
func TestNotesReload_AStalledWriteDoesNotBlockOtherMapsWhileAReloadWaits(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	fp := engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}
	a := engine.NewRegistry(stubEmb{}, fp, 1, 0, false, zerologNop())
	a.SetNotesStore(NewNotes(c, "xray"))
	on := new(atomic.Bool)
	on.Store(true)
	emb := blockEmb{on: on, match: "slow", entered: make(chan struct{}, 1), block: make(chan struct{})}
	b := engine.NewRegistry(emb, fp, 1, 0, false, zerologNop())
	b.SetNotesStore(NewNotes(c, "xray"))
	if _, err := b.Remember(ctx, "mem.x", engine.Note{Text: "first", Key: "p/first", TTL: -1}); err != nil {
		t.Fatal(err)
	}
	if err := a.LoadStoredNotes(ctx); err != nil { // both replicas hold mem.x before the stall
		t.Fatal(err)
	}
	stalled := make(chan error, 1)
	go func() {
		_, err := b.Remember(ctx, "mem.x", engine.Note{Text: "a slow note", Key: "p/slow", TTL: -1})
		stalled <- err
	}()
	select {
	case <-emb.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the write never reached the embedder")
	}
	if _, err := a.Remember(ctx, "mem.x", engine.Note{Text: "from the other replica", Key: "p/a", TTL: -1}); err != nil {
		t.Fatal(err)
	}
	reloaded := make(chan struct{})
	go func() { _ = b.ReloadStoredNotes(ctx); close(reloaded) }()
	time.Sleep(200 * time.Millisecond) // the reload now waits for mem.x
	wrote := make(chan error, 1)
	go func() {
		_, err := b.Remember(ctx, "mem.y", engine.Note{Text: "quick", Key: "p/q", TTL: -1})
		wrote <- err
	}()
	select {
	case err := <-wrote:
		if err != nil {
			t.Fatalf("remember in another map: %v", err)
		}
	case <-time.After(5 * time.Second):
		close(emb.block)
		t.Fatal("a remember in another map waited for a write stuck in its embed")
	}
	close(emb.block)
	if err := <-stalled; err != nil {
		t.Fatal(err)
	}
	<-reloaded
	wantTexts(t, notesIn(t, ctx, b, "mem.x"), "first", "a slow note", "from the other replica")
}

// A deleted tenant's rows stay in the store until the next start, and a late
// write of another replica can put them back. A reload registers a map it does
// not hold only for a tenant this process knows, so a new tenant of the same key
// never reads them.
func TestNotesReload_RegistersAMapOnlyForALiveTenant(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	fp := engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}
	a := engine.NewRegistry(stubEmb{}, fp, 1, 0, false, zerologNop())
	a.SetNotesStore(NewNotes(c, "xray"))
	b := engine.NewRegistry(stubEmb{}, fp, 1, 0, false, zerologNop())
	b.SetNotesStore(NewNotes(c, "xray"))
	live := new(atomic.Bool)
	b.SetNotesLive(func(_ context.Context, label string) bool { return label != "mem.gone" || live.Load() })
	if _, err := a.Remember(ctx, "mem.gone", engine.Note{Text: "left behind", Key: "p/old", TTL: -1}); err != nil {
		t.Fatal(err)
	}
	if err := b.ReloadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	for _, l := range b.Labels() {
		if l == "mem.gone" {
			t.Fatal("a reload registered the map of a tenant this process does not know")
		}
	}
	live.Store(true) // the tenant shows up here: the map is registered at the next poll
	if err := b.ReloadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	wantTexts(t, notesIn(t, ctx, b, "mem.gone"), "left behind")
}

// blockQueryEmb blocks EmbedQuery (the routing summary embed of a newly registered map) for texts containing match.
type blockQueryEmb struct {
	stubEmb
	on      *atomic.Bool
	match   string
	entered chan struct{}
	block   chan struct{}
}

func (e blockQueryEmb) EmbedQuery(ctx context.Context, t string) ([]float32, error) {
	if e.on.Load() && strings.Contains(t, e.match) {
		select {
		case e.entered <- struct{}{}:
		default:
		}
		<-e.block
	}
	return e.stubEmb.EmbedQuery(ctx, t)
}

// A reload stuck in one map's embed must not hold up tenant_delete of another map.
func TestNotesReload_AStuckMapDoesNotStallAnotherTenantsDelete(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	fp := engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}
	a := engine.NewRegistry(stubEmb{}, fp, 1, 0, false, zerologNop())
	a.SetNotesStore(NewNotes(c, "xray"))
	on := new(atomic.Bool)
	emb := blockQueryEmb{on: on, match: "mem.x", entered: make(chan struct{}, 1), block: make(chan struct{})}
	b := engine.NewRegistry(emb, fp, 1, 0, false, zerologNop())
	b.SetNotesStore(NewNotes(c, "xray"))
	if _, err := a.Remember(ctx, "mem.y", engine.Note{Text: "in y", Key: "p/y", TTL: -1}); err != nil {
		t.Fatal(err)
	}
	if err := b.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Remember(ctx, "mem.x", engine.Note{Text: "in x", Key: "p/x", TTL: -1}); err != nil {
		t.Fatal(err)
	}
	on.Store(true)
	reloaded := make(chan struct{})
	go func() { _ = b.ReloadStoredNotes(ctx); close(reloaded) }()
	select {
	case <-emb.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the reload never reached the summary embed of mem.x")
	}
	removed := make(chan error, 1)
	go func() { _, err := b.RemoveNotesMap(ctx, "mem.y"); removed <- err }()
	select {
	case err := <-removed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		close(emb.block)
		<-reloaded
		t.Fatal("tenant_delete of mem.y waited for mem.x's stuck embed")
	}
	close(emb.block)
	<-reloaded
}

// A replica that already holds a tenant's map must stop applying it once the tenant is gone,
// or rows a late write puts back reach a re-created tenant of the same key.
func TestNotesReload_AHeldMapOfADeletedTenantIsDropped(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	fp := engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}
	a := engine.NewRegistry(stubEmb{}, fp, 1, 0, false, zerologNop())
	a.SetNotesStore(NewNotes(c, "xray"))
	b := engine.NewRegistry(stubEmb{}, fp, 1, 0, false, zerologNop())
	b.SetNotesStore(NewNotes(c, "xray"))
	live := new(atomic.Bool)
	live.Store(true)
	b.SetNotesLive(func(_ context.Context, label string) bool { return label != "mem.acme" || live.Load() })
	if _, err := a.Remember(ctx, "mem.acme", engine.Note{Text: "before delete", Key: "p/one", TTL: -1}); err != nil {
		t.Fatal(err)
	}
	if err := b.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	live.Store(false) // tenant acme deleted (b's access service knows); a late write on a puts a row back
	if _, err := a.Remember(ctx, "mem.acme", engine.Note{Text: "written back after delete", Key: "p/late", TTL: -1}); err != nil {
		t.Fatal(err)
	}
	if err := b.ReloadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	for _, l := range b.Labels() {
		if l == "mem.acme" {
			got := notesIn(t, ctx, b, "mem.acme")
			t.Fatalf("b still serves the deleted tenant's map after a reload: %v", got)
		}
	}
}

// searchHas reports whether a search over label returns a hit whose file holds key.
func searchHas(t *testing.T, ctx context.Context, r *engine.Registry, label, query, key string) bool {
	t.Helper()
	res, err := r.ResolveMap(ctx, label)
	if err != nil {
		t.Fatalf("resolve %s: %v", label, err)
	}
	hits, err := res.Index.Search(ctx, query, nil, "", index.Select{}, 10)
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	for _, h := range hits {
		if strings.Contains(h.File, key) || strings.Contains(h.QN, key) {
			return true
		}
	}
	return false
}

// After a reload with the embedder down, a forgotten note must stop matching and a new one must match.
// Case a: every stored row carries its vector (what a cells writer stores). Case b: one row has no vector.
func TestNotesReload_SearchFollowsAReloadWithTheEmbedderDown(t *testing.T) {
	for _, stripped := range []bool{false, true} {
		t.Run(fmt.Sprintf("vectorless=%v", stripped), func(t *testing.T) {
			ctx := context.Background()
			c, _ := fakeCluster(t)
			fp := engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}
			a := engine.NewRegistry(stubEmb{}, fp, 1, 0, false, zerologNop())
			a.SetNotesStore(NewNotes(c, "xray"))
			fail, n := false, 0
			b := engine.NewRegistry(failEmb{fail: &fail, n: &n}, fp, 1, 0, false, zerologNop())
			b.SetNotesStore(NewNotes(c, "xray"))
			if _, err := a.Remember(ctx, "mem.s", engine.Note{Text: "zebra crossing rules for the old office", Key: "p/old", TTL: -1}); err != nil {
				t.Fatal(err)
			}
			if err := b.LoadStoredNotes(ctx); err != nil {
				t.Fatal(err)
			}
			if !searchHas(t, ctx, b, "mem.s", "zebra crossing", "p/old") {
				t.Fatal("setup: b cannot find the first note")
			}
			if _, err := a.ForgetKey(ctx, "mem.s", "p/old"); err != nil {
				t.Fatal(err)
			}
			if _, err := a.Remember(ctx, "mem.s", engine.Note{Text: "walrus parking policy for the new office", Key: "p/new", TTL: -1}); err != nil {
				t.Fatal(err)
			}
			if stripped {
				st := NewNotes(c, "xray")
				d, err := st.Load(ctx, "mem.s")
				if err != nil || d == nil {
					t.Fatalf("load: %v", err)
				}
				d.Cache = nil
				if err := st.Sync(ctx, "mem.s", *d); err != nil {
					t.Fatal(err)
				}
			}
			fail = true
			_ = b.ReloadStoredNotes(ctx)
			stale := searchHas(t, ctx, b, "mem.s", "zebra crossing", "p/old")
			fresh := searchHas(t, ctx, b, "mem.s", "walrus parking", "p/new")
			t.Logf("embedder down, vectorless=%v: forgotten note still found=%v, new note found=%v", stripped, stale, fresh)
			if stale || !fresh {
				t.Fail()
			}
		})
	}
}
