package cellstore

import (
	"context"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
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
