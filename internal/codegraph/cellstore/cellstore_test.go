package cellstore

import (
	"context"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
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

func TestFirstAdminOnCells_FailsClosedWhenRotatedAwayAndTakesANewTokenAfterBreakGlass(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	open := func() *access.Service {
		svc := access.NewService(NewAccess(c, "xray"))
		if err := svc.Load(ctx); err != nil {
			t.Fatal(err)
		}
		return svc
	}
	const first, fresh = "xat_first-from-the-secret-0123456789", "xat_new-secret-after-break-glass-0123456789"
	svc := open()
	if tok, err := svc.EnsureAdminWithToken(ctx, time.Millisecond, first); err != nil || tok != first {
		t.Fatalf("fresh cells: %q %v", tok, err)
	}
	if _, err := svc.RotateAgent(ctx, access.FirstAdminName, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond) // every admin has expired
	// A restart: the rotated-away admin is expired, the file still holds the first token.
	if tok, err := open().EnsureAdminWithToken(ctx, time.Hour, first); err == nil || tok != "" {
		t.Fatalf("a rotated-away admin on cells must refuse the start: %q %v", tok, err)
	}
	// Break-glass: the cluster admin deletes the agent cell and replaces the Secret.
	if err := NewAccess(c, "xray").DeleteAgent(ctx, access.FirstAdminName); err != nil {
		t.Fatal(err)
	}
	svc = open()
	if tok, err := svc.EnsureAdminWithToken(ctx, time.Hour, fresh); err != nil || tok != fresh {
		t.Fatalf("a new token after the break-glass: %q %v", tok, err)
	}
	if a, ok := svc.Authenticate(ctx, fresh); !ok || !a.Admin {
		t.Fatal("the new token does not work on cells")
	}
}

func TestFirstAdminOnCells_DeletedAdminDoesNotReviveTheFileToken(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	open := func() *access.Service {
		svc := access.NewService(NewAccess(c, "xray"))
		if err := svc.Load(ctx); err != nil {
			t.Fatal(err)
		}
		return svc
	}
	const first = "xat_first-from-the-secret-0123456789"
	svc := open()
	if _, err := svc.EnsureAdminWithToken(ctx, time.Millisecond, first); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.RotateAgent(ctx, access.FirstAdminName, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateAgent(ctx, "ops", []string{"*"}, true, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := svc.DeleteAgent(ctx, access.FirstAdminName); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond) // every admin has expired
	if tok, err := open().EnsureAdminWithToken(ctx, time.Hour, first); err == nil || tok != "" {
		t.Fatalf("a deleted admin on cells must refuse the start: %q %v", tok, err)
	}
	if _, ok := open().Authenticate(ctx, first); ok {
		t.Fatal("the file token is an admin again on cells")
	}
}

// The cross-replica race on cells: two Services each delete one of two admins
// before seeing the other's delete, so no admin cell is left; a restart must
// not make the file's token an admin again.
func TestFirstAdminOnCells_TwoReplicasDeletingBothAdminsDoNotReviveTheFileToken(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	open := func() *access.Service {
		svc := access.NewService(NewAccess(c, "xray"))
		if err := svc.Load(ctx); err != nil {
			t.Fatal(err)
		}
		return svc
	}
	const first = "xat_first-from-the-secret-0123456789"
	a := open()
	if _, err := a.EnsureAdminWithToken(ctx, time.Hour, first); err != nil {
		t.Fatal(err)
	}
	if _, err := a.RotateAgent(ctx, access.FirstAdminName, time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, err := a.CreateAgent(ctx, "ops", []string{"*"}, true, time.Hour); err != nil {
		t.Fatal(err)
	}
	b := open()
	if err := a.DeleteAgent(ctx, access.FirstAdminName); err != nil {
		t.Fatal(err)
	}
	if err := b.DeleteAgent(ctx, "ops"); err != nil {
		t.Fatalf("replica b has not seen a's delete, so its guard passes: %v", err)
	}
	if as, _ := NewAccess(c, "xray").Agents(ctx); len(as) != 0 {
		t.Fatalf("the race must leave no agent cell: %+v", as)
	}
	restart := open()
	if tok, err := restart.EnsureAdminWithToken(ctx, time.Hour, first); err == nil || tok != "" {
		t.Fatalf("the file's token was given out before and must not come back: %q %v", tok, err)
	}
	if _, ok := restart.Authenticate(ctx, first); ok {
		t.Fatal("the file token is an admin again on cells")
	}
}

// fakeClusterWith is a fake cluster whose calls go through funcs first.
func fakeClusterWith(t *testing.T, funcs interceptor.Funcs) client.Client {
	t.Helper()
	s := runtime.NewScheme()
	if err := mcell.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return interceptor.NewClient(fake.NewClientBuilder().WithScheme(s).Build(), funcs)
}

// Two replicas recording the same token at once: both read no cell, the second
// create finds the first one's. Both must succeed, or a replica fails its start.
func TestFirstAdminOnCells_TwoReplicasRecordingTheSameTokenBothSucceed(t *testing.T) {
	ctx := context.Background()
	c := fakeClusterWith(t, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			if strings.HasPrefix(key.Name, "f-") {
				return apierrors.NewNotFound(schema.GroupResource{Group: "xray.triageagent.dev", Resource: "memorycells"}, key.Name)
			}
			return cl.Get(ctx, key, o, opts...)
		},
	})
	h := access.HashToken("xat_first-from-the-secret-0123456789")
	for i, replica := range []*Access{NewAccess(c, "xray"), NewAccess(c, "xray")} {
		if err := replica.MarkFirstAdminToken(ctx, h); err != nil {
			t.Fatalf("replica %d: %v", i, err)
		}
	}
}

// Two replicas of a fresh install create admin from the same file at once: both
// read no agent cell, and the second create finds the first one's. The second
// must start too, or a fresh install crash-loops a pod once.
func TestFirstAdminOnCells_TwoReplicasCreatingAdminFromTheSameFileBothStart(t *testing.T) {
	ctx := context.Background()
	const first = "xat_first-from-the-secret-0123456789"
	c := fakeClusterWith(t, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			if strings.HasPrefix(key.Name, "a-") {
				return apierrors.NewNotFound(schema.GroupResource{Group: "xray.triageagent.dev", Resource: "memorycells"}, key.Name)
			}
			return cl.Get(ctx, key, o, opts...)
		},
	})
	var replicas []*access.Service
	for range 2 {
		svc := access.NewService(NewAccess(c, "xray"))
		if err := svc.Load(ctx); err != nil {
			t.Fatal(err)
		}
		replicas = append(replicas, svc)
	}
	for i, svc := range replicas {
		if _, err := svc.EnsureAdminWithToken(ctx, time.Hour, first); err != nil {
			t.Fatalf("replica %d: %v", i, err)
		}
		if a, ok := svc.Authenticate(ctx, first); !ok || !a.Admin {
			t.Fatalf("replica %d: the file token does not open admin", i)
		}
	}
}

// A start that created admin but could not record its token (both of its tries)
// fails, and the next start, which finds admin working with that token, records it.
func TestFirstAdminOnCells_AFailedRecordIsMadeUpAtTheNextStart(t *testing.T) {
	ctx := context.Background()
	failures := 0
	c := fakeClusterWith(t, interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.CreateOption) error {
			if strings.HasPrefix(o.GetName(), "f-") && failures < 2 {
				failures++
				return apierrors.NewServiceUnavailable("etcd is away")
			}
			return cl.Create(ctx, o, opts...)
		},
	})
	open := func() *access.Service {
		svc := access.NewService(NewAccess(c, "xray"))
		if err := svc.Load(ctx); err != nil {
			t.Fatal(err)
		}
		return svc
	}
	const first = "xat_first-from-the-secret-0123456789"
	if tok, err := open().EnsureAdminWithToken(ctx, time.Hour, first); err == nil || tok != "" {
		t.Fatalf("a start that could not record the token must fail: %q %v", tok, err)
	}
	st := NewAccess(c, "xray")
	if used, _ := st.FirstAdminTokenUsed(ctx, access.HashToken(first)); used {
		t.Fatal("precondition: the token is not recorded yet")
	}
	if tok, err := open().EnsureAdminWithToken(ctx, time.Hour, first); err != nil || tok != "" {
		t.Fatalf("the restart finds admin working: %q %v", tok, err)
	}
	if used, err := st.FirstAdminTokenUsed(ctx, access.HashToken(first)); err != nil || !used {
		t.Fatalf("the restart must record the token admin holds: %v %v", used, err)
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
