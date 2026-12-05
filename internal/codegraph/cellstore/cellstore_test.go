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

	"errors"
	"fmt"
	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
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
