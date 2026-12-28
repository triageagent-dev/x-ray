package cellstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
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

// otherEmb stands for another embedding model of stubEmb's dimensions.
type otherEmb struct{ stubEmb }

func (o otherEmb) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	out, err := o.stubEmb.EmbedBatch(ctx, texts)
	for _, v := range out {
		v[1] = -v[1]
	}
	return out, err
}

func TestNotes_AVectorKeepsTheFingerprintItWasWrittenWith(t *testing.T) {
	ctx := context.Background()
	c, n := fakeCluster(t)
	st := NewNotes(c, "xray")
	rel, res := note("memory/alpha.md", "alpha one")
	d := engine.NotesData{
		Files:        map[string]parser.Result{rel: res},
		Cache:        map[string][]float32{"alpha one": {0.5, -1.25, 3}},
		Fingerprints: map[string]string{"alpha one": "model-a"},
	}
	if err := st.Sync(ctx, "mem.den", d); err != nil {
		t.Fatal(err)
	}
	if got, _ := NewNotes(c, "xray").Load(ctx, "mem.den"); got == nil || got.Fingerprints["alpha one"] != "model-a" {
		t.Fatalf("fingerprint after a load: %+v", got)
	}
	// The same vector under another fingerprint is one update of its cell.
	before := *n
	d.Fingerprints["alpha one"] = "model-b"
	if err := st.Sync(ctx, "mem.den", d); err != nil {
		t.Fatal(err)
	}
	if n.update != before.update+1 {
		t.Fatalf("a changed fingerprint must rewrite the cell: %+v -> %+v", before, *n)
	}
	if got, _ := NewNotes(c, "xray").Load(ctx, "mem.den"); got == nil || got.Fingerprints["alpha one"] != "model-b" {
		t.Fatalf("a changed fingerprint was not written: %+v", got)
	}
}

func TestRegistryOnCells_AChangedModelReEmbedsAndWritesBack(t *testing.T) {
	ctx := context.Background()
	c, n := fakeCluster(t)
	log := zerologNop()
	r1 := engine.NewRegistry(stubEmb{}, engine.EmbedFingerprint{Model: "a", Dims: 4, MaxInputChars: 8192}, 1, 0, false, log)
	r1.SetNotesStore(NewNotes(c, "xray"))
	got, err := r1.Remember(ctx, "mem.den", engine.Note{Text: "alpha lives in etcd", Key: "p/one"})
	if err != nil {
		t.Fatal(err)
	}

	// A new pod with another model of the same dimensions.
	fpB := engine.EmbedFingerprint{Model: "b", Dims: 4, MaxInputChars: 8192}
	r2 := engine.NewRegistry(otherEmb{}, fpB, 1, 0, false, log)
	r2.SetNotesStore(NewNotes(c, "xray"))
	if err := r2.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	vecOf := func() []float32 {
		res, err := r2.ResolveByQN(ctx, got.QN)
		if err != nil {
			t.Fatal(err)
		}
		nd, _ := res.Graph.Get(got.QN)
		return nd.Vec
	}
	if v := vecOf(); len(v) != 4 || v[1] != 1 {
		t.Fatalf("the old vector must serve until it is replaced: %v", v)
	}
	before := *n
	r2.EmbedStoredNotes(ctx)
	if v := vecOf(); len(v) != 4 || v[1] != -1 {
		t.Fatalf("the note kept the vector of the previous model: %v", v)
	}
	if n.update != before.update+1 {
		t.Fatalf("one note embedded again must be one update: %+v -> %+v", before, *n)
	}
	var cells mcell.MemoryCellList
	if err := c.List(ctx, &cells); err != nil || len(cells.Items) != 1 || cells.Items[0].Annotations[annVecFP] != fpB.Digest() {
		t.Fatalf("the cell does not carry the new model's fingerprint: %v %+v", err, cells.Items)
	}
	if r2.EmbedStoredNotes(ctx); n.update != before.update+1 {
		t.Fatalf("a second pass wrote again: %+v", *n)
	}

	// The next pod finds the new vectors and embeds nothing.
	r3 := engine.NewRegistry(panicEmb{}, fpB, 1, 0, false, log)
	r3.SetNotesStore(NewNotes(c, "xray"))
	if err := r3.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	r3.EmbedStoredNotes(ctx)
	if _, err := r3.ResolveByQN(ctx, got.QN); err != nil {
		t.Fatal(err)
	}
}

func TestRegistryOnCells_ACellWithoutAFingerprintIsReEmbedded(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	// A cell as an X-Ray without vector fingerprints wrote it.
	rel, res := note("memory/alpha.md", "alpha one")
	d := engine.NotesData{Files: map[string]parser.Result{rel: res}, Cache: map[string][]float32{"alpha one": {9, 1, 2, 3}}}
	if err := NewNotes(c, "xray").Sync(ctx, "mem.den", d); err != nil {
		t.Fatal(err)
	}
	fp := engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}
	r := engine.NewRegistry(stubEmb{}, fp, 1, 0, false, zerologNop())
	r.SetNotesStore(NewNotes(c, "xray"))
	if err := r.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	r.EmbedStoredNotes(ctx)
	got, err := NewNotes(c, "xray").Load(ctx, "mem.den")
	if err != nil || got == nil || got.Fingerprints["alpha one"] != fp.Digest() || got.Cache["alpha one"][0] != float32(len("alpha one")) {
		t.Fatalf("the cell was not embedded again with its fingerprint: %v %+v", err, got)
	}
}

func TestRegistryOnCells_AForgetDuringABackgroundWriteBackStaysForgotten(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	// The background write-back stops at its first read of a cell until release.
	var gate atomic.Bool
	held, release := make(chan struct{}), make(chan struct{})
	gated := interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			if gate.CompareAndSwap(true, false) {
				close(held)
				<-release
			}
			return cl.Get(ctx, key, o, opts...)
		},
	})
	log := zerologNop()
	r1 := engine.NewRegistry(stubEmb{}, engine.EmbedFingerprint{Model: "a", Dims: 4, MaxInputChars: 8192}, 1, 0, false, log)
	r1.SetNotesStore(NewNotes(c, "xray"))
	for key, text := range map[string]string{"p/x": "alpha stays", "p/y": "beta is forgotten"} {
		if _, err := r1.Remember(ctx, "mem.den", engine.Note{Text: text, Key: key}); err != nil {
			t.Fatal(err)
		}
	}

	fpB := engine.EmbedFingerprint{Model: "b", Dims: 4, MaxInputChars: 8192}
	r2 := engine.NewRegistry(otherEmb{}, fpB, 1, 0, false, log)
	r2.SetNotesStore(NewNotes(gated, "xray"))
	if err := r2.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	gate.Store(true)
	pass := make(chan struct{})
	go func() { r2.EmbedStoredNotes(ctx); close(pass) }()
	<-held
	forgot := make(chan error, 1)
	go func() { _, err := r2.ForgetKey(ctx, "mem.den", "p/y"); forgot <- err }()
	select { // the forget may wait for the write-back; give it the chance not to
	case err := <-forgot:
		forgot <- err
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	<-pass
	if err := <-forgot; err != nil {
		t.Fatal(err)
	}

	r3 := engine.NewRegistry(panicEmb{}, fpB, 1, 0, false, log)
	r3.SetNotesStore(NewNotes(c, "xray"))
	if err := r3.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	res, err := r3.ResolveMap(ctx, "mem.den")
	if err != nil {
		t.Fatal(err)
	}
	if nodes := res.Graph.Stats().Nodes; nodes != 1 {
		t.Fatalf("the forgotten note came back: %d notes", nodes)
	}
}

// storedByKey reads the notes map back as a new pod would: key → text.
func storedByKey(t *testing.T, c client.Client, label string) map[string]string {
	t.Helper()
	d, err := NewNotes(c, "xray").Load(context.Background(), label)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	if d == nil {
		return out
	}
	for rel, res := range d.Files {
		out[strings.TrimSuffix(strings.TrimPrefix(rel, "memory/"), ".md")] = noteText(res)
	}
	return out
}

// twoReplicasOnModelB stores notes with model a, then starts two replicas on
// one cluster with model b, so both have every note to embed again.
func twoReplicasOnModelB(t *testing.T, c, c1, c2 client.Client, notes map[string]string) (r1, r2 *engine.Registry) {
	t.Helper()
	ctx := context.Background()
	log := zerologNop()
	r0 := engine.NewRegistry(stubEmb{}, engine.EmbedFingerprint{Model: "a", Dims: 4, MaxInputChars: 8192}, 1, 0, false, log)
	r0.SetNotesStore(NewNotes(c, "xray"))
	for key, text := range notes {
		if _, err := r0.Remember(ctx, "mem.den", engine.Note{Text: text, Key: key}); err != nil {
			t.Fatal(err)
		}
	}
	fpB := engine.EmbedFingerprint{Model: "b", Dims: 4, MaxInputChars: 8192}
	r1 = engine.NewRegistry(otherEmb{}, fpB, 1, 0, false, log)
	r1.SetNotesStore(NewNotes(c1, "xray"))
	r2 = engine.NewRegistry(otherEmb{}, fpB, 1, 0, false, log)
	r2.SetNotesStore(NewNotes(c2, "xray"))
	for _, r := range []*engine.Registry{r1, r2} {
		if err := r.LoadStoredNotes(ctx); err != nil {
			t.Fatal(err)
		}
	}
	return r1, r2
}

func TestRegistryOnCells_AnotherReplicasWriteBackKeepsAForgetAndAnEdit(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	r1, r2 := twoReplicasOnModelB(t, c, c, c, map[string]string{"p/gone": "gone text", "p/edit": "old text"})
	if _, err := r1.ForgetKey(ctx, "mem.den", "p/gone"); err != nil {
		t.Fatal(err)
	}
	if _, err := r1.Remember(ctx, "mem.den", engine.Note{Text: "new text", Key: "p/edit"}); err != nil {
		t.Fatal(err)
	}
	// Replica 2 still holds both notes with their old text, and new vectors.
	r2.EmbedStoredNotes(ctx)
	if got := storedByKey(t, c, "mem.den"); len(got) != 1 || got["p/edit"] != "new text" {
		t.Fatalf("replica 2's write-back undid replica 1's forget or edit: %v", got)
	}
}

func TestRegistryOnCells_AWriteAfterAnUnwrittenReEmbedKeepsAnotherReplicasEdit(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	// Replica 1's cluster calls fail while down is set, so its new vectors
	// stay in its memory, not written.
	var down atomic.Bool
	fail := errors.New("api server unreachable")
	c1 := interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			if down.Load() {
				return fail
			}
			return cl.Get(ctx, key, o, opts...)
		},
		Update: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			if down.Load() {
				return fail
			}
			return cl.Update(ctx, o, opts...)
		},
	})
	r1, r2 := twoReplicasOnModelB(t, c, c1, c, map[string]string{"p/a": "alpha old", "p/b": "beta old"})
	down.Store(true)
	r1.EmbedStoredNotes(ctx) // both notes get new vectors in replica 1's memory only
	down.Store(false)
	if got := storedByKey(t, c, "mem.den"); got["p/a"] != "alpha old" || got["p/b"] != "beta old" {
		t.Fatalf("setup: %v", got)
	}
	if _, err := r2.Remember(ctx, "mem.den", engine.Note{Text: "beta new", Key: "p/b"}); err != nil {
		t.Fatal(err)
	}
	// Replica 1 saves another note: its flush also carries p/b's new vector.
	if _, err := r1.Remember(ctx, "mem.den", engine.Note{Text: "alpha new", Key: "p/a"}); err != nil {
		t.Fatal(err)
	}
	if got := storedByKey(t, c, "mem.den"); got["p/a"] != "alpha new" || got["p/b"] != "beta new" {
		t.Fatalf("replica 1's flush wrote its old copy of p/b over replica 2's edit: %v", got)
	}
}

// One cell may refuse its new vector for good, by an admission policy for one.
// ADR-071: remember and forget do not fail because other notes are pending.
func TestRegistryOnCells_ACellThatRefusesItsVectorHoldsUpNoOtherNote(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	var refuse atomic.Bool
	refused := noteCellName("mem.den", "memory/p/refused.md")
	c1 := interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			if refuse.Load() && o.GetName() == refused {
				return errors.New("denied by an admission policy")
			}
			return cl.Update(ctx, o, opts...)
		},
	})
	notes := map[string]string{"p/refused": "refused text", "p/gone": "gone text", "p/edit": "old text"}
	for i := range 8 { // enough for the order of a map walk not to matter
		notes[fmt.Sprint("p/n", i)] = fmt.Sprint("note text ", i)
	}
	r, _ := twoReplicasOnModelB(t, c, c1, c, notes)
	refuse.Store(true)
	r.EmbedStoredNotes(ctx)
	if left := staleVectors(t, c, "mem.den"); left != 1 {
		t.Errorf("%d cells keep the old model's vector, want only the one that refuses", left)
	}
	if _, err := r.ForgetKey(ctx, "mem.den", "p/gone"); err != nil {
		t.Fatalf("forget: %v", err)
	}
	if _, err := r.Remember(ctx, "mem.den", engine.Note{Text: "new text", Key: "p/edit"}); err != nil {
		t.Fatalf("remember: %v", err)
	}
	if _, err := r.Remember(ctx, "mem.den", engine.Note{Text: "short", Key: "p/short", TTL: time.Hour}); err != nil {
		t.Fatalf("remember: %v", err)
	}
	if n, err := r.SweepMemory(ctx, "mem.den", time.Now().Add(2*time.Hour)); n != 1 || err != nil {
		t.Fatalf("sweep: %d %v", n, err)
	}
	got := storedByKey(t, c, "mem.den")
	if _, back := got["p/short"]; back {
		t.Fatalf("the expired note is still stored: %v", got)
	}
	if _, back := got["p/gone"]; back || got["p/edit"] != "new text" || got["p/refused"] != "refused text" {
		t.Fatalf("stored: %v", got)
	}

	refuse.Store(false)
	r.EmbedStoredNotes(ctx) // the next pass writes what was left
	if left := staleVectors(t, c, "mem.den"); left != 0 {
		t.Fatalf("%d cells still keep the old model's vector", left)
	}
}

// A pass that runs while a remember is being written must not take the map for
// done: that write can still leave vectors for the next pass.
func TestRegistryOnCells_APassDuringARememberStillWritesWhatItLeft(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	var refuse, gate atomic.Bool
	refused, edited := noteCellName("mem.den", "memory/p/refused.md"), noteCellName("mem.den", "memory/p/edit.md")
	held, release := make(chan struct{}), make(chan struct{})
	c1 := interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			if refuse.Load() && o.GetName() == refused {
				return errors.New("denied by an admission policy")
			}
			if o.GetName() == edited && gate.CompareAndSwap(true, false) {
				close(held)
				<-release
			}
			return cl.Update(ctx, o, opts...)
		},
	})
	r, _ := twoReplicasOnModelB(t, c, c1, c, map[string]string{"p/refused": "refused text", "p/edit": "old text"})
	refuse.Store(true)
	r.EmbedStoredNotes(ctx)
	gate.Store(true)
	saved := make(chan error, 1)
	go func() {
		_, err := r.Remember(ctx, "mem.den", engine.Note{Text: "new text", Key: "p/edit"})
		saved <- err
	}()
	<-held
	pass := make(chan struct{})
	go func() { r.EmbedStoredNotes(ctx); close(pass) }()
	select { // the pass may wait for the write; give it the chance not to
	case <-pass:
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	if err := <-saved; err != nil {
		t.Fatal(err)
	}
	<-pass
	refuse.Store(false)
	r.EmbedStoredNotes(ctx)
	if left := staleVectors(t, c, "mem.den"); left != 0 {
		t.Fatalf("%d cells keep the old model's vector after a pass that could write them", left)
	}
}

// A store that takes no vector is not asked for every one of them by a call.
func TestRegistryOnCells_AForgetDoesNotTryEveryVectorOfAStoreThatRefuses(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	var refuse atomic.Bool
	var tried atomic.Int32
	c1 := interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			if refuse.Load() {
				tried.Add(1)
				return errors.New("denied by an admission policy")
			}
			return cl.Update(ctx, o, opts...)
		},
	})
	notes := map[string]string{"p/gone": "gone text"}
	for i := range 20 {
		notes[fmt.Sprint("p/n", i)] = fmt.Sprint("note text ", i)
	}
	r, _ := twoReplicasOnModelB(t, c, c1, c, notes)
	refuse.Store(true)
	r.EmbedStoredNotes(ctx)
	tried.Store(0)
	if _, err := r.ForgetKey(ctx, "mem.den", "p/gone"); err != nil {
		t.Fatalf("forget: %v", err)
	}
	if _, back := storedByKey(t, c, "mem.den")["p/gone"]; back || tried.Load() != 3 {
		t.Fatalf("note still stored: %v, vectors tried: %d", back, tried.Load())
	}
}

// A note changed here that is not stored is still an error of the call.
func TestRegistryOnCells_ANoteThatIsNotStoredIsStillAnError(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	var down atomic.Bool
	c1 := interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			if down.Load() {
				return errors.New("api server unreachable")
			}
			return cl.Update(ctx, o, opts...)
		},
	})
	r, _ := twoReplicasOnModelB(t, c, c1, c, map[string]string{"p/a": "alpha old", "p/b": "beta old"})
	down.Store(true)
	r.EmbedStoredNotes(ctx)
	if _, err := r.Remember(ctx, "mem.den", engine.Note{Text: "alpha new", Key: "p/a"}); err == nil {
		t.Fatal("remember reported a note as stored that is not")
	}
	if got := storedByKey(t, c, "mem.den"); got["p/a"] != "alpha old" {
		t.Fatalf("setup: %v", got)
	}
}

// staleVectors counts the notes stored without a vector of model b.
func staleVectors(t *testing.T, c client.Client, label string) int {
	t.Helper()
	d, err := NewNotes(c, "xray").Load(context.Background(), label)
	if err != nil {
		t.Fatal(err)
	}
	want := engine.EmbedFingerprint{Model: "b", Dims: 4, MaxInputChars: 8192}.Digest()
	n := 0
	for _, res := range d.Files {
		if d.Fingerprints[noteText(res)] != want {
			n++
		}
	}
	return n
}

func TestRegistryOnCells_AFirstNoteThatFailsOnceKeepsTheNotesOfAnother(t *testing.T) {
	c, _ := fakeCluster(t)
	var failed atomic.Bool
	c2 := interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.CreateOption) error {
			if failed.CompareAndSwap(false, true) {
				return errors.New("api server unreachable")
			}
			return cl.Create(ctx, o, opts...)
		},
	})
	r1, r2 := startReplica(t, c), startReplica(t, c2)
	save(t, r1, "p/1")
	save(t, r1, "p/2")
	if _, err := r2.Remember(context.Background(), "mem.t", engine.Note{Text: "note p/3", Key: "p/3"}); err == nil {
		t.Fatal("setup: the first write of replica 2 did not fail")
	}
	save(t, r2, "p/4")
	if got := storedTexts(t, c); !slices.Equal(got, []string{"note p/1", "note p/2", "note p/3", "note p/4"}) {
		t.Fatalf("a failed first write of replica 2 cost the notes of replica 1: %v", got)
	}
}

func TestNotes_ARetryAfterAFailedWriteKeepsAnEditMadeElsewhereMeanwhile(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	relA, resA := note("memory/a.md", "a old")
	relB, resB := note("memory/b.md", "b old")
	d := engine.NotesData{Files: map[string]parser.Result{relA: resA, relB: resB}, Cache: map[string][]float32{}, Fingerprints: map[string]string{}}
	if err := NewNotes(c, "xray").Sync(ctx, "mem.den", d); err != nil {
		t.Fatal(err)
	}
	// Replica 1's second update fails, whichever note it writes first.
	var updates atomic.Int32
	var landed atomic.Value
	c1 := interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			if updates.Add(1) == 2 {
				return errors.New("api server unreachable")
			}
			if err := cl.Update(ctx, o, opts...); err != nil {
				return err
			}
			if landed.Load() == nil {
				landed.Store(o.GetName())
			}
			return nil
		},
	})
	st1, st2 := NewNotes(c1, "xray"), NewNotes(c, "xray")
	for _, st := range []*Notes{st1, st2} {
		if _, err := st.Load(ctx, "mem.den"); err != nil {
			t.Fatal(err)
		}
	}
	_, resA1 := note(relA, "a by 1")
	_, resB1 := note(relB, "b by 1")
	mine := engine.NotesData{Files: map[string]parser.Result{relA: resA1, relB: resB1}, Cache: map[string][]float32{}, Fingerprints: map[string]string{}}
	if err := st1.Sync(ctx, "mem.den", mine); err == nil {
		t.Fatal("setup: the second write did not fail")
	}
	// Replica 2 edits the note replica 1 wrote before it failed.
	first, other := "a", "b"
	theirs := engine.NotesData{Files: map[string]parser.Result{relA: resA, relB: resB}, Cache: map[string][]float32{}, Fingerprints: map[string]string{}}
	if landed.Load() == noteCellName("mem.den", relB) {
		first, other = "b", "a"
		_, theirs.Files[relB] = note(relB, "b by 2")
	} else {
		_, theirs.Files[relA] = note(relA, "a by 2")
	}
	if err := st2.Sync(ctx, "mem.den", theirs); err != nil {
		t.Fatal(err)
	}
	if err := st1.Sync(ctx, "mem.den", mine); err != nil {
		t.Fatal(err)
	}
	if got := storedByKey(t, c, "mem.den"); got[first] != first+" by 2" || got[other] != other+" by 1" {
		t.Fatalf("the retry wrote %s again, over an edit made elsewhere: %v", first, got)
	}
}

func TestNotes_ANewVectorReachesOnlyACellThatHoldsTheSameNote(t *testing.T) {
	ctx := context.Background()
	c, n := fakeCluster(t)
	rel, res := note("memory/alpha.md", "alpha one")
	d := engine.NotesData{
		Files:        map[string]parser.Result{rel: res},
		Cache:        map[string][]float32{"alpha one": {1, 2, 3}},
		Fingerprints: map[string]string{"alpha one": "model-a"},
	}
	if err := NewNotes(c, "xray").Sync(ctx, "mem.den", d); err != nil {
		t.Fatal(err)
	}
	st := NewNotes(c, "xray")
	if _, err := st.Load(ctx, "mem.den"); err != nil {
		t.Fatal(err)
	}
	// Its own new vector, onto a cell that holds the note: written.
	d.Cache["alpha one"], d.Fingerprints["alpha one"] = []float32{4, 5, 6}, "model-b"
	if err := st.Sync(ctx, "mem.den", d); err != nil {
		t.Fatal(err)
	}
	if got, _ := NewNotes(c, "xray").Load(ctx, "mem.den"); got.Fingerprints["alpha one"] != "model-b" || got.Cache["alpha one"][0] != 4 {
		t.Fatalf("a new vector of an unchanged note was not written: %+v", got)
	}
	// The cell is deleted elsewhere: another new vector must not create it.
	if err := NewNotes(c, "xray").Delete(ctx, "mem.den"); err != nil {
		t.Fatal(err)
	}
	before := *n
	d.Cache["alpha one"], d.Fingerprints["alpha one"] = []float32{7, 8, 9}, "model-c"
	if err := st.Sync(ctx, "mem.den", d); err != nil {
		t.Fatal(err)
	}
	if n.create != before.create {
		t.Fatalf("a new vector created a cell another replica deleted: %+v -> %+v", before, *n)
	}
}

func TestRegistryOnCells_AWriteLeavesACellWithoutAFingerprintAsItWas(t *testing.T) {
	ctx := context.Background()
	c, n := fakeCluster(t)
	// A cell as 2.19.3 wrote it: no fingerprint, and its hash of the result and
	// the vector only.
	rel, res := note("memory/alpha.md", "alpha one")
	vec := []float32{9, 1, 2, 3}
	if err := NewNotes(c, "xray").Sync(ctx, "mem.den", engine.NotesData{Files: map[string]parser.Result{rel: res}, Cache: map[string][]float32{"alpha one": vec}}); err != nil {
		t.Fatal(err)
	}
	blob, _ := json.Marshal(res)
	var cell mcell.MemoryCell
	if err := c.Get(ctx, client.ObjectKey{Namespace: "xray", Name: noteCellName("mem.den", rel)}, &cell); err != nil {
		t.Fatal(err)
	}
	cell.Annotations[annHash] = sum(string(blob) + "\x00" + string(encodeVec(vec)))
	if err := c.Update(ctx, &cell); err != nil {
		t.Fatal(err)
	}

	// The new version writes another note before the old one is embedded
	// again: the old cell is left as it is until its note has a new vector.
	r := engine.NewRegistry(stubEmb{}, engine.EmbedFingerprint{Model: "stub", Dims: 4, MaxInputChars: 8192}, 1, 0, false, zerologNop())
	r.SetNotesStore(NewNotes(c, "xray"))
	if err := r.LoadStoredNotes(ctx); err != nil {
		t.Fatal(err)
	}
	before := *n
	if _, err := r.Remember(ctx, "mem.den", engine.Note{Text: "beta new", Key: "p/beta"}); err != nil {
		t.Fatal(err)
	}
	if n.update != before.update || n.create != before.create+1 {
		t.Fatalf("the old cell was rewritten: %+v -> %+v", before, *n)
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

// Two replicas that start on an empty store both find no admin. One makes it and shows
// its token, which works; the other shows none.
func TestAccess_ReplicasThatStartTogetherMakeOneAdmin(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	a, b := access.NewService(NewAccess(c, "xray")), access.NewService(NewAccess(c, "xray"))
	for _, s := range []*access.Service{a, b} {
		if err := s.Load(ctx); err != nil {
			t.Fatal(err)
		}
	}
	first, err := a.EnsureAdmin(ctx, time.Hour)
	if err != nil || first == "" {
		t.Fatal(first, err)
	}
	second, err := b.EnsureAdmin(ctx, time.Hour)
	if err != nil || second != "" {
		t.Errorf("the second replica shows a token too: %v", err)
	}
	if g, ok := b.Authenticate(ctx, first); !ok || !g.Admin {
		t.Error("the token that was shown first does not work")
	}
}
