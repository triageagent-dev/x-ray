package cellstore

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/index"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

// Two replicas on one set of cells, as while a pod is replaced: what one of
// them writes meets a write of the other.

const sharedMap = "mem.den"

var (
	modelA = engine.EmbedFingerprint{Model: "a", Dims: 4, MaxInputChars: 8192}
	modelB = engine.EmbedFingerprint{Model: "b", Dims: 4, MaxInputChars: 8192}
)

// replica is a pod started on the cells of c.
func replica(t *testing.T, c client.Client, emb index.Embedder, fp engine.EmbedFingerprint) *engine.Registry {
	t.Helper()
	r := engine.NewRegistry(emb, fp, 1, 0, false, zerologNop())
	r.SetNotesStore(NewNotes(c, "xray"))
	if err := r.LoadStoredNotes(context.Background()); err != nil {
		t.Fatal(err)
	}
	return r
}

func remember(t *testing.T, r *engine.Registry, key, text string) {
	t.Helper()
	if _, err := r.Remember(context.Background(), sharedMap, engine.Note{Text: text, Key: key}); err != nil {
		t.Fatal(err)
	}
}

func forget(t *testing.T, r *engine.Registry, key string) {
	t.Helper()
	if _, err := r.ForgetKey(context.Background(), sharedMap, key); err != nil {
		t.Fatal(err)
	}
}

// stored is what the next pod would read: the text of each note by its key,
// and the fingerprint of its vector.
func stored(t *testing.T, c client.Client) (texts, fps map[string]string) {
	t.Helper()
	d, err := NewNotes(c, "xray").Load(context.Background(), sharedMap)
	if err != nil || d == nil {
		t.Fatalf("load: %v %+v", err, d)
	}
	texts, fps = map[string]string{}, map[string]string{}
	for rel, res := range d.Files {
		key := rel[len("memory/") : len(rel)-len(".md")]
		texts[key], fps[key] = res.Nodes[0].Body, d.Fingerprints[res.Nodes[0].Content]
	}
	return texts, fps
}

func noteKey(key string) client.ObjectKey {
	return client.ObjectKey{Namespace: "xray", Name: noteCellName(sharedMap, "memory/"+key+".md")}
}

// afterGet runs f once, right after the first read of the cell of key.
func afterGet(c client.Client, key string, f func()) client.Client {
	return interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, k client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			err := cl.Get(ctx, k, o, opts...)
			if g := f; g != nil && k == noteKey(key) {
				f = nil
				g()
			}
			return err
		},
	})
}

func TestRegistryOnCells_AChangeBetweenTheReadAndTheWriteOfAVectorStands(t *testing.T) {
	for name, tc := range map[string]struct {
		change           func(*testing.T, client.Client, *engine.Registry)
		wantText, wantFP string
	}{
		"edit": {func(t *testing.T, _ client.Client, r *engine.Registry) {
			remember(t, r, "p/x", "after the edit")
		}, "after the edit", modelA.Digest()},
		"forget": {func(t *testing.T, _ client.Client, r *engine.Registry) {
			forget(t, r, "p/x")
		}, "", ""},
		"another field of the cell": {func(t *testing.T, c client.Client, _ *engine.Registry) {
			var cell mcell.MemoryCell
			if err := c.Get(context.Background(), noteKey("p/x"), &cell); err != nil {
				t.Fatal(err)
			}
			cell.Labels["example.com/team"] = "a"
			if err := c.Update(context.Background(), &cell); err != nil {
				t.Fatal(err)
			}
		}, "before the edit", modelB.Digest()},
	} {
		t.Run(name, func(t *testing.T) {
			c, _ := fakeCluster(t)
			r1 := replica(t, c, stubEmb{}, modelA)
			remember(t, r1, "p/x", "before the edit")
			remember(t, r1, "p/y", "left alone")
			r2 := replica(t, afterGet(c, "p/x", func() { tc.change(t, c, r1) }), otherEmb{}, modelB)
			r2.EmbedStoredNotes(context.Background())
			texts, fps := stored(t, c)
			if texts["p/x"] != tc.wantText || fps["p/x"] != tc.wantFP {
				t.Errorf("stored %q with the vector of %q, want %q, %q", texts["p/x"], fps["p/x"], tc.wantText, tc.wantFP)
			}
			if fps["p/y"] != modelB.Digest() {
				t.Errorf("the other note did not get its new vector")
			}
		})
	}
}

func TestRegistryOnCells_ARememberThatMeetsAVectorWriteIsStored(t *testing.T) {
	c, _ := fakeCluster(t)
	remember(t, replica(t, c, stubEmb{}, modelA), "p/x", "before the edit")
	r2 := replica(t, c, otherEmb{}, modelB)
	r1 := replica(t, afterGet(c, "p/x", func() { r2.EmbedStoredNotes(context.Background()) }), stubEmb{}, modelA)
	remember(t, r1, "p/x", "after the edit")
	if texts, _ := stored(t, c); texts["p/x"] != "after the edit" {
		t.Errorf("stored %q", texts["p/x"])
	}
}

// Both replicas find no cell for the note, and the other one creates it first.
func TestRegistryOnCells_ANoteTwoReplicasCreateAtOnceIsStored(t *testing.T) {
	c, _ := fakeCluster(t)
	r2 := replica(t, c, stubEmb{}, modelA)
	r1 := replica(t, afterGet(c, "p/x", func() { remember(t, r2, "p/x", "by the other") }), stubEmb{}, modelA)
	remember(t, r1, "p/x", "by this one")
	if texts, _ := stored(t, c); len(texts) != 1 || texts["p/x"] != "by this one" {
		t.Errorf("stored %v", texts)
	}
}

// A replica of a version without fingerprints writes back every cell whose
// hash is not that of the note and the vector, over what others changed since.
func TestNotes_AnOlderVersionFindsACellWithAFingerprintUnchanged(t *testing.T) {
	c, _ := fakeCluster(t)
	remember(t, replica(t, c, stubEmb{}, modelA), "p/x", "left alone")
	check := func(when string) {
		t.Helper()
		var cell mcell.MemoryCell
		if err := c.Get(context.Background(), noteKey("p/x"), &cell); err != nil {
			t.Fatal(err)
		}
		var data [2][]byte
		for i, k := range []string{"result", "vec"} {
			b, err := base64.StdEncoding.DecodeString(cell.Spec.Data[k].Bytes)
			if err != nil {
				t.Fatal(err)
			}
			data[i] = b
		}
		if want := sum(string(data[0]) + "\x00" + string(data[1])); cell.Annotations[annVecFP] == "" || cell.Annotations[annHash] != want {
			t.Errorf("%s: an older version would write the cell back: %+v", when, cell.Annotations)
		}
	}
	check("after a remember")
	replica(t, c, otherEmb{}, modelB).EmbedStoredNotes(context.Background())
	check("after a re-embed")
}

// 2.22.0 and 2.22.1 hashed the fingerprint too. Their cells are up to date: a
// write of another note does not update them.
func TestNotes_ACellOf2_22IsNotWrittenAgain(t *testing.T) {
	ctx := context.Background()
	c, n := fakeCluster(t)
	rel, res := note("memory/p/x.md", "left alone")
	vec := []float32{1, 2, 3, 4}
	d := engine.NotesData{Files: map[string]parser.Result{rel: res}, Cache: map[string][]float32{"left alone": vec}, Fingerprints: map[string]string{"left alone": "a"}}
	if err := NewNotes(c, "xray").Sync(ctx, sharedMap, d); err != nil {
		t.Fatal(err)
	}
	var cell mcell.MemoryCell
	if err := c.Get(ctx, noteKey("p/x"), &cell); err != nil {
		t.Fatal(err)
	}
	blob, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	cell.Annotations[annHash] = sum(string(blob) + "\x00" + string(encodeVec(vec)) + "\x00a")
	if err := c.Update(ctx, &cell); err != nil {
		t.Fatal(err)
	}

	st := NewNotes(c, "xray")
	got, err := st.Load(ctx, sharedMap)
	if err != nil {
		t.Fatal(err)
	}
	before := *n
	if err := st.Sync(ctx, sharedMap, *got); err != nil {
		t.Fatal(err)
	}
	if *n != before {
		t.Errorf("an unchanged cell was written: %+v -> %+v", before, *n)
	}
	// The same vector under another fingerprint is still a change.
	got.Fingerprints["left alone"] = "b"
	if err := st.Sync(ctx, sharedMap, *got); err != nil {
		t.Fatal(err)
	}
	if _, fps := stored(t, c); fps["p/x"] != "b" {
		t.Errorf("the new fingerprint was not written: %q", fps["p/x"])
	}
}
