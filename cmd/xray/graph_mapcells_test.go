package main

import (
	"context"
	"encoding/base64"
	"testing"

	"github.com/rs/zerolog"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

func inlineMapCell(t *testing.T, name, label, text string) *mcell.MemoryCell {
	t.Helper()
	snap := &engine.Snapshot{
		Header: engine.SnapshotHeader{Version: 2, Label: label, Fingerprint: engine.EmbedFingerprint{Model: "hash", Dims: 16, MaxInputChars: 8192}, Summary: label + " map"},
		Body: engine.SnapshotBody{
			Files: map[string]parser.Result{"svc.json": {Nodes: []parser.NodeInfo{{Kind: "service", Name: "frontend", FilePath: "svc.json", Content: text}}}},
			Cache: map[string][]float32{text: make([]float32, 16)},
		},
	}
	b, err := engine.EncodeSnapshot(snap)
	if err != nil {
		t.Fatal(err)
	}
	return &mcell.MemoryCell{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "xray"},
		Spec: mcell.MemoryCellSpec{ID: name, Kind: "mental_map", Subject: label, Title: label, Content: label, Confidence: "1", Status: "active",
			Data: map[string]mcell.DataEntry{"graph": {Bytes: base64.StdEncoding.EncodeToString(b)}}},
	}
}

func TestMapCells_RegisterUpdateAndRemoveMapsFromTheCluster(t *testing.T) {
	ctx := context.Background()
	s := runtime.NewScheme()
	_ = mcell.AddToScheme(s)
	cl := fake.NewClientBuilder().WithScheme(s).Build()
	reg := engine.NewRegistry(hashEmbedder{dims: 16}, engine.EmbedFingerprint{Model: "hash", Dims: 16, MaxInputChars: 8192}, 1, 0, false, zerolog.Nop())
	mc := newMapCells(cl, "xray", reg, "", zerolog.Nop())

	// A notes cell (the store's own) and a non-map cell must not be read as maps.
	_ = cl.Create(ctx, &mcell.MemoryCell{ObjectMeta: metav1.ObjectMeta{Name: "n-1", Namespace: "xray", Labels: map[string]string{"xray.triageagent.dev/store": "notes"}},
		Spec: mcell.MemoryCellSpec{ID: "n-1", Kind: "note", Title: "t", Content: "c", Confidence: "1", Status: "active"}})
	_ = cl.Create(ctx, &mcell.MemoryCell{ObjectMeta: metav1.ObjectMeta{Name: "fact", Namespace: "xray"},
		Spec: mcell.MemoryCellSpec{ID: "fact", Kind: "stable_fact", Title: "t", Content: "c", Confidence: "1", Status: "active"}})
	if n, err := mc.sync(ctx); err != nil || n != 0 || len(reg.Labels()) != 0 {
		t.Fatalf("nothing to register: %d %v %v", n, err, reg.Labels())
	}

	cell := inlineMapCell(t, "map-trial", "trial-triage-services", "frontend calls cart")
	if err := cl.Create(ctx, cell); err != nil {
		t.Fatal(err)
	}
	if n, err := mc.sync(ctx); err != nil || n != 1 {
		t.Fatalf("register: %d %v", n, err)
	}
	if got := reg.Labels(); len(got) != 1 || got[0] != "trial-triage-services" {
		t.Fatalf("labels: %v", got)
	}
	res, err := reg.ResolveMap(ctx, "trial-triage-services")
	if err != nil || res.Graph.Stats().Nodes != 1 {
		t.Fatalf("map not served: %v", err)
	}

	// Unchanged: nothing is re-registered (the registry would re-embed its routing vector).
	hashes := mc.hashes["trial-triage-services"]
	if _, err := mc.sync(ctx); err != nil || mc.hashes["trial-triage-services"] != hashes {
		t.Fatalf("a second sync changed the registration: %v", err)
	}

	// The cell changes: the map is swapped.
	cur := &mcell.MemoryCell{}
	_ = cl.Get(ctx, clientKey("map-trial"), cur)
	cur.Spec = inlineMapCell(t, "map-trial", "trial-triage-services", "frontend calls cart and checkout").Spec
	if err := cl.Update(ctx, cur); err != nil {
		t.Fatal(err)
	}
	if _, err := mc.sync(ctx); err != nil {
		t.Fatal(err)
	}
	if mc.hashes["trial-triage-services"] == hashes {
		t.Fatal("an updated cell was not re-registered")
	}

	// The cell goes: so does the map.
	if err := cl.Delete(ctx, cur); err != nil {
		t.Fatal(err)
	}
	if _, err := mc.sync(ctx); err != nil {
		t.Fatal(err)
	}
	if len(reg.Labels()) != 0 {
		t.Fatalf("a deleted cell left its map: %v", reg.Labels())
	}
}

func clientKey(name string) types.NamespacedName {
	return types.NamespacedName{Namespace: "xray", Name: name}
}

// A map cell that names a tenant's memory is refused once and not pulled again
// while it is unchanged (review of audit T3).
func TestMapCells_ReservedLabelIsRefusedOnce(t *testing.T) {
	ctx := context.Background()
	s := runtime.NewScheme()
	_ = mcell.AddToScheme(s)
	cl := fake.NewClientBuilder().WithScheme(s).Build()
	reg := engine.NewRegistry(hashEmbedder{dims: 16}, engine.EmbedFingerprint{Model: "hash", Dims: 16, MaxInputChars: 8192}, 1, 0, false, zerolog.Nop())
	st, err := engine.OpenSQLiteNotes(t.TempDir() + "/x.db")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	reg.SetNotesStore(st)
	mc := newMapCells(cl, "xray", reg, "", zerolog.Nop())
	if err := cl.Create(ctx, inlineMapCell(t, "squat", "mem.acme", "planted")); err != nil {
		t.Fatal(err)
	}
	_, _ = mc.sync(ctx)
	for _, l := range reg.Labels() {
		if l == "mem.acme" {
			t.Fatal("a map cell registered a tenant's memory label")
		}
	}
	if mc.hashes["mem.acme"] == "" {
		t.Fatal("a refused cell is not remembered, so it is pulled again every pass")
	}
}

// After an update the registry refuses, going back to the old graph loads it again.
func TestMapCells_GoingBackAfterARefusedUpdate(t *testing.T) {
	ctx := context.Background()
	s := runtime.NewScheme()
	_ = mcell.AddToScheme(s)
	good := inlineMapCell(t, "map-trial", "trial", "frontend calls cart")
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(good).Build()
	reg := engine.NewRegistry(hashEmbedder{dims: 16}, engine.EmbedFingerprint{Model: "hash", Dims: 16, MaxInputChars: 8192}, 1, 0, false, zerolog.Nop())
	mc := newMapCells(cl, "xray", reg, "", zerolog.Nop())
	syncWith := func(graph string) {
		t.Helper()
		var cell mcell.MemoryCell
		if err := cl.Get(ctx, types.NamespacedName{Namespace: "xray", Name: "map-trial"}, &cell); err != nil {
			t.Fatal(err)
		}
		cell.Spec.Data["graph"] = mcell.DataEntry{Bytes: graph}
		if err := cl.Update(ctx, &cell); err != nil {
			t.Fatal(err)
		}
		if _, err := mc.sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	v1 := good.Spec.Data["graph"].Bytes
	syncWith(v1)
	syncWith(base64.StdEncoding.EncodeToString([]byte("not a snapshot")))
	syncWith(v1)
	if got := reg.Labels(); len(got) != 1 || got[0] != "trial" {
		t.Fatalf("the old map did not come back: %v", got)
	}
}
