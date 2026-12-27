package cellstore

import (
	"bytes"
	"context"
	"errors"
	"math/rand"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
)

var _ engine.MapStore = (*Notes)(nil)

func cellNames(t *testing.T, c client.Client) (out []string) {
	t.Helper()
	var l mcell.MemoryCellList
	if err := c.List(context.Background(), &l); err != nil {
		t.Fatal(err)
	}
	for _, x := range l.Items {
		if x.Spec.Scope != "private" {
			t.Errorf("cell %s has scope %q", x.Name, x.Spec.Scope)
		}
		out = append(out, x.Name)
	}
	return out
}

func TestTenantMapsOnCells_AMapLargerThanACell(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	n := NewNotes(c, "xray")
	big := make([]byte, 2*mapPartBytes+17)
	rand.New(rand.NewSource(1)).Read(big)
	small := []byte("second version")
	for _, want := range [][]byte{big, small, big} {
		if err := n.PutMap(ctx, "map.acme/docs", want); err != nil {
			t.Fatal(err)
		}
		got, err := NewNotes(c, "xray").LoadMap(ctx, "map.acme/docs")
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("read back %d of %d bytes: %v", len(got), len(want), err)
		}
	}
	if err := n.PutMap(ctx, "map.other/docs", small); err != nil {
		t.Fatal(err)
	}
	if got := cellNames(t, c); len(got) != 4+2 {
		t.Fatalf("an older version's parts were left: %v", got)
	}
	ms, err := n.Maps(ctx)
	if err != nil || len(ms) != 2 {
		t.Fatalf("%v %v", ms, err)
	}
	// The maps are no notes: neither store reads the other's cells.
	if ls, _ := n.Labels(ctx); len(ls) != 0 {
		t.Fatalf("maps listed as notes: %v", ls)
	}
	if err := n.DeleteMap(ctx, "map.acme/docs"); err != nil {
		t.Fatal(err)
	}
	if got := cellNames(t, c); len(got) != 2 {
		t.Fatalf("left after the deletion: %v", got)
	}
	if err := n.PutMap(ctx, "map.acme/docs", make([]byte, maxCellMap+1)); err == nil {
		t.Fatal("a map over the limit was written")
	}
}

func TestTenantMapsOnCells_AFailedWriteLeavesTheOldVersion(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	down := ""
	n := NewNotes(interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.CreateOption) error {
			if down == "part" && strings.HasSuffix(o.GetName(), "-1") {
				return errors.New("etcd is full")
			}
			return cl.Create(ctx, o, opts...)
		},
		Update: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			if down == "head" {
				return errors.New("api server unreachable")
			}
			return cl.Update(ctx, o, opts...)
		},
	}), "xray")
	old := []byte("old version")
	if err := n.PutMap(ctx, "map.acme/docs", old); err != nil {
		t.Fatal(err)
	}
	before := len(cellNames(t, c))
	for _, down = range []string{"part", "head"} {
		if err := n.PutMap(ctx, "map.acme/docs", make([]byte, mapPartBytes+1)); err == nil {
			t.Fatalf("%s: the write was meant to fail", down)
		}
		if got, err := n.LoadMap(ctx, "map.acme/docs"); err != nil || !bytes.Equal(got, old) {
			t.Fatalf("%s: the old version is damaged: %q %v", down, got, err)
		}
		if after := len(cellNames(t, c)); after != before {
			t.Fatalf("%s: %d cells before, %d after", down, before, after)
		}
	}
}
