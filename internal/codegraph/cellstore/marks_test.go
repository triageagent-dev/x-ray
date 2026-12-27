package cellstore

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
)

func noteCells(t *testing.T, c client.Client) []mcell.MemoryCell {
	t.Helper()
	var l mcell.MemoryCellList
	if err := c.List(context.Background(), &l, client.MatchingLabels{labelKind: "notes"}); err != nil {
		t.Fatal(err)
	}
	return l.Items
}

// The create of a paused replica arrives after the note was saved by another one
// and forgotten there. It must not bring the note back.
func TestForget_ADelayedCreateDoesNotBringTheNoteBack(t *testing.T) {
	ctx := context.Background()
	var late *mcell.MemoryCell
	c := interceptor.NewClient(plainCluster(t).(client.WithWatch), interceptor.Funcs{Create: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.CreateOption) error {
		if m, ok := o.(*mcell.MemoryCell); ok && late == nil {
			late = m.DeepCopy()
		}
		return cl.Create(ctx, o, opts...)
	}})
	r := replica(t, c, stubEmb{}, modelA)
	remember(t, r, "p/secret", "the secret text")
	forget(t, r, "p/secret")
	if late == nil {
		t.Fatal("no create seen")
	}
	late.ResourceVersion = ""
	if err := c.Create(ctx, late); !apierrors.IsAlreadyExists(err) {
		t.Fatalf("the delayed create landed: %v", err)
	}
	if labels, err := NewNotes(c, "xray").Labels(ctx); err != nil || len(labels) != 0 {
		t.Fatalf("a map of nothing but marks is listed: %v %v", labels, err)
	}
	for _, cell := range noteCells(t, c) {
		if b, _ := json.Marshal(cell); strings.Contains(string(b), "secret") {
			t.Fatalf("the mark still holds something of the note: %s", b)
		}
	}
}

func TestForget_ANoteCanBeSavedAgainUnderItsName(t *testing.T) {
	c := plainCluster(t)
	r := replica(t, c, stubEmb{}, modelA)
	remember(t, r, "p/a", "one")
	forget(t, r, "p/a")
	remember(t, r, "p/a", "two")
	cells := noteCells(t, c)
	if len(cells) != 1 || forgotten(&cells[0]) || cells[0].Labels[labelForgotten] != "" {
		t.Fatalf("%+v", cells)
	}
	st := NewNotes(c, "xray")
	if n, err := st.SweepMarks(context.Background(), time.Now().Add(time.Hour)); err != nil || n != 0 {
		t.Fatalf("a live note was swept: %d %v", n, err)
	}
	if d, err := st.Load(context.Background(), sharedMap); err != nil || d == nil || len(d.Files) != 1 {
		t.Fatalf("%v %v", d, err)
	}
}

func TestSweepMarks_RemovesAMarkOnlyAfterItsTime(t *testing.T) {
	ctx := context.Background()
	c := plainCluster(t)
	r := replica(t, c, stubEmb{}, modelA)
	remember(t, r, "p/a", "one")
	remember(t, r, "p/b", "two")
	forget(t, r, "p/a")
	st := NewNotes(c, "xray")
	if n, err := st.SweepMarks(ctx, time.Now().Add(markFor-time.Minute)); err != nil || n != 0 {
		t.Fatalf("swept too early: %d %v", n, err)
	}
	if n, err := st.SweepMarks(ctx, time.Now().Add(markFor+time.Minute)); err != nil || n != 1 {
		t.Fatalf("%d %v", n, err)
	}
	if cells := noteCells(t, c); len(cells) != 1 {
		t.Fatalf("%d cells left, want the live note", len(cells))
	}
}

func TestLabelShards_GivesOlderNotesTheirShard(t *testing.T) {
	ctx := context.Background()
	c := plainCluster(t)
	remember(t, replica(t, c, stubEmb{}, modelA), "p/a", "one")
	want := strconv.Itoa(ShardOf(sharedMap))
	cell := noteCells(t, c)[0]
	if cell.Labels[LabelShard] != want {
		t.Fatalf("a new note has shard %q, want %s", cell.Labels[LabelShard], want)
	}
	delete(cell.Labels, LabelShard)
	if err := c.Update(ctx, &cell); err != nil {
		t.Fatal(err)
	}
	st := NewNotes(c, "xray")
	for i, n := range []int{1, 0} {
		if got, err := st.LabelShards(ctx); err != nil || got != n {
			t.Fatalf("pass %d: %d %v", i, got, err)
		}
	}
	if got := noteCells(t, c)[0].Labels[LabelShard]; got != want {
		t.Fatalf("shard %q, want %s", got, want)
	}
}

// A tenant's memory and its maps are in one shard, whatever the case of the label.
func TestShardOf_IsTheTenants(t *testing.T) {
	if a, b, c := ShardOf("mem.acme"), ShardOf("map.acme/docs"), ShardOf("MEM.Acme"); a != b || a != c {
		t.Fatal(a, b, c)
	}
}
