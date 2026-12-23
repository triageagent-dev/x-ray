package cellstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

// plainCluster is fakeCluster without its counts, which are not for calls at once.
func plainCluster(t *testing.T) client.Client {
	t.Helper()
	s := runtime.NewScheme()
	if err := mcell.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(s).Build()
}

func startReplica(t *testing.T, c client.Client) *engine.Registry {
	t.Helper()
	r := engine.NewRegistry(stubEmb{}, engine.EmbedFingerprint{Model: "stub", Dims: 4}, 1, 0, false, zerologNop())
	r.SetNotesStore(NewNotes(c, "xray"))
	if err := r.LoadStoredNotes(context.Background()); err != nil {
		t.Fatal(err)
	}
	return r
}

func save(t *testing.T, r *engine.Registry, key string) {
	t.Helper()
	if _, err := r.Remember(context.Background(), "mem.t", engine.Note{Text: "note " + key, Key: key}); err != nil {
		t.Errorf("remember %s: %v", key, err)
	}
}

func storedTexts(t *testing.T, c client.Client) []string {
	t.Helper()
	d, err := NewNotes(c, "xray").Load(context.Background(), "mem.t")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	if d != nil {
		for _, res := range d.Files {
			out = append(out, noteText(res))
		}
	}
	slices.Sort(out)
	return out
}

// Two replicas start before the map exists. The first note saved through the
// second one leaves the notes of the first where they are, and so do later ones.
func TestRegistryOnCells_AReplicasFirstNoteKeepsTheNotesOfAnother(t *testing.T) {
	c, _ := fakeCluster(t)
	r1, r2 := startReplica(t, c), startReplica(t, c)
	save(t, r1, "p/1")
	save(t, r1, "p/2")
	save(t, r2, "p/3")
	want := []string{"note p/1", "note p/2", "note p/3"}
	if got := storedTexts(t, c); !slices.Equal(got, want) {
		t.Fatalf("stored %q, want %q", got, want)
	}
	save(t, r1, "p/4")
	save(t, r2, "p/5")
	if _, err := r2.ForgetKey(context.Background(), "mem.t", "p/3"); err != nil {
		t.Fatal(err)
	}
	want = []string{"note p/1", "note p/2", "note p/4", "note p/5"}
	if got := storedTexts(t, c); !slices.Equal(got, want) {
		t.Fatalf("stored %q, want %q", got, want)
	}
}

// First notes saved at once through both replicas are all kept.
func TestRegistryOnCells_FirstNotesAtOnceAreAllKept(t *testing.T) {
	for range 10 {
		c := plainCluster(t)
		reps := []*engine.Registry{startReplica(t, c), startReplica(t, c)}
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() { save(t, reps[i%2], fmt.Sprint("p/", i)) })
		}
		wg.Wait()
		if got := storedTexts(t, c); len(got) != 8 {
			t.Fatalf("%d of 8 saved notes are stored: %q", len(got), got)
		}
	}
}

// Sync removes only what this process has read or written.
func TestNotes_SyncOfAMapNeverReadRemovesNothing(t *testing.T) {
	ctx := context.Background()
	c, _ := fakeCluster(t)
	for _, key := range []string{"a", "b"} {
		rel, res := note("memory/"+key+".md", "text "+key)
		if err := NewNotes(c, "xray").Sync(ctx, "mem.t", engine.NotesData{Files: map[string]parser.Result{rel: res}}); err != nil {
			t.Fatal(err)
		}
	}
	if got := storedTexts(t, c); len(got) != 2 {
		t.Fatalf("stored %q, want both", got)
	}
}

// The first write of a map lands and its answer is lost. The note is then
// forgotten: it goes from the store too, and does not come back on a restart.
func TestRegistryOnCells_ANoteWhoseWriteReportedAnErrorCanBeForgotten(t *testing.T) {
	ctx := context.Background()
	lost := true
	c := interceptor.NewClient(plainCluster(t).(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.CreateOption) error {
			if err := cl.Create(ctx, o, opts...); err != nil || !lost {
				return err
			}
			lost = false
			return errors.New("the answer was lost")
		},
	})
	r := startReplica(t, c)
	if _, err := r.Remember(ctx, "mem.t", engine.Note{Text: "note p/1", Key: "p/1"}); err == nil {
		t.Fatal("the error must reach the caller")
	}
	if got := storedTexts(t, c); len(got) != 1 {
		t.Fatalf("stored %q, want the note whose write landed", got)
	}
	if _, err := r.ForgetKey(ctx, "mem.t", "p/1"); err != nil {
		t.Fatal(err)
	}
	if got := storedTexts(t, c); len(got) != 0 {
		t.Fatalf("a forgotten note is still stored: %q", got)
	}
}
