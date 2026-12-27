package cellstore

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	coordv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/kubetest"
	"github.com/triageagent-dev/x-ray/v2/internal/shard"
)

// clusters runs f on the API in memory, and on a real API server when
// KUBEBUILDER_ASSETS names one (`make setup-envtest`).
func clusters(t *testing.T, f func(t *testing.T, c client.WithWatch, mem *kubetest.API)) {
	s := runtime.NewScheme()
	if err := errors.Join(mcell.AddToScheme(s), coordv1.AddToScheme(s), corev1.AddToScheme(s)); err != nil {
		t.Fatal(err)
	}
	t.Run("memory", func(t *testing.T) {
		mem := kubetest.New(s)
		f(t, mem, mem)
	})
	t.Run("apiserver", func(t *testing.T) {
		if os.Getenv("KUBEBUILDER_ASSETS") == "" {
			t.Skip("no KUBEBUILDER_ASSETS")
		}
		env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "..", "charts", "xray", "crds")}, ErrorIfCRDPathMissing: true}
		cfg, err := env.Start()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = env.Stop() })
		c, err := client.NewWithWatch(cfg, client.Options{Scheme: s})
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "xray"}}); err != nil {
			t.Fatal(err)
		}
		f(t, c, nil)
	})
}

func eventually(t *testing.T, within time.Duration, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(within); !ok(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("not within %s: %s", within, what)
		}
	}
}

// texts is what a replica holds of a map, by the notes' files.
func texts(r *engine.Registry, label string) map[string]string {
	out := map[string]string{}
	if !slices.Contains(r.Labels(), label) {
		return out
	}
	res, err := r.ResolveMap(context.Background(), label)
	if err != nil {
		return out
	}
	for _, n := range res.Graph.Nodes() {
		if n.Kind == "Memory" {
			out[n.FilePath] = n.Content
			if n.Vec == nil {
				out[n.FilePath] += " (no vector)"
			}
		}
	}
	return out
}

func same(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// fastFollower follows into a registry whose embedder must not be asked for a note.
func fastFollower(c client.WithWatch, reg *engine.Registry) *Follower {
	f := newFollower(c, "xray", reg, zerologNop())
	f.retry = 50 * time.Millisecond
	return f
}

func reader() *engine.Registry {
	return engine.NewRegistry(panicEmb{}, modelA, 1, 0, false, zerologNop())
}

// A follower has every note, edit and removal of its shard, with the vectors of the
// writer, through watches that end and a version that is too old to go on from. It
// has nothing of another shard, and writes nothing.
func TestFollower_HoldsItsShardAsTheStoreHasIt(t *testing.T) {
	clusters(t, func(t *testing.T, c client.WithWatch, mem *kubetest.API) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		w := replica(t, c, stubEmb{}, modelA)
		put := func(label, key, text string) {
			t.Helper()
			if _, err := w.Remember(ctx, label, engine.Note{Text: text, Key: key}); err != nil {
				t.Fatal(err)
			}
		}
		other := ""
		for i := 0; other == ""; i++ {
			if l := fmt.Sprint("mem.t", i); ShardOf(l) != ShardOf(sharedMap) {
				other = l
			}
		}
		for i := range 5 {
			put(sharedMap, fmt.Sprint("p/n", i), fmt.Sprint("text ", i))
		}
		put(other, "p/x", "of another shard")

		reg := reader()
		reg.SetNotesStore(NewNotes(c, "xray"))
		f := fastFollower(c, reg)
		loaded, done := make(chan struct{}), make(chan struct{})
		run, stop := context.WithCancel(ctx)
		go func() { defer close(done); f.Follow(run, ShardOf(sharedMap), func() { close(loaded) }) }()
		<-loaded
		agree := func() bool { return same(texts(w, sharedMap), texts(reg, sharedMap)) }
		if !agree() {
			t.Fatalf("after loading: %v, want %v", texts(reg, sharedMap), texts(w, sharedMap))
		}
		put(sharedMap, "p/n1", "text 1, edited")
		put(sharedMap, "p/new", "a new one")
		forget(t, w, "p/n2")
		eventually(t, 5*time.Second, "changes are followed", agree)
		if mem != nil {
			mem.DropWatches(false)
			put(sharedMap, "p/n3", "changed while no watch was open")
			eventually(t, 5*time.Second, "it goes on after a watch ended", agree)
			mem.DropWatches(true)
			forget(t, w, "p/n3")
			put(sharedMap, "p/n4", "changed while the version was forgotten")
			mem.DropWatches(true)
			eventually(t, 5*time.Second, "it lists again when its version is too old", agree)
		}
		if slices.Contains(reg.Labels(), other) {
			t.Fatal("it holds a map of another shard")
		}
		if _, err := reg.Remember(ctx, sharedMap, engine.Note{Text: "x", Key: "p/y"}); !errors.Is(err, engine.ErrFollowed) {
			t.Fatalf("a follower took a note: %v", err)
		}
		if _, err := reg.ForgetKey(ctx, sharedMap, "p/n0"); !errors.Is(err, engine.ErrFollowed) {
			t.Fatalf("a follower forgot a note: %v", err)
		}
		// How far it is: a version the shard has reached, and one it has not.
		put(sharedMap, "p/last", "last")
		var last string
		for _, cell := range noteCells(t, c) {
			if cell.Annotations[annMap] == sharedMap && cell.Annotations[annRel] != "" && cell.Spec.Content == "last" {
				last = cell.ResourceVersion
			}
		}
		eventually(t, 5*time.Second, "Has follows the versions", func() bool { return last != "" && f.Has(ShardOf(sharedMap), last) })
		if f.Has(ShardOf(sharedMap), last+"0") || f.Has(ShardOf(other), "1") {
			t.Fatal("it claims a version it cannot have")
		}
		stop()
		<-done
		if slices.Contains(reg.Labels(), sharedMap) {
			t.Fatal("the shard was given up, and its notes are still held")
		}
	})
}

// A map whose notes are all forgotten is gone for a follower as well, and one that
// is new appears.
func TestFollower_MapsComeAndGo(t *testing.T) {
	clusters(t, func(t *testing.T, c client.WithWatch, _ *kubetest.API) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		w, reg := replica(t, c, stubEmb{}, modelA), reader()
		loaded := make(chan struct{})
		go fastFollower(c, reg).Follow(ctx, ShardOf(sharedMap), func() { close(loaded) })
		<-loaded
		remember(t, w, "p/a", "one")
		eventually(t, 5*time.Second, "a new map appears", func() bool { return len(texts(reg, sharedMap)) == 1 })
		forget(t, w, "p/a")
		eventually(t, 5*time.Second, "an empty map goes", func() bool { return !slices.Contains(reg.Labels(), sharedMap) })
		if n, err := NewNotes(c, "xray").SweepMarks(ctx, time.Now().Add(time.Hour)); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		remember(t, w, "p/a", "two")
		eventually(t, 5*time.Second, "it comes back", func() bool { return texts(reg, sharedMap) != nil && len(texts(reg, sharedMap)) == 1 })
	})
}

// An expired note is not served by a follower, although only the writer removes it.
func TestFollower_HidesAnExpiredNoteAndWritesNothing(t *testing.T) {
	s := runtime.NewScheme()
	_ = mcell.AddToScheme(s)
	c := kubetest.New(s)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, reg := replica(t, c, stubEmb{}, modelA), reader()
	if _, err := w.Remember(ctx, sharedMap, engine.Note{Text: "short", Key: "p/short", TTL: 300 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	remember(t, w, "p/long", "long")
	loaded := make(chan struct{})
	go fastFollower(c, reg).Follow(ctx, ShardOf(sharedMap), func() { close(loaded) })
	<-loaded
	before := noteCells(t, c)
	time.Sleep(350 * time.Millisecond)
	if got := texts(reg, sharedMap); len(got) != 1 {
		t.Fatalf("%v", got)
	}
	after := noteCells(t, c)
	for i := range before {
		if before[i].ResourceVersion != after[i].ResourceVersion {
			t.Fatal("the follower wrote to the store")
		}
	}
}

type pod struct {
	reg  *engine.Registry
	rep  *shard.Replica
	stop context.CancelFunc
	done chan struct{}
}

// Three replicas hold every tenant together, each only its part, and follow what
// is written meanwhile. One more takes its share; one that stops is replaced.
func TestReplicas_EachHoldsOnlyItsShards(t *testing.T) {
	clusters(t, func(t *testing.T, c client.WithWatch, mem *kubetest.API) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		st := shard.ForTest(c, "xray")
		w := replica(t, c, stubEmb{}, modelA)
		var tenants []string
		for i := range 40 {
			tenants = append(tenants, fmt.Sprint("mem.tenant", i))
		}
		rnd := rand.New(rand.NewSource(1))
		write := func(n int) {
			t.Helper()
			for i := range n {
				if _, err := w.Remember(ctx, tenants[rnd.Intn(len(tenants))], engine.Note{Text: fmt.Sprint("note ", i, rnd.Int()), Key: fmt.Sprint("p/", rnd.Intn(4))}); err != nil {
					t.Fatal(err)
				}
			}
		}
		write(120)

		var wg sync.WaitGroup
		defer wg.Wait()
		defer cancel()
		net := &testNet{pods: map[string]*shard.Replica{}}
		start := func(name string) *pod {
			p := &pod{reg: reader(), done: make(chan struct{})}
			f := fastFollower(c, p.reg)
			p.rep = &shard.Replica{Store: st, Pod: name, Shards: f, Peers: net, Logger: zerologNop()}
			net.add(name, p.rep)
			run, stop := context.WithCancel(ctx)
			p.stop = stop
			wg.Add(1)
			go func() { defer wg.Done(); defer close(p.done); p.rep.Run(run) }()
			return p
		}
		pods := []*pod{start("a"), start("b"), start("c")}
		leader := &shard.Leader{Store: st, Readers: 1, MaxMoves: 8}
		wg.Add(1)
		go func() { defer wg.Done(); leader.Run(ctx, func() bool { return true }, zerologNop()) }()

		// Every shard has one primary and one reader that hold it, everybody holds what
		// the store has of its own shards, and nothing else.
		right := func() string {
			for s := range shard.Count {
				primaries, holders := 0, 0
				for _, p := range pods {
					if p.rep.Serves(s) {
						holders++
					}
					if p.rep.Writes(s) {
						primaries++
					}
				}
				if primaries != 1 || holders != 2 {
					return fmt.Sprintf("shard %d has %d primaries and %d holders", s, primaries, holders)
				}
			}
			for i, p := range pods {
				n := 0
				for _, label := range tenants {
					holds := p.rep.Holds(ShardOf(label))
					got := texts(p.reg, label)
					if !holds && len(got) > 0 {
						return fmt.Sprintf("replica %d has notes of %s, which is not its", i, label)
					}
					if want := texts(w, label); holds && !same(got, want) {
						return fmt.Sprintf("replica %d, %s: %v, want %v", i, label, got, want)
					}
				}
				for s := range shard.Count {
					if p.rep.Holds(s) {
						n++
					}
				}
				if want := 2 * shard.Count / len(pods); n < want-3 || n > want+3 {
					return fmt.Sprintf("replica %d of %d holds %d shards, want about %d", i, len(pods), n, want)
				}
			}
			return ""
		}
		settle := func(what string, within time.Duration) {
			t.Helper()
			last, end := "", time.Now().Add(within)
			for last = right(); last != ""; last = right() {
				if time.Now().After(end) {
					t.Fatalf("%s: %s", what, last)
				}
				if mem != nil && rnd.Intn(10) == 0 {
					mem.DropWatches(rnd.Intn(2) == 0)
				}
				time.Sleep(100 * time.Millisecond)
			}
			t.Logf("%s after %s", what, (within - time.Until(end)).Round(100*time.Millisecond))
		}
		settle("three replicas hold everything", 90*time.Second) // the first may take all of them before the others are there
		write(60)
		settle("changes are followed", 10*time.Second)
		pods = append(pods, start("d"))
		write(20)
		settle("a fourth replica has its share", 90*time.Second)
		pods[0].stop()
		<-pods[0].done
		if len(pods[0].reg.Labels()) != 0 {
			t.Fatal("a stopped replica still holds notes")
		}
		pods = pods[1:]
		write(20)
		settle("a stopped replica is replaced", 90*time.Second)
	})
}
