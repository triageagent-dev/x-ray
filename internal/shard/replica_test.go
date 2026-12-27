package shard

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	coordv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/runtime"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/kubetest"
)

// A replica whose lease is ended drops every shard, comes back under a new id and
// gets shards again. Meanwhile no shard has two primaries, and no replica holds a
// shard twice.
func TestReplica_StartsOverWhenItsLeaseIsEnded(t *testing.T) {
	t.Parallel()
	s := runtime.NewScheme()
	must(t, errors.Join(mcell.AddToScheme(s), coordv1.AddToScheme(s)))
	st := ForTest(kubetest.New(s), ns)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	var mu sync.Mutex
	following := map[string]map[int]bool{"a": {}, "b": {}}
	start := func(pod string) *Replica {
		r := &Replica{Store: st, Pod: pod, Logger: zerolog.Nop(), Follow: func(ctx context.Context, s int, loaded func()) {
			mu.Lock()
			if following[pod][s] {
				t.Errorf("%s follows shard %d twice", pod, s)
			}
			following[pod][s] = true
			mu.Unlock()
			loaded()
			<-ctx.Done()
			time.Sleep(5 * time.Millisecond) // it takes a moment to drop it
			mu.Lock()
			delete(following[pod], s)
			mu.Unlock()
		}}
		wg.Add(1)
		go func() { defer wg.Done(); r.Run(ctx) }()
		return r
	}
	reps := []*Replica{start("a"), start("b")}
	l := &Leader{Store: st, Readers: 1, MaxMoves: 8}
	wg.Add(1)
	go func() { defer wg.Done(); l.Run(ctx, func() bool { return true }, zerolog.Nop()) }()

	whole := func() bool {
		all := true
		for s := range Count {
			_, p0 := reps[0].Holds(s)
			_, p1 := reps[1].Holds(s)
			if p0 && p1 {
				t.Fatalf("shard %d has two primaries", s)
			}
			h0, _ := reps[0].Holds(s)
			h1, _ := reps[1].Holds(s)
			all = all && h0 && h1 && (p0 || p1)
		}
		return all
	}
	wait := func(what string, within time.Duration, ok func() bool) {
		t.Helper()
		for end := time.Now().Add(within); !ok(); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("not within %s: %s", within, what)
			}
		}
	}
	wait("both hold every shard", 15*time.Second, whole)
	was := reps[0].ID()
	l.Report(was)
	wait("a new id", 10*time.Second, func() bool { whole(); return reps[0].ID() != was })
	wait("both hold every shard again", WaitFor+20*time.Second, whole)
}
