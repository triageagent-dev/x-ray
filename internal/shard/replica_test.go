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

type followFunc func(ctx context.Context, s int, loaded func())

func (f followFunc) Follow(ctx context.Context, s int, loaded func()) { f(ctx, s, loaded) }
func (followFunc) Has(int, string) bool                               { return true }

// network connects the replicas of a test.
type network struct {
	mu   sync.Mutex
	pods map[string]*Replica
}

func (n *network) add(pod string, r *Replica) {
	n.mu.Lock()
	n.pods[pod] = r
	n.mu.Unlock()
}

func (n *network) Reachable() int { return len(n.pods) - 1 }

func (n *network) Ask(ctx context.Context, q Question) (Answer, error) {
	n.mu.Lock()
	r := n.pods[PodOf(q.To)]
	n.mu.Unlock()
	if r == nil {
		return Answer{}, errors.New("no such pod")
	}
	return r.Answer(ctx, q), nil
}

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
	net := &network{pods: map[string]*Replica{}}
	start := func(pod string) *Replica {
		r := &Replica{Store: st, Pod: pod, Logger: zerolog.Nop(), Peers: net, Shards: followFunc(func(ctx context.Context, s int, loaded func()) {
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
		})}
		net.add(pod, r)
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
			p0, p1 := reps[0].Writes(s), reps[1].Writes(s)
			if p0 && p1 {
				t.Fatalf("shard %d has two primaries", s)
			}
			all = all && reps[0].Serves(s) && reps[1].Serves(s) && (p0 || p1)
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
