package shard

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"time"

	coordv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
)

const ns = "xray"

type clock struct{ t time.Time }

func (c *clock) now() time.Time      { return c.t }
func (c *clock) add(d time.Duration) { c.t = c.t.Add(d) }
func newClock() *clock               { return &clock{t: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)} }
func ids(n int) (out []string) {
	for i := range n {
		out = append(out, fmt.Sprintf("r%d", i))
	}
	return out
}

func cluster(t *testing.T, f *interceptor.Funcs) client.Client {
	t.Helper()
	s := runtime.NewScheme()
	if err := errors.Join(mcell.AddToScheme(s), coordv1.AddToScheme(s)); err != nil {
		t.Fatal(err)
	}
	b := fake.NewClientBuilder().WithScheme(s)
	if f != nil {
		b = b.WithInterceptorFuncs(*f)
	}
	return b.Build()
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func lease(t *testing.T, c client.Client, id string, k *clock) *Lease {
	t.Helper()
	l, err := newLease(context.Background(), c, ns, id, k.now)
	must(t, err)
	return l
}

func leader(c client.Client, k *clock) *Leader {
	return &Leader{Store: Store{c: c, ns: ns}, Readers: 1, MaxMoves: 4, Now: k.now}
}

func read(t *testing.T, c client.Client) *Map {
	t.Helper()
	st, err := Store{c: c, ns: ns}.Read(context.Background())
	must(t, err)
	return &st.Map
}

func TestOf_IsStableAndSpreads(t *testing.T) {
	// The number is stored on cells: it must never change for a tenant.
	if got := []int{Of("den"), Of("acme"), Of("")}; !slices.Equal(got, []int{15, 61, 47}) {
		t.Fatal(got)
	}
	n := map[int]int{}
	for i := range 6400 {
		n[Of(fmt.Sprint("tenant-", i))]++
	}
	for s := range Count {
		if n[s] < 50 || n[s] > 160 {
			t.Errorf("shard %d has %d of 6400 tenants", s, n[s])
		}
	}
}

func TestNewID_IsNewForEveryLife(t *testing.T) {
	if NewID("pod") == NewID("pod") {
		t.Fatal("two lives of a pod share an id")
	}
}

// SelfStop: the owner stops trusting its lease before the leader may act on it.
func TestLease_IsTrustedForLessThanTheLeaderWaits(t *testing.T) {
	ctx, k := context.Background(), newClock()
	c := cluster(t, nil)
	l := lease(t, c, "r0", k)
	k.add(TrustFor - time.Millisecond)
	if !l.Valid() {
		t.Fatal("not valid within its time")
	}
	must(t, l.Renew(ctx))
	k.add(TrustFor)
	if l.Valid() {
		t.Fatal("still valid after its time")
	}
	if TrustFor >= WaitFor {
		t.Fatal("the leader waits no longer than the owner trusts")
	}
}

// The time counts from when a renewal was sent, not from when its answer came.
func TestLease_ASlowRenewalCountsFromWhenItWasSent(t *testing.T) {
	k := newClock()
	c := cluster(t, &interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
		k.add(8 * time.Second)
		return c.Update(ctx, o, opts...)
	}})
	l := lease(t, c, "r0", k)
	must(t, l.Renew(context.Background()))
	k.add(3 * time.Second)
	if l.Valid() {
		t.Fatal("valid 11 s after the renewal was sent")
	}
}

// EvictFirst: once the leader ended a lease, no late renewal revives it; and when
// the renewal comes first, the leader gives nothing away.
func TestLeader_EndsALeaseBeforeItGivesTheShardAway(t *testing.T) {
	ctx, k := context.Background(), newClock()
	var before func()
	c := cluster(t, &interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
		if f := before; f != nil && o.GetAnnotations()[annEnded] != "" {
			before = nil
			f()
		}
		return c.Update(ctx, o, opts...)
	}})
	a, b := lease(t, c, "a", k), lease(t, c, "b", k)
	ld := leader(c, k)
	must(t, ld.Step(ctx))
	first := read(t, c)
	k.add(WaitFor)
	must(t, b.Renew(ctx))
	// a's renewal lands just before the leader ends the lease.
	before = func() { must(t, a.Renew(ctx)) }
	must(t, ld.Step(ctx))
	if got := read(t, c); !equal(got, first) || !a.Valid() {
		t.Fatal("a shard was taken from a replica whose renewal came first")
	}
	must(t, ld.Step(ctx)) // sees the renewal, and waits from here
	k.add(WaitFor)
	must(t, b.Renew(ctx))
	must(t, ld.Step(ctx))
	m := read(t, c)
	for s := range m {
		if m[s].Holds("a") || m[s].Primary != "b" {
			t.Fatalf("shard %d: %+v", s, m[s])
		}
	}
	if err := a.Renew(ctx); !errors.Is(err, ErrLeaseLost) || !a.Lost() || a.Valid() {
		t.Fatalf("a late renewal revived the lease: %v", err)
	}
}

// EndStuck: a replica that renews but does not answer loses its lease, and its
// shards are given away only when it has stopped trusting it.
func TestLeader_AStalledReplicaLosesItsLeaseAndIsWaitedOut(t *testing.T) {
	ctx, k := context.Background(), newClock()
	c := cluster(t, nil)
	a, b := lease(t, c, "a", k), lease(t, c, "b", k)
	ld := leader(c, k)
	must(t, ld.Step(ctx))
	ld.Report("a")
	must(t, ld.Step(ctx))
	if err := a.Renew(ctx); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("renewed after the leader ended it: %v", err)
	}
	for waited := time.Duration(0); waited < WaitFor; waited += time.Second {
		must(t, ld.Step(ctx))
		if m := read(t, c); !m[0].Holds("a") {
			t.Fatalf("given away after %s, while its owner may still act", waited)
		}
		k.add(time.Second)
		must(t, b.Renew(ctx))
	}
	must(t, ld.Step(ctx))
	k.add(time.Second)
	must(t, ld.Step(ctx))
	if m := read(t, c); m[0].Holds("a") || m[0].Primary != "b" {
		t.Fatalf("%+v", m[0])
	}
}

func TestLeader_AReplicaThatStopsInOrderIsReplacedAtOnce(t *testing.T) {
	ctx, k := context.Background(), newClock()
	c := cluster(t, nil)
	a := lease(t, c, "a", k)
	lease(t, c, "b", k)
	ld := leader(c, k)
	must(t, ld.Step(ctx))
	must(t, a.Stop(ctx))
	must(t, ld.Step(ctx))
	for s, h := range read(t, c) {
		if h.Holds("a") || h.Primary != "b" {
			t.Fatalf("shard %d: %+v", s, h)
		}
	}
}

// A write that comes between the two steps of a stop does not cost the wait.
func TestLease_StopTriesAgainAfterAConflict(t *testing.T) {
	ctx, k := context.Background(), newClock()
	var before func()
	c := cluster(t, &interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
		if f := before; f != nil {
			before = nil
			f()
		}
		return c.Update(ctx, o, opts...)
	}})
	a := lease(t, c, "a", k)
	before = func() { // the leader ends it without knowing that it stopped
		var cur coordv1.Lease
		must(t, c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "a"}, &cur))
		must(t, end(ctx, c, &cur, false))
	}
	must(t, a.Stop(ctx))
	var cur coordv1.Lease
	must(t, c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "a"}, &cur))
	if !stopped(&cur) {
		t.Fatal("the leader would wait although the replica has stopped")
	}
}

// A replica that joins between the leader's two reads is not taken for gone.
func TestLeader_ReadsTheMapBeforeTheLeases(t *testing.T) {
	ctx, k := context.Background(), newClock()
	var order []string
	c := cluster(t, &interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			order = append(order, "map")
			return c.Get(ctx, key, o, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
			order = append(order, "leases")
			return c.List(ctx, l, opts...)
		},
	})
	must(t, leader(c, k).Step(ctx))
	if !slices.Equal(order, []string{"map", "leases"}) {
		t.Fatal(order)
	}
}

func TestPlan_SpreadsEveryShardAndSettles(t *testing.T) {
	for _, n := range []int{1, 2, 3, 6} {
		v := View{Live: ids(n), Readers: 1, MaxMoves: 4, Answers: func(string, int) bool { return true }}
		m := new(Map)
		for i := 0; ; i++ {
			next := Plan(m, v)
			if next == nil {
				break
			}
			if i > 200 {
				t.Fatalf("%d replicas: never settles", n)
			}
			m = next
			countAll(m)
			leave(m, v.Answers)
		}
		load := map[string]int{}
		for s := range m {
			if want := min(n-1, 1); m[s].Primary == "" || len(m[s].Readers) != want {
				t.Fatalf("%d replicas, shard %d: %+v", n, s, m[s])
			}
			for _, id := range m[s].all() {
				load[id]++
			}
		}
		for id, l := range load {
			if want := Count * min(n, 2) / n; l < want-2 || l > want+2 {
				t.Errorf("%d replicas: %s holds %d shards, want about %d", n, id, l, want)
			}
		}
	}
}

// countAll does what the primaries do for replicas that join.
func countAll(m *Map) {
	for s := range m {
		m[s].Readers = append(m[s].Readers, m[s].Joining...)
		m[s].Joining = nil
	}
}

// leave does what the holders asked to leave do.
func leave(m *Map, answers func(string, int) bool) {
	for s := range m {
		for _, id := range slices.Clone(m[s].Leaving) {
			m[s].Leave(id, "")
		}
	}
}

// A replica more takes its part of the load, and no shard ever has fewer holders
// that answer than before.
func TestPlan_ANewReplicaGetsItsShareWithoutAGapInService(t *testing.T) {
	ready := map[string]map[int]bool{"r0": {}, "r1": {}, "r2": {}}
	v := View{Live: ids(2), Readers: 1, MaxMoves: 4, Answers: func(id string, s int) bool { return ready[id][s] }}
	m := Plan(new(Map), v)
	load := func() { // every holder has loaded its shards
		for s := range m {
			for _, id := range m[s].all() {
				ready[id][s] = true
			}
		}
	}
	load()
	v.Live = ids(3)
	for range 200 {
		if next := Plan(m, v); next != nil {
			m = next
		}
		for s := range m {
			n := 0
			for _, id := range m[s].all() {
				if ready[id][s] && !slices.Contains(m[s].Leaving, id) {
					n++
				}
			}
			if n < 1 {
				t.Fatalf("shard %d has nobody left that answers: %+v", s, m[s])
			}
		}
		countAll(m)
		load()
		leave(m, nil)
	}
	n := 0
	for s := range m {
		if m[s].Holds("r2") {
			n++
		}
	}
	if n < 40 || n > 45 {
		t.Fatalf("the new replica holds %d shards, want about 42", n)
	}
}

// A move adds the new holder first. The old one is asked to leave only when the
// new one answers, so a shard never has fewer holders that answer than it had.
func TestPlan_AMoveKeepsEveryHolderUntilTheNewOneAnswers(t *testing.T) {
	for _, readers := range []int{0, 1} {
		n := readers + 1
		ready := map[string]bool{}
		v := View{Live: ids(n), Readers: readers, MaxMoves: 3, Answers: func(id string, s int) bool { return id != fmt.Sprint("r", n) || ready[id] }}
		m := Plan(new(Map), v)
		v.Live = ids(n + 1)
		for range 3 { // the new replica is still loading, however often the leader looks
			if next := Plan(m, v); next != nil {
				m = next
			}
		}
		moving := 0
		for s := range m {
			if len(m[s].Leaving) > 0 {
				t.Fatalf("readers %d, shard %d: %v asked to leave before the new holder answers", readers, s, m[s].Leaving)
			}
			if m[s].spare() > readers {
				moving++
			}
		}
		if moving != v.MaxMoves {
			t.Fatalf("readers %d: %d shards on the move, want %d", readers, moving, v.MaxMoves)
		}
		countAll(m)
		ready[fmt.Sprint("r", n)] = true
		m = Plan(m, v)
		left := 0
		for s := range m {
			left += len(m[s].Leaving)
		}
		if left != v.MaxMoves {
			t.Fatalf("readers %d: %d holders asked to leave, want %d", readers, left, v.MaxMoves)
		}
	}
}

// Only the primary makes a replica a reader: the leader's plan has it join, and one
// that never gets further holds nothing up.
func TestPlan_ANewHolderJoinsAndIsNotAReaderYet(t *testing.T) {
	m := Plan(new(Map), View{Live: ids(2), Readers: 1})
	for s := range m {
		if len(m[s].Readers) != 0 || len(m[s].Joining) != 1 || m[s].Primary == "" {
			t.Fatalf("%+v", m[s])
		}
	}
}

func TestPlan_AReaderThatAnswersIsPromotedFirst(t *testing.T) {
	m := new(Map)
	m[7] = Holders{Primary: "dead", Readers: []string{"loading", "ready"}}
	got := Plan(m, View{Live: []string{"loading", "ready"}, Gone: map[string]bool{"dead": true}, Readers: 1, Answers: func(id string, _ int) bool { return id == "ready" }})
	if got[7].Primary != "ready" {
		t.Fatalf("%+v", got[7])
	}
}

// AskLeave: a replica that is not known to be gone keeps what it holds.
func TestPlan_NeverTakesAShardFromAReplicaThatMayStillAct(t *testing.T) {
	m := new(Map)
	for s := range m {
		m[s] = Holders{Primary: "silent", Readers: []string{"r0"}}
	}
	got := Plan(m, View{Live: ids(3), Readers: 1, MaxMoves: 64})
	if got == nil {
		got = m
	}
	for s := range got {
		if got[s].Primary != "silent" {
			t.Fatalf("shard %d: %+v", s, got[s])
		}
	}
}

// Replicas are paused, killed, cut off and replaced at random, two leaders work
// at once, and answers of the API server get lost after the write has landed.
// Two replicas never act as primary of a shard at the same time (OnePrimary), a
// replica that may act is never missing from the map, and when it calms down
// every shard is served.
func TestReplicas_NeverTwoPrimariesUnderRandomFaults(t *testing.T) {
	type rep struct {
		l          *Lease
		view       *Map
		cut, dead  bool
		pauseUntil time.Time
	}
	for seed := range int64(40) {
		rnd, k, ctx := rand.New(rand.NewSource(seed)), newClock(), context.Background()
		lossy, inside := true, false
		var leaders []*Leader
		c := cluster(t, &interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			// A renewal can be on its way for long, while the leaders work.
			if _, ok := o.(*coordv1.Lease); ok && lossy && !inside && o.GetAnnotations()[annEnded] == "" && rnd.Intn(20) == 0 {
				inside = true
				for range 2 + rnd.Intn(8) {
					k.add(3 * time.Second)
					_ = leaders[rnd.Intn(2)].Step(ctx)
				}
				inside = false
			}
			err := c.Update(ctx, o, opts...)
			if err == nil && lossy && rnd.Intn(8) == 0 {
				return errors.New("the answer was lost")
			}
			return err
		}})
		var reps []*rep
		pods := 0
		start := func() {
			pods++
			reps = append(reps, &rep{l: lease(t, c, fmt.Sprintf("pod%d", pods), k), view: new(Map)})
		}
		for range 3 {
			start()
		}
		leaders = []*Leader{leader(c, k), leader(c, k)}
		check := func(at string) {
			m := read(t, c)
			for s := range m {
				acting := ""
				for _, r := range reps {
					if r.dead || !r.l.Valid() || r.view[s].Primary != r.l.ID() {
						continue
					}
					if acting != "" {
						t.Fatalf("seed %d, %s: %s and %s both act as primary of shard %d", seed, at, acting, r.l.ID(), s)
					}
					acting = r.l.ID()
					if !m[s].Holds(acting) {
						t.Fatalf("seed %d, %s: shard %d was taken from %s, which still acts", seed, at, s, acting)
					}
				}
			}
		}
		step := func(calm bool) {
			k.add(time.Duration(200+rnd.Intn(1800)) * time.Millisecond)
			for _, i := range rnd.Perm(len(reps)) {
				r := reps[i]
				if r.dead {
					continue
				}
				if !calm {
					switch rnd.Intn(60) {
					case 0:
						r.dead = true
						start()
						continue
					case 1:
						r.cut = !r.cut
					case 2:
						r.pauseUntil = k.now().Add(time.Duration(rnd.Intn(40)) * time.Second)
					case 3:
						leaders[rnd.Intn(2)].Report(r.l.ID())
					}
				}
				if k.now().Before(r.pauseUntil) || r.cut {
					continue
				}
				if r.l.Lost() { // it goes on under a new id
					r.dead = true
					start()
					continue
				}
				_ = r.l.Renew(ctx)
				check("renewal")
				if !calm && rnd.Intn(3) == 0 {
					continue // it reads the map later than it renews
				}
				r.view = read(t, c)
				if st, err := (Store{c: c, ns: ns}).Read(ctx); err == nil && rnd.Intn(3) > 0 { // it counts in who joins
					m, any := st.Map.clone(), false
					for s := range m {
						if m[s].Primary == r.l.ID() && len(m[s].Joining) > 0 {
							m[s].Readers, m[s].Joining, any = append(m[s].Readers, m[s].Joining...), nil, true
						}
					}
					if any {
						_, _ = Store{c: c, ns: ns}.Write(ctx, st, m)
					}
				}
				var ans []int
				for s := range r.view {
					h := &r.view[s]
					if slices.Contains(h.Leaving, r.l.ID()) && len(h.all()) > 1 {
						h.Leave(r.l.ID(), "") // it stops first,
						_ = Store{c: c, ns: ns}.GiveUp(ctx, s, r.l.ID(), "")
						continue
					}
					if h.Holds(r.l.ID()) {
						ans = append(ans, s)
					}
				}
				r.l.Answers(ans)
				check("replica")
			}
			for _, i := range rnd.Perm(2) {
				if calm || rnd.Intn(3) > 0 {
					_ = leaders[i].Step(ctx)
					check("leader")
				}
			}
		}
		for range 60 {
			step(false)
		}
		lossy = false
		for _, r := range reps {
			r.cut, r.pauseUntil = false, time.Time{}
		}
		for range 60 {
			step(true)
		}
		m := read(t, c)
		live := map[string]bool{}
		for _, r := range reps {
			if !r.dead && r.l.Valid() {
				live[r.l.ID()] = true
			}
		}
		for s := range m {
			if !live[m[s].Primary] || len(m[s].Readers) == 0 || !live[m[s].Readers[0]] {
				t.Fatalf("seed %d: shard %d is not served again: %+v, live %v", seed, s, m[s], live)
			}
		}
	}
}

// A leader that takes over from a dead one has watched the leases before, and does not
// begin to wait only then.
func TestLeader_ANewOneKnowsSinceWhenALeaseIsQuiet(t *testing.T) {
	ctx, k := context.Background(), newClock()
	c := cluster(t, nil)
	b := lease(t, c, "b", k)
	lease(t, c, "dead", k)
	old, next := leader(c, k), leader(c, k)
	must(t, old.Step(ctx))
	for waited := time.Duration(0); waited < WaitFor; waited += RenewEvery {
		if _, _, err := next.watch(ctx); err != nil {
			t.Fatal(err)
		}
		must(t, b.Renew(ctx))
		k.add(RenewEvery)
	}
	must(t, next.Step(ctx)) // its first
	for s, h := range read(t, c) {
		if h.Primary != "b" || h.Holds("dead") {
			t.Fatalf("shard %d: %+v", s, h)
		}
	}
}
