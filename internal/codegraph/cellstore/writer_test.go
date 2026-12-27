package cellstore

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coordv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
	"github.com/triageagent-dev/x-ray/v2/internal/kubetest"
	"github.com/triageagent-dev/x-ray/v2/internal/shard"
)

// testNet connects replicas; a cut one reaches nobody, and nobody reaches it.
type testNet struct {
	mu   sync.Mutex
	pods map[string]*shard.Replica
	cut  map[string]bool
	self string
	of   *testNet
}

func (n *testNet) root() *testNet {
	if n.of != nil {
		return n.of
	}
	return n
}

func (n *testNet) add(pod string, r *shard.Replica) {
	n = n.root()
	n.mu.Lock()
	n.pods[pod] = r
	n.mu.Unlock()
}

func (n *testNet) setCut(pod string, cut bool) {
	n = n.root()
	n.mu.Lock()
	if n.cut == nil {
		n.cut = map[string]bool{}
	}
	n.cut[pod] = cut
	n.mu.Unlock()
}

func (n *testNet) Ask(ctx context.Context, q shard.Question) (shard.Answer, error) {
	r := n.root()
	r.mu.Lock()
	to := r.pods[shard.PodOf(q.To)]
	cut := r.cut[shard.PodOf(q.To)] || r.cut[shard.PodOf(q.From)]
	r.mu.Unlock()
	if to == nil || cut { // as on a network: nobody says so, there is just no answer
		<-ctx.Done()
		return shard.Answer{}, ctx.Err()
	}
	a := to.Answer(ctx, q)
	return a, ctx.Err()
}

// flaky is one pod's way to the API server.
type flaky struct {
	client.WithWatch
	down  atomic.Bool // nothing gets through
	quiet atomic.Bool // watches stay open and bring nothing
	slow  atomic.Bool // a write arrives late, and its answer is lost
	wg    *sync.WaitGroup
}

var errDown = errors.New("the API server is not reachable")

func (f *flaky) Get(ctx context.Context, k client.ObjectKey, o client.Object, opts ...client.GetOption) error {
	if f.down.Load() {
		return errDown
	}
	return f.WithWatch.Get(ctx, k, o, opts...)
}
func (f *flaky) List(ctx context.Context, l client.ObjectList, opts ...client.ListOption) error {
	if f.down.Load() {
		return errDown
	}
	return f.WithWatch.List(ctx, l, opts...)
}
func (f *flaky) late(o client.Object, do func(client.Object) error) error {
	if f.down.Load() {
		return errDown
	}
	if _, note := o.(*mcell.MemoryCell); note && o.GetName() != shard.MapName && f.slow.Load() {
		c := o.DeepCopyObject().(client.Object)
		f.wg.Add(1)
		go func() {
			defer f.wg.Done()
			time.Sleep(time.Duration(rand.Intn(3000)) * time.Millisecond)
			_ = do(c)
		}()
		return errDown
	}
	return do(o)
}
func (f *flaky) Create(ctx context.Context, o client.Object, opts ...client.CreateOption) error {
	return f.late(o, func(o client.Object) error { return f.WithWatch.Create(context.WithoutCancel(ctx), o, opts...) })
}
func (f *flaky) Update(ctx context.Context, o client.Object, opts ...client.UpdateOption) error {
	return f.late(o, func(o client.Object) error { return f.WithWatch.Update(context.WithoutCancel(ctx), o, opts...) })
}

type quietWatch struct {
	watch.Interface
	out chan watch.Event
}

func (q quietWatch) ResultChan() <-chan watch.Event { return q.out }

func (f *flaky) Watch(ctx context.Context, l client.ObjectList, opts ...client.ListOption) (watch.Interface, error) {
	if f.down.Load() {
		return nil, errDown
	}
	w, err := f.WithWatch.Watch(ctx, l, opts...)
	if err != nil {
		return nil, err
	}
	out := make(chan watch.Event)
	go func() {
		defer close(out)
		for ev := range w.ResultChan() {
			for f.quiet.Load() || f.down.Load() { // it hangs, with the connection open
				select {
				case <-ctx.Done():
					return
				case <-time.After(10 * time.Millisecond):
				}
			}
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
		}
	}()
	return quietWatch{w, out}, nil
}

type spod struct {
	name string
	api  *flaky
	reg  *engine.Registry
	rep  *shard.Replica
	w    *Writer
	stop context.CancelFunc
	done chan struct{}
	dead atomic.Bool
}

type cluster struct {
	t    *testing.T
	api  *kubetest.API
	net  *testNet
	ctx  context.Context
	wg   sync.WaitGroup
	mu   sync.Mutex
	pods []*spod
	n    int
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	t.Cleanup(shard.SpeedUpForTest(10))
	s := runtime.NewScheme()
	if err := errors.Join(mcell.AddToScheme(s), coordv1.AddToScheme(s)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &cluster{t: t, api: kubetest.New(s), net: &testNet{pods: map[string]*shard.Replica{}}, ctx: ctx}
	t.Cleanup(func() { cancel(); c.wg.Wait() })
	return c
}

func (c *cluster) start() *spod {
	c.n++
	p := &spod{name: fmt.Sprint("pod", c.n), api: &flaky{WithWatch: c.api, wg: &c.wg}, done: make(chan struct{})}
	p.reg = engine.NewRegistry(stubEmb{}, modelA, 1, 0, false, zerologNop())
	f := fastFollower(p.api, p.reg)
	net := &testNet{self: p.name, of: c.net}
	st := shard.ForTest(p.api, "xray")
	p.rep = &shard.Replica{Store: st, Pod: p.name, Shards: f, Peers: net, Logger: zerologNop()}
	p.w = NewWriter(f, p.rep)
	c.net.add(p.name, p.rep)
	run, stop := context.WithCancel(c.ctx)
	p.stop = stop
	l := &shard.Leader{Store: st, Readers: 1, MaxMoves: 8}
	c.wg.Add(2)
	go func() { defer c.wg.Done(); defer close(p.done); p.rep.Run(run) }()
	go func() { defer c.wg.Done(); l.Run(run, func() bool { return true }, zerologNop()) }() // everybody leads: it must do no harm
	c.mu.Lock()
	c.pods = append(c.pods, p)
	c.mu.Unlock()
	return p
}

func (c *cluster) live() []*spod {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*spod
	for _, p := range c.pods {
		if !p.dead.Load() {
			out = append(out, p)
		}
	}
	return out
}

// crash ends a pod without a word: its lease stands, and nobody hears from it.
func (c *cluster) crash(p *spod) {
	p.dead.Store(true)
	p.api.down.Store(true)
	c.net.setCut(p.name, true)
	p.stop()
}

func (c *cluster) primary(s int) *spod {
	for _, p := range c.live() {
		if p.rep.Writes(s) {
			return p
		}
	}
	return nil
}

func (c *cluster) served() bool {
	for s := range shard.Count {
		n := 0
		for _, p := range c.live() {
			if p.rep.Serves(s) {
				n++
			}
		}
		if c.primary(s) == nil || n < 2 {
			return false
		}
	}
	return true
}

const tnt = "mem.acme"

func text(p *spod, key string) (string, bool) {
	v, ok := texts(p.reg, tnt)["memory/"+key+".md"]
	return v, ok
}

func TestWriter_ASavedNoteIsFoundOnEveryReplicaThatAnswers(t *testing.T) {
	c := newCluster(t)
	for range 3 {
		c.start()
	}
	eventually(t, 20*time.Second, "every shard is served", c.served)
	s := ShardOf(tnt)
	p := c.primary(s)
	out, err := p.w.Remember(c.ctx, tnt, engine.Note{Text: "first", Key: "p/a"})
	if err != nil || out.Notes != 1 {
		t.Fatalf("%+v %v", out, err)
	}
	if _, err := p.w.Remember(c.ctx, tnt, engine.Note{Text: "second", Key: "p/a"}); err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, q := range c.live() {
		if q.rep.Serves(s) {
			n++
			if v, _ := text(q, "p/a"); v != "second" {
				t.Fatalf("%s has %q", q.name, v)
			}
		} else if _, err := q.w.Remember(c.ctx, tnt, engine.Note{Text: "x", Key: "p/x"}); !errors.Is(err, shard.ErrNotPrimary) || !errors.Is(err, ErrNotSaved) {
			t.Fatalf("a replica that does not hold the shard took a write: %v", err)
		}
	}
	if n != 2 {
		t.Fatalf("%d replicas answer, want 2", n)
	}
	if f, err := p.w.Forget(c.ctx, tnt, out.QN); err != nil || f.Notes != 0 {
		t.Fatalf("%+v %v", f, err)
	}
	for _, q := range c.live() {
		if _, ok := text(q, "p/a"); ok {
			t.Fatalf("%s still has the note", q.name)
		}
	}
	if _, err := p.w.ForgetKey(c.ctx, tnt, "p/a"); err == nil {
		t.Fatal("a note that is not there was forgotten")
	}
}

// The three ways a reader can hold up a write, and the primary's own watch: each
// write is confirmed in the end, and is found wherever searches are answered.
func TestWriter_AReplicaInTroubleHoldsAWriteUpOnlyForAWhile(t *testing.T) {
	for name, trouble := range map[string]func(c *cluster, primary, reader *spod){
		"the reader crashes":    func(c *cluster, _, r *spod) { c.crash(r) },
		"the reader is cut off": func(c *cluster, _, r *spod) { c.net.setCut(r.name, true) },
		"the reader's watch hangs": func(c *cluster, _, r *spod) {
			r.api.quiet.Store(true)
			time.AfterFunc(1500*time.Millisecond, func() { r.api.quiet.Store(false) })
		},
		"the primary's own watch hangs": func(c *cluster, p, _ *spod) {
			p.api.quiet.Store(true)
			time.AfterFunc(1500*time.Millisecond, func() { p.api.quiet.Store(false) })
		},
		"the reader loses the API server": func(c *cluster, _, r *spod) { r.api.down.Store(true) },
	} {
		t.Run(name, func(t *testing.T) {
			c := newCluster(t)
			for range 3 {
				c.start()
			}
			eventually(t, 20*time.Second, "every shard is served", c.served)
			s := ShardOf(tnt)
			p := c.primary(s)
			var r *spod
			for _, q := range c.live() {
				if q != p && q.rep.Serves(s) {
					r = q
				}
			}
			trouble(c, p, r)
			at := time.Now()
			if _, err := p.w.Remember(c.ctx, tnt, engine.Note{Text: "kept", Key: "p/a"}); err != nil {
				t.Fatal(err)
			}
			took := time.Since(at)
			for _, q := range c.live() {
				if q.rep.Serves(s) {
					if v, _ := text(q, "p/a"); v != "kept" {
						t.Fatalf("%s answers searches and has %q", q.name, v)
					}
				}
			}
			t.Logf("confirmed after %s, ten times faster than in use", took.Round(10*time.Millisecond))
			if took > 5*time.Second {
				t.Fatalf("it took %s", took)
			}
		})
	}
}

// A replica that is cut off from the others but not from the API server steps aside by
// itself. It must not end the leases of the others, which it takes for silent.
func TestReplicas_OneThatIsCutOffDoesNotTakeTheOthersWithIt(t *testing.T) {
	for _, n := range []int{2, 3, 4} {
		t.Run(fmt.Sprint(n, " replicas"), func(t *testing.T) {
			c := newCluster(t)
			for range n {
				c.start()
			}
			eventually(t, 20*time.Second, "every shard is served", c.served)
			ids := map[*spod]string{}
			for _, q := range c.live() {
				ids[q] = q.rep.ID()
			}
			// Notes of many tenants, so that every replica has a write to confirm.
			ctx, stop := context.WithCancel(c.ctx)
			var wg sync.WaitGroup
			for i := range 24 {
				label := fmt.Sprint("mem.cut", i)
				wg.Add(1)
				go func() {
					defer wg.Done()
					for ctx.Err() == nil {
						if p := c.primary(ShardOf(label)); p != nil {
							_, _ = p.w.Remember(ctx, label, engine.Note{Text: "x", Key: "p/a"})
						}
						time.Sleep(5 * time.Millisecond)
					}
				}()
			}
			out := c.live()[0]
			c.net.setCut(out.name, true)
			time.Sleep(4 * time.Second)
			stop()
			wg.Wait()
			kept := 0
			for q, id := range ids {
				answers := false
				for s := range shard.Count {
					answers = answers || q.rep.Serves(s)
				}
				if q.rep.ID() == id && answers { // one that waits to join again still shows its last id
					kept++
					if n > 2 && q == out {
						t.Error("the one that is cut off kept its lease")
					}
				}
			}
			if kept != n-1 {
				t.Fatalf("%d of %d replicas kept their lease, want all but one", kept, n)
			}
		})
	}
}

// A replica that is cut off finds out by itself, with no write under way, and gives its
// lease back: the shards go on without the time a dead one costs. It is not ready then.
func TestReplicas_OneThatIsCutOffStepsAsideInTime(t *testing.T) {
	c := newCluster(t)
	for range 3 {
		c.start()
	}
	eventually(t, 20*time.Second, "every shard is served", c.served)
	out := c.live()[1]
	at := time.Now()
	c.net.setCut(out.name, true)
	eventually(t, 5*time.Second, "it steps aside", func() bool { return !out.rep.Ready() })
	out.dead.Store(true) // for served: the others alone
	eventually(t, 5*time.Second, "the others hold every shard", func() bool {
		for s := range shard.Count {
			if c.primary(s) == nil {
				return false
			}
		}
		return true
	})
	took := time.Since(at)
	t.Logf("the others write every shard after %s, ten times faster than in use", took.Round(10*time.Millisecond))
	if took > shard.WaitFor { // what waiting its lease out would take alone
		t.Fatalf("it took %s", took)
	}
	c.net.setCut(out.name, false)
	out.dead.Store(false)
	eventually(t, 10*time.Second, "it joins again", func() bool { return out.rep.Ready() && c.served() })
}

// Agents save, change and forget notes, one per note at a time, while replicas
// crash, are cut off, lose the API server, stop hearing of changes and write late.
// Whenever a write is confirmed, every replica that answers searches has it, and
// none ever goes back to an older state.
func TestWriter_NoConfirmedNoteIsMissedOrUndoneUnderFaults(t *testing.T) {
	c := newCluster(t)
	for range 4 {
		c.start()
	}
	eventually(t, 20*time.Second, "every shard is served", c.served)
	s := ShardOf(tnt)
	const agents = 6
	runFor := 15 * time.Second
	if v, err := time.ParseDuration(os.Getenv("XRAY_FAULTS_FOR")); err == nil {
		runFor = v
	}
	type state struct {
		mu        sync.Mutex
		confirmed int          // the newest write that was confirmed
		gone      map[int]bool // which writes were a forget
	}
	var confirmed, unsure, refused atomic.Int64
	states := make([]*state, agents)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	// look checks every replica that answers. What it must find is read before.
	look := func(i int) {
		st, key := states[i], fmt.Sprint("p/", i)
		for _, q := range c.live() {
			st.mu.Lock()
			want, gone := st.confirmed, st.gone[st.confirmed]
			st.mu.Unlock()
			if !q.rep.Serves(s) {
				continue
			}
			v, ok := text(q, key)
			if !q.rep.Serves(s) {
				continue // it stopped answering while we asked
			}
			got := 0
			if ok {
				if _, err := fmt.Sscanf(v, "write %d", &got); err != nil {
					t.Errorf("%s: %q", q.name, v)
				}
			}
			if ok && got < want || !ok && want > 0 && !gone {
				st.mu.Lock()
				later := false // a later forget, not confirmed yet, explains a missing note
				for n := range st.gone {
					later = later || n > want
				}
				st.mu.Unlock()
				if ok || !later {
					t.Errorf("%s answers searches with write %d of %s, and write %d was confirmed", q.name, got, key, want)
				}
			}
		}
	}
	for i := range agents {
		states[i] = &state{gone: map[int]bool{}}
		wg.Add(1)
		go func() {
			defer wg.Done()
			rnd := rand.New(rand.NewSource(int64(i)))
			st, key := states[i], fmt.Sprint("p/", i)
			for n := 1; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				p := c.primary(s)
				if p == nil {
					time.Sleep(10 * time.Millisecond)
					continue
				}
				forget := rnd.Intn(4) == 0
				var err error
				if forget {
					st.mu.Lock()
					st.gone[n] = true
					st.mu.Unlock()
					_, err = p.w.ForgetKey(c.ctx, tnt, key)
				} else {
					_, err = p.w.Remember(c.ctx, tnt, engine.Note{Text: fmt.Sprint("write ", n), Key: key})
				}
				switch {
				case err == nil:
					confirmed.Add(1)
					st.mu.Lock()
					st.confirmed = n
					st.mu.Unlock()
					look(i)
				case errors.Is(err, ErrMaybeSaved):
					unsure.Add(1)
				default:
					refused.Add(1)
					if forget {
						st.mu.Lock()
						delete(st.gone, n)
						st.mu.Unlock()
					}
				}
				time.Sleep(time.Duration(rnd.Intn(20)) * time.Millisecond)
			}
		}()
	}
	wg.Add(1)
	go func() { // somebody searches all the time
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			case <-time.After(2 * time.Millisecond):
				look(i % agents)
			}
		}
	}()
	rnd := rand.New(rand.NewSource(time.Now().UnixNano()))
	faults := 0
	for end := time.Now().Add(runFor); time.Now().Before(end) && !t.Failed(); {
		time.Sleep(time.Duration(300+rnd.Intn(1200)) * time.Millisecond)
		live := c.live()
		p := live[rnd.Intn(len(live))]
		if q := c.primary(s); q != nil && rnd.Intn(2) == 0 {
			p = q // half of them hit the shard that is written
		}
		faults++
		for_ := time.Duration(200+rnd.Intn(3000)) * time.Millisecond
		switch rnd.Intn(6) {
		case 0:
			c.crash(p)
			c.start()
		case 1:
			p.dead.Store(true)
			p.stop() // in order
			c.start()
		case 2:
			c.net.setCut(p.name, true)
			time.AfterFunc(for_, func() { c.net.setCut(p.name, p.dead.Load() && p.api.down.Load()) })
		case 3:
			p.api.down.Store(true)
			time.AfterFunc(for_, func() { p.api.down.Store(p.dead.Load()) })
		case 4:
			p.api.quiet.Store(true)
			time.AfterFunc(for_, func() { p.api.quiet.Store(false) })
		case 5:
			p.api.slow.Store(true)
			time.AfterFunc(for_, func() { p.api.slow.Store(false) })
		}
		if rnd.Intn(5) == 0 {
			c.api.DropWatches(rnd.Intn(2) == 0)
		}
	}
	close(stop)
	wg.Wait()
	t.Logf("%d faults; %d writes confirmed, %d not confirmed, %d refused", faults, confirmed.Load(), unsure.Load(), refused.Load())
	if confirmed.Load() < 100 {
		t.Errorf("only %d writes were confirmed", confirmed.Load())
	}
	for _, p := range c.live() {
		p.api.down.Store(false)
		p.api.quiet.Store(false)
		p.api.slow.Store(false)
		c.net.setCut(p.name, false)
	}
	eventually(t, 30*time.Second, "every shard is served again", c.served)
	for i := range agents {
		look(i)
	}
}

// A save of a former primary is on its way, based on the mark of a forgotten note.
// The note is forgotten again, which is confirmed. The save must not land after that.
func TestWriter_AConfirmedForgetStopsASaveThatIsOnItsWay(t *testing.T) {
	c := newCluster(t)
	c.start()
	eventually(t, 20*time.Second, "every shard is written", func() bool {
		for s := range shard.Count {
			if c.primary(s) == nil {
				return false
			}
		}
		return true
	})
	s := ShardOf(tnt)
	p := c.primary(s)
	if _, err := p.w.Remember(c.ctx, tnt, engine.Note{Text: "one", Key: "p/a"}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.w.ForgetKey(c.ctx, tnt, "p/a"); err != nil {
		t.Fatal(err)
	}
	cell := noteCells(t, c.api)[0]
	late := cell.DeepCopy()
	replaceCell(late, p.w.n.noteCell(tnt, "memory/p/a.md", parser.Result{Nodes: []parser.NodeInfo{{Kind: "Memory", Name: "a", Content: "late"}}}, []byte("{}"), nil, ""))
	if err := p.w.remove(c.ctx, s, cell.Name, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.api.Update(c.ctx, late); !apierrors.IsConflict(err) {
		t.Fatalf("the save landed after the confirmed forget: %v", err)
	}
}

// A primary that is asked to hand its shard over, or whose process is stopped, first
// finishes the write under way: the agent hears that it is saved.
func TestWriter_AHandOverWaitsForTheWriteUnderWay(t *testing.T) {
	for _, how := range []string{"asked to leave", "stopped"} {
		t.Run(how, func(t *testing.T) {
			c := newCluster(t)
			for range 3 {
				c.start()
			}
			eventually(t, 20*time.Second, "every shard is served", c.served)
			s := ShardOf(tnt)
			p := c.primary(s)
			for _, q := range c.live() {
				if q != p && q.rep.Serves(s) { // the write waits for this one
					q.api.quiet.Store(true)
					time.AfterFunc(300*time.Millisecond, func() { q.api.quiet.Store(false) })
				}
			}
			done := make(chan error, 1)
			go func() {
				_, err := p.w.Remember(c.ctx, tnt, engine.Note{Text: "kept", Key: "p/a"})
				done <- err
			}()
			time.Sleep(50 * time.Millisecond)
			if how == "stopped" {
				p.dead.Store(true)
				p.stop()
			} else {
				st := shard.ForTest(c.api, "xray")
				eventually(t, 5*time.Second, "the map is changed", func() bool {
					m, err := st.Read(c.ctx)
					if err != nil {
						return false
					}
					next := m.Map
					next[s].Leaving = []string{p.rep.ID()}
					_, err = st.Write(c.ctx, m, &next)
					return err == nil
				})
			}
			if err := <-done; err != nil {
				t.Fatalf("the write under way: %v", err)
			}
			eventually(t, 10*time.Second, "another replica writes the shard", func() bool { q := c.primary(s); return q != nil && q != p })
			if v, _ := text(c.primary(s), "p/a"); v != "kept" {
				t.Fatalf("the new primary has %q", v)
			}
		})
	}
}

// The question whether a write is wanted comes under the note's lock: a newer save that
// has begun is not overtaken, and one that is not wanted leaves the cell alone.
func TestWriter_AWriteNobodyWaitsForChangesNothing(t *testing.T) {
	c := newCluster(t)
	c.start()
	eventually(t, 20*time.Second, "the shard is written", func() bool { return c.primary(ShardOf(tnt)) != nil })
	p := c.primary(ShardOf(tnt))
	if _, err := p.w.Remember(c.ctx, tnt, engine.Note{Text: "newer", Key: "p/a"}); err != nil {
		t.Fatal(err)
	}
	before := noteCells(t, c.api)[0].ResourceVersion
	late := WithWanted(c.ctx, func(context.Context) bool { return false })
	if _, err := p.w.Remember(late, tnt, engine.Note{Text: "older", Key: "p/a"}); !errors.Is(err, ErrNotWanted) || !errors.Is(err, ErrNotSaved) {
		t.Fatalf("remember: %v", err)
	}
	if _, err := p.w.ForgetKey(late, tnt, "p/a"); !errors.Is(err, ErrNotWanted) {
		t.Fatalf("forget: %v", err)
	}
	if after := noteCells(t, c.api)[0].ResourceVersion; after != before {
		t.Fatal("the cell was changed")
	}
}

// The primary removes what has expired and gives a note of another model its vector.
func TestWriter_TendRemovesExpiredNotesAndEmbedsStaleOnes(t *testing.T) {
	c := newCluster(t)
	old := replica(t, c.api, otherEmb{}, modelB)
	if _, err := old.Remember(c.ctx, tnt, engine.Note{Text: "of the old model", Key: "p/old", TTL: -1}); err != nil {
		t.Fatal(err)
	}
	if _, err := old.Remember(c.ctx, tnt, engine.Note{Text: "short", Key: "p/short", TTL: time.Minute}); err != nil {
		t.Fatal(err)
	}
	c.start()
	c.start()
	s := ShardOf(tnt)
	eventually(t, 20*time.Second, "every shard is served", c.served)
	p := c.primary(s)
	if err := p.w.Tend(c.ctx, s, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	var live []mcell.MemoryCell
	for _, cell := range noteCells(t, c.api) {
		if !forgotten(&cell) {
			live = append(live, cell)
		}
	}
	if len(live) != 1 || live[0].Annotations[annVecFP] != modelA.Digest() {
		t.Fatalf("%d live notes, %v", len(live), live)
	}
}

// Replicas that start together on an empty cluster make one admin, and only the one
// that made it shows a token, which works.
func TestAccess_ReplicasThatStartTogetherMakeOneAdmin(t *testing.T) {
	c := newCluster(t)
	ctx := context.Background()
	for _, when := range []string{"no admin yet", "the admin has expired"} {
		var mu sync.Mutex
		var tokens []string
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				svc := access.NewService(NewAccess(c.api, "xray"))
				if err := svc.Load(ctx); err != nil {
					t.Error(err)
					return
				}
				tok, err := svc.EnsureAdmin(ctx, time.Hour)
				if err != nil {
					t.Error(err)
				}
				if tok != "" {
					mu.Lock()
					tokens = append(tokens, tok)
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		if len(tokens) != 1 {
			t.Fatalf("%s: %d tokens were shown", when, len(tokens))
		}
		svc := access.NewService(NewAccess(c.api, "xray"))
		if err := svc.Load(ctx); err != nil {
			t.Fatal(err)
		}
		if a, ok := svc.Authenticate(ctx, tokens[0]); !ok || !a.Admin || !a.Allows("*") {
			t.Fatalf("%s: the token that was shown does not work", when)
		}
		if err := NewAccess(c.api, "xray").UpdateAgent(ctx, access.FirstAdminName, func(a *access.Agent) { a.ExpiresAt = time.Now().Add(-time.Minute) }); err != nil {
			t.Fatal(err)
		}
	}
}
