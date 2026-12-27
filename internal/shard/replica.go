package shard

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/rs/zerolog"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/resourceversion"
)

var (
	readMapEvery = time.Second
	callTimeout  = 5 * time.Second
	// stallAfter is how long a replica may fail to answer, or to follow the store,
	// before something is done about it (rule 8).
	stallAfter = 5 * time.Second
	askEvery   = 100 * time.Millisecond // between two tries of the same question
)

const (
	loadAtOnce = 2                    // shards: more would flood the API server when a replica joins
	lookEvery  = 5 * time.Millisecond // at what this process holds
)

// ErrNotPrimary is a write, or a confirmation, asked of a replica that does not
// write the shard, or does no longer.
var ErrNotPrimary = errors.New("this replica does not write the shard")

// Follower holds the notes of shards as the store has them.
type Follower interface {
	// Follow holds shard s until ctx is done and has dropped it when it returns. It
	// calls loaded once, when the shard is held whole, as it was stored at some
	// moment after Follow was called.
	Follow(ctx context.Context, s int, loaded func())
	// Has reports whether shard s is held with every change up to version.
	Has(s int, version string) bool
}

// Peers asks other replicas (pkg/mesh).
type Peers interface {
	// Ask puts q to the replica q.To and returns its answer. An error means that it
	// did not answer.
	Ask(ctx context.Context, q Question) (Answer, error)
	// Reachable is how many other replicas this one is connected to.
	Reachable() int
}

// Question is what one replica asks another.
type Question struct {
	Kind    string `json:"k"` // one of the Ask constants
	From    string `json:"f"`
	To      string `json:"t"` // an id, not a pod: a later life must not answer for it
	Shard   int    `json:"s"`
	Version string `json:"v,omitempty"`
}

const (
	// AskCountIn: a reader asks the primary to ask it about every write from now on.
	AskCountIn = "count-in"
	// AskHave: the primary asks a reader whether it has the change Version, or does
	// not answer searches for the shard.
	AskHave = "have"
	// AskServes: does it answer searches for the shard?
	AskServes = "serves"
)

// Answer is the answer to a Question.
type Answer struct {
	Yes bool `json:"y"`
}

// Replica takes the shards the map gives it, holds them, answers for them when the
// rules of ADR-073 allow it, and gives up the ones it is asked to. When its lease
// is lost it drops everything and starts over under a new id.
type Replica struct {
	Store  Store
	Pod    string
	Shards Follower
	Peers  Peers // nil: there are no others
	Logger zerolog.Logger

	loads chan struct{} // one place for each shard that may load at once

	mu     sync.Mutex
	lease  *Lease
	view   *Stored // the newest map this replica has seen
	held   map[int]*held
	giveUp context.CancelFunc // ends the present life
}

// held is a shard this replica holds or is about to.
type held struct {
	stop    context.CancelFunc // for good
	again   context.CancelFunc // drop it and start again
	done    chan struct{}
	serving bool
	writes  int  // under way (Begin)
	leaving bool // no new write begins: the shard is about to be given up
	// owed is the newest version the primary was told to go on without while this
	// replica did not answer searches. It has that before it does (rule 6), and with
	// it every older one.
	owed string
}

// restart drops the shard and takes it again, after h has stopped answering for it.
// Replica.mu is held.
func (h *held) restart() {
	h.serving = false
	h.again()
}

func (r *Replica) holders(s int) Holders { // with mu held
	if r.view == nil {
		return Holders{}
	}
	return r.view.Map[s]
}

// Serves reports whether this replica answers searches for shard s: it holds every
// confirmed change of it. Without that it can still hold an old state of the shard,
// which Holds tells.
func (r *Replica) Serves(s int) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.serves(s)
}

func (r *Replica) serves(s int) bool {
	h := r.held[s]
	return h != nil && h.serving && r.lease.Valid()
}

// Holds reports whether shard s is held, if only with the state it had before the
// lease ran out: an answer from it can be out of date and must say so.
func (r *Replica) Holds(s int) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	h := r.held[s]
	return h != nil && h.serving
}

// Writes reports whether this replica is the primary of shard s now.
func (r *Replica) Writes(s int) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.serves(s) && r.holders(s).Primary == r.lease.ID()
}

// Begin starts a write of shard s and returns what to call at its end, or false when
// this replica is not the primary or is about to hand the shard over. A planned
// hand-over waits for the writes that have begun.
func (r *Replica) Begin(s int) (end func(), ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	h := r.held[s]
	if !r.serves(s) || r.holders(s).Primary != r.lease.ID() || h.leaving {
		return nil, false
	}
	h.writes++
	return func() {
		r.mu.Lock()
		h.writes--
		r.mu.Unlock()
	}, true
}

// finish lets no new write of the shards hs begin, and waits a while for the ones
// that have.
func (r *Replica) finish(ctx context.Context, hs ...*held) {
	for end := time.Now().Add(stallAfter); ; sleep(ctx, lookEvery) {
		n := 0
		r.mu.Lock()
		for _, h := range hs {
			h.leaving = true
			n += h.writes
		}
		r.mu.Unlock()
		if n == 0 || ctx.Err() != nil || time.Now().After(end) {
			return
		}
	}
}

// Holders returns who holds shard s, as this replica last saw it.
func (r *Replica) Holders(s int) Holders {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.holders(s).clone()
}

// Ready reports whether this replica knows who holds what, and so can serve or pass on
// any request.
func (r *Replica) Ready() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.view != nil && r.view.cell != nil
}

// ID is the id of the replica's present life, "" before the first.
func (r *Replica) ID() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.lease == nil {
		return ""
	}
	return r.lease.ID()
}

// Run holds shards until ctx is done, and then gives the lease back so that the
// others need not wait.
func (r *Replica) Run(ctx context.Context) {
	r.loads = make(chan struct{}, loadAtOnce)
	for ctx.Err() == nil {
		if !r.mayJoin(ctx) {
			sleep(ctx, RenewEvery)
			continue
		}
		l, err := r.Store.NewLease(ctx, NewID(r.Pod))
		if err != nil {
			r.Logger.Warn().Err(err).Msg("shards: no lease yet, tried again")
			sleep(ctx, RenewEvery)
			continue
		}
		life, end := context.WithCancel(context.WithoutCancel(ctx))
		r.mu.Lock()
		r.lease, r.held, r.giveUp = l, map[int]*held{}, end
		r.mu.Unlock()
		r.Logger.Info().Str("replica", l.ID()).Msg("shards: joined")
		// When the process is to end, this life goes on until its writes are done: they
		// need its lease and its answers.
		ending := context.AfterFunc(ctx, func() {
			r.mu.Lock()
			all := slices.Collect(maps.Values(r.held))
			r.mu.Unlock()
			r.finish(life, all...)
			end()
		})
		r.live(life, end, l)
		ending()
		end()
		r.dropAll()
		if ctx.Err() == nil {
			r.Logger.Warn().Str("replica", l.ID()).Msg("shards: this life is over; starting again under a new id")
		}
		if l.Lost() {
			continue
		}
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), callTimeout)
		if err := l.Stop(stop); err != nil {
			r.Logger.Warn().Err(err).Msg("shards: the lease was not given back; the others wait for it to run out")
		}
		cancel()
	}
}

// mayJoin is false while others live and this replica reaches none of them. Given a
// shard it could not be counted in, and it would be in the way of one that can.
func (r *Replica) mayJoin(ctx context.Context) bool {
	if r.Peers != nil && r.Peers.Reachable() > 0 {
		return true
	}
	call, done := context.WithTimeout(ctx, callTimeout)
	defer done()
	others, err := r.Store.Others(call, r.Pod, time.Now())
	if err != nil {
		r.Logger.Warn().Err(err).Msg("shards: not joined yet, tried again")
	} else if others {
		r.Logger.Warn().Msg("shards: not joined yet, no other replica can be reached")
	}
	return err == nil && !others
}

// live is one life: until the lease is lost or ctx is done.
func (r *Replica) live(ctx context.Context, end context.CancelFunc, l *Lease) {
	// The renewal has a goroutine of its own: nothing the replica does may hold it up.
	var renewing sync.WaitGroup
	defer renewing.Wait()
	defer end()
	renewing.Add(1)
	go func() {
		defer renewing.Done()
		defer end()
		for ctx.Err() == nil {
			call, done := context.WithTimeout(ctx, callTimeout)
			err := l.Renew(call)
			done()
			if errors.Is(err, ErrLeaseLost) {
				return
			}
			if err != nil && ctx.Err() == nil && !apierrors.IsConflict(err) {
				r.Logger.Warn().Err(err).Msg("shards: lease not renewed, tried again")
			}
			sleep(ctx, RenewEvery)
		}
	}()
	for ctx.Err() == nil {
		call, done := context.WithTimeout(ctx, callTimeout)
		m, err := r.look(call)
		if err == nil {
			r.take(ctx, l, m)
			r.leave(call, l, m)
		} else if ctx.Err() == nil {
			r.Logger.Warn().Err(err).Msg("shards: map not read, tried again")
		}
		done()
		sleep(ctx, readMapEvery)
	}
}

// look reads the map and returns the newest one seen. Two reads can come back in
// the other order: the older one is not taken, or a reader that was counted in
// would be forgotten again.
func (r *Replica) look(ctx context.Context) (Map, error) {
	st, err := r.Store.Read(ctx)
	if err != nil {
		return Map{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !st.older(r.view) {
		r.view = st
	}
	return *r.view.Map.clone(), nil
}

// take starts to hold the shards m gives to this replica and drops those it is no
// longer in the map for.
func (r *Replica) take(ctx context.Context, l *Lease, m Map) {
	r.mu.Lock()
	var out []*held
	for s, h := range r.held {
		if !m[s].Holds(l.ID()) {
			// Only a replica itself leaves the map while it lives (rule 7), so somebody
			// edited the map by hand, or its lease was ended and it will hear of it soon.
			out = append(out, h)
			delete(r.held, s)
		}
	}
	r.mu.Unlock()
	for _, h := range out { // without the lock, which it may need to end
		h.stop()
		<-h.done
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	var ready []int
	for s, h := range r.held {
		if h.serving {
			ready = append(ready, s)
		}
	}
	slices.Sort(ready)
	l.Answers(ready)
	for s := range m {
		if m[s].Holds(l.ID()) && r.held[s] == nil && !slices.Contains(m[s].Leaving, l.ID()) {
			// Not under ctx: when this life ends, a shard is dropped only after this
			// replica has stopped answering for it (dropAll).
			hctx, stop := context.WithCancel(context.WithoutCancel(ctx))
			h := &held{stop: stop, again: func() {}, done: make(chan struct{})}
			r.held[s] = h
			go r.hold(hctx, s, h)
		}
	}
}

// hold keeps shard s until ctx is done: it is counted in, loads the shard, and
// answers searches once it has what it owes. h.again makes it start over.
func (r *Replica) hold(ctx context.Context, s int, h *held) {
	defer close(h.done)
	defer h.stop()
	for ctx.Err() == nil {
		turn, again := context.WithCancel(ctx)
		r.mu.Lock()
		h.serving, h.again = false, again
		r.mu.Unlock()
		if r.countedIn(turn, s) {
			r.load(turn, s, h)
		}
		again()
	}
}

func (r *Replica) load(ctx context.Context, s int, h *held) {
	select {
	case r.loads <- struct{}{}:
	case <-ctx.Done():
		return
	}
	var free sync.Once
	release := func() { free.Do(func() { <-r.loads }) }
	defer release()
	var open sync.WaitGroup
	defer open.Wait()
	r.Shards.Follow(ctx, s, func() {
		release()
		open.Add(1)
		go func() {
			defer open.Done()
			for !r.open(ctx, s, h) {
				sleep(ctx, lookEvery)
			}
		}()
	})
}

// open lets h answer searches if it has everything it owes. Answer adds to what is
// owed under the same lock, so nothing comes in between.
func (r *Replica) open(ctx context.Context, s int, h *held) (over bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ctx.Err() != nil {
		return true
	}
	if h.owed != "" && !r.Shards.Has(s, h.owed) {
		return false
	}
	h.owed = ""
	h.serving = true
	return true
}

// countedIn returns true when the primary asks this replica about every write of
// shard s from now on (AskFirst), or when this replica is the primary itself.
func (r *Replica) countedIn(ctx context.Context, s int) bool {
	for ctx.Err() == nil {
		r.mu.Lock()
		me, primary := r.lease.ID(), r.holders(s).Primary
		r.mu.Unlock()
		if primary == me {
			return true
		}
		if primary != "" && r.Peers != nil {
			call, done := context.WithTimeout(ctx, callTimeout)
			a, err := r.Peers.Ask(call, Question{Kind: AskCountIn, From: me, To: primary, Shard: s})
			done()
			if err == nil && a.Yes {
				return true
			}
		}
		sleep(ctx, askEvery)
	}
	return false
}

// Answer answers another replica.
func (r *Replica) Answer(ctx context.Context, q Question) Answer {
	if q.Shard < 0 || q.Shard >= Count {
		return Answer{}
	}
	r.mu.Lock()
	me := ""
	if r.lease != nil {
		me = r.lease.ID()
	}
	h := r.held[q.Shard]
	r.mu.Unlock()
	switch q.Kind {
	case AskServes:
		return Answer{Yes: q.To == me && r.Serves(q.Shard)}
	case AskCountIn:
		if q.To != me || h == nil {
			return Answer{}
		}
		return Answer{Yes: r.countIn(ctx, me, q.Shard, q.From)}
	case AskHave:
		if q.To != me {
			return Answer{Yes: true} // that life is over and answers nothing any more
		}
		return Answer{Yes: r.have(ctx, q.Shard, q.Version)}
	}
	return Answer{}
}

// countIn makes the joining replica id a reader of shard s. This replica is the
// shard's primary, and knows the map it writes: from then on it asks id about every
// write. The write is conditional, so it is the primary at that moment.
func (r *Replica) countIn(ctx context.Context, me string, s int, id string) bool {
	for ctx.Err() == nil {
		st, err := r.Store.Read(ctx)
		if err != nil {
			return false
		}
		h := st.Map[s]
		if h.Primary != me || !h.Holds(id) || id == me {
			return false
		}
		if !slices.Contains(h.Readers, id) {
			m := st.Map.clone()
			m[s].Joining, m[s].Readers = without(h.Joining, id), append(m[s].Readers, id)
			if st, err = r.Store.Write(ctx, st, m); apierrors.IsConflict(err) {
				continue
			} else if err != nil {
				return false
			}
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		if !st.older(r.view) {
			r.view = st
		}
		return r.lease != nil && r.lease.ID() == me && slices.Contains(r.holders(s).Readers, id)
	}
	return false
}

// have waits until shard s is held up to version, and says at once that it can be
// done without when this replica does not answer searches for it. A replica whose
// watch does not bring the change stops answering, and starts over.
func (r *Replica) have(ctx context.Context, s int, version string) bool {
	for end := time.Now().Add(stallAfter * 4 / 5); ; sleep(ctx, lookEvery) {
		late := time.Now().After(end)
		r.mu.Lock()
		h := r.held[s]
		if h == nil {
			r.mu.Unlock()
			return true // when it takes the shard again it is counted in, and loads, after this
		}
		if r.Shards.Has(s, version) {
			r.mu.Unlock()
			return true
		}
		if !h.serving || late {
			if h.serving {
				r.Logger.Warn().Int("shard", s).Msg("shards: a change did not arrive; the shard is loaded again")
				h.restart()
			}
			h.owed = newest(h.owed, version)
			r.mu.Unlock()
			return true
		}
		r.mu.Unlock()
		if ctx.Err() != nil {
			return false
		}
	}
}

func newest(a, b string) string {
	if a == "" {
		return b
	}
	if c, err := resourceversion.CompareResourceVersion(a, b); err == nil && c > 0 {
		return a
	}
	return b
}

// Confirm returns nil when every replica that answers searches for shard s has the
// change version, which this replica has just stored (WaitReaders). ErrNotPrimary
// means that it may no longer say so: another replica may write the shard by now.
// With any error the change is stored, but not confirmed.
func (r *Replica) Confirm(ctx context.Context, s int, version string) error {
	var asking sync.WaitGroup
	defer asking.Wait()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var mu sync.Mutex
	have, asked := map[string]bool{}, map[string]bool{}
	started := time.Now()
	restarted := false
	for {
		r.mu.Lock()
		me, hs := "", r.holders(s)
		if r.lease != nil {
			me = r.lease.ID()
		}
		mine := hs.Primary == me && r.held[s] != nil
		h := r.held[s]
		r.mu.Unlock()
		if !mine {
			return ErrNotPrimary
		}
		all := r.Shards.Has(s, version)
		if !all && !restarted && time.Since(started) > stallAfter {
			restarted = true
			r.Logger.Warn().Int("shard", s).Msg("shards: this replica's own change did not arrive; the shard is loaded again")
			r.mu.Lock()
			h.restart()
			r.mu.Unlock()
		}
		for _, id := range hs.Readers {
			mu.Lock()
			ok := have[id]
			mu.Unlock()
			if ok {
				continue
			}
			all = false
			if !asked[id] {
				asked[id] = true
				asking.Add(1)
				go func() {
					defer asking.Done()
					if r.askUntil(ctx, Question{Kind: AskHave, From: me, To: id, Shard: s, Version: version}) {
						mu.Lock()
						have[id] = true
						mu.Unlock()
					}
				}()
			}
		}
		if all {
			// Looked at last: whoever read the readers above was the primary then, and
			// still is, so none can have been added without this replica knowing.
			if r.Writes(s) {
				return nil
			}
			if !r.leaseValid() {
				return ErrNotPrimary
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		sleep(ctx, lookEvery)
	}
}

func (r *Replica) leaseValid() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lease != nil && r.lease.Valid()
}

// askUntil asks until the answer is yes. A replica that does not answer for
// stallAfter has its lease ended (EndStuck); Confirm goes on when it is out of the
// map. When this replica reaches nobody at all, it is the one cut off, and gives
// up its own.
func (r *Replica) askUntil(ctx context.Context, q Question) bool {
	silent, ended := time.Now(), false
	for ctx.Err() == nil {
		if r.Peers != nil {
			call, done := context.WithTimeout(ctx, stallAfter)
			a, err := r.Peers.Ask(call, q)
			done()
			if err == nil {
				if a.Yes {
					return true
				}
				silent = time.Now()
			}
		}
		if !ended && ctx.Err() == nil && time.Since(silent) >= stallAfter {
			if r.Peers == nil || r.Peers.Reachable() == 0 {
				r.Logger.Warn().Str("replica", q.From).Msg("shards: no other replica can be reached; giving up this life")
				r.mu.Lock()
				if r.lease != nil && r.lease.ID() == q.From {
					r.giveUp()
				}
				r.mu.Unlock()
				return false
			}
			r.Logger.Warn().Str("replica", q.To).Msg("shards: a replica does not answer; its lease is ended")
			ended = r.Store.End(ctx, q.To) == nil
		}
		sleep(ctx, askEvery)
	}
	return false
}

// leave gives up the shards the leader asks for: this replica stops holding one
// first, and only then takes itself out of the map (AskLeave). A primary hands over
// to a reader that answers searches.
func (r *Replica) leave(ctx context.Context, l *Lease, m Map) {
	for s := range m {
		if !slices.Contains(m[s].Leaving, l.ID()) || (m[s].Primary == l.ID() && len(m[s].Readers) == 0) {
			continue
		}
		next := ""
		if m[s].Primary == l.ID() && r.Peers != nil {
			for _, id := range m[s].Readers {
				call, done := context.WithTimeout(ctx, callTimeout/5) // one that is silent must not use up the time of the others
				a, err := r.Peers.Ask(call, Question{Kind: AskServes, From: l.ID(), To: id, Shard: s})
				done()
				if err == nil && a.Yes {
					next = id
					break
				}
			}
		}
		r.mu.Lock()
		h := r.held[s]
		r.mu.Unlock()
		if h != nil {
			r.finish(ctx, h)
		}
		r.mu.Lock()
		delete(r.held, s) // it answers and confirms nothing from here
		r.mu.Unlock()
		if h != nil {
			h.stop()
			<-h.done
		}
		if err := r.Store.GiveUp(ctx, s, l.ID(), next); err != nil {
			r.Logger.Warn().Err(err).Int("shard", s).Msg("shards: not given up yet, tried again")
		}
	}
}

func (r *Replica) dropAll() {
	r.mu.Lock()
	all := r.held
	r.held = nil
	r.mu.Unlock()
	for _, h := range all {
		h.stop()
	}
	for _, h := range all {
		<-h.done
	}
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
