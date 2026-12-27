package shard

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/rs/zerolog"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

const (
	readMapEvery = time.Second
	loadAtOnce   = 2 // shards: more would flood the API server when a replica joins
	callTimeout  = 5 * time.Second
)

// Replica takes the shards the map gives it, holds them, and gives up the ones it
// is asked to. When its lease is lost it drops everything and starts over under a
// new id.
//
// This is phase 1 of ADR-073: it holds shards. Counting a reader in before it
// answers searches (rule 4), and writing, are phase 2; until then nothing may take
// Holds as leave to answer.
type Replica struct {
	Store Store
	Pod   string
	// Follow holds shard s until ctx is done and has dropped it when it returns. It
	// calls loaded once, when the shard is held whole.
	Follow func(ctx context.Context, s int, loaded func())
	Logger zerolog.Logger

	mu    sync.Mutex
	lease *Lease
	view  Map
	held  map[int]*held
	wake  chan struct{} // a shard is loaded: the next one can start
}

type held struct {
	stop   context.CancelFunc
	done   chan struct{}
	loaded bool
}

// Holds reports whether shard s is held whole, by a replica whose lease is valid,
// and whether this replica is its primary.
func (r *Replica) Holds(s int) (holds, primary bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	h := r.held[s]
	if h == nil || !h.loaded || r.lease == nil || !r.lease.Valid() {
		return false, false
	}
	return true, r.view[s].Primary == r.lease.ID()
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
	for ctx.Err() == nil {
		l, err := r.Store.NewLease(ctx, NewID(r.Pod))
		if err != nil {
			r.Logger.Warn().Err(err).Msg("shards: no lease yet, tried again")
			sleep(ctx, RenewEvery)
			continue
		}
		r.mu.Lock()
		r.lease, r.view, r.held, r.wake = l, Map{}, map[int]*held{}, make(chan struct{}, 1)
		r.mu.Unlock()
		r.Logger.Info().Str("replica", l.ID()).Msg("shards: joined")
		r.live(ctx, l)
		r.dropAll()
		if ctx.Err() == nil {
			r.Logger.Warn().Str("replica", l.ID()).Msg("shards: the lease was ended; starting over under a new id")
			continue
		}
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), callTimeout)
		if err := l.Stop(stop); err != nil {
			r.Logger.Warn().Err(err).Msg("shards: the lease was not given back; the others wait for it to run out")
		}
		cancel()
	}
}

// live is one life: until the lease is lost or ctx is done.
func (r *Replica) live(ctx context.Context, l *Lease) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// The renewal has a goroutine of its own: nothing the replica does may hold it up.
	go func() {
		defer cancel()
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
	tick := time.NewTicker(readMapEvery)
	defer tick.Stop()
	for ctx.Err() == nil {
		call, done := context.WithTimeout(ctx, callTimeout)
		st, err := r.Store.Read(call)
		if err == nil {
			r.take(ctx, l, st.Map)
			r.leave(call, l, st.Map)
		} else if ctx.Err() == nil {
			r.Logger.Warn().Err(err).Msg("shards: map not read, tried again")
		}
		done()
		for waiting := true; waiting; {
			select {
			case <-r.wake:
				if st != nil {
					r.take(ctx, l, st.Map)
				}
			case <-tick.C:
				waiting = false
			case <-ctx.Done():
				waiting = false
			}
		}
	}
}

// take starts to hold the shards m gives to this replica, a few at a time, and
// drops those it is no longer in the map for.
func (r *Replica) take(ctx context.Context, l *Lease, m Map) {
	r.mu.Lock()
	r.view = m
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
	loading := 0
	var ready []int
	for s, h := range r.held {
		if h.loaded {
			ready = append(ready, s)
		} else {
			loading++
		}
	}
	slices.Sort(ready)
	l.Answers(ready)
	for s := range m {
		if loading >= loadAtOnce {
			return
		}
		if !m[s].Holds(l.ID()) || r.held[s] != nil || slices.Contains(m[s].Leaving, l.ID()) {
			continue
		}
		loading++
		r.hold(ctx, s)
	}
}

// hold is called with mu held.
func (r *Replica) hold(ctx context.Context, s int) {
	ctx, stop := context.WithCancel(ctx)
	h := &held{stop: stop, done: make(chan struct{})}
	r.held[s] = h
	wake := r.wake
	go func() {
		defer close(h.done)
		defer stop()
		r.Follow(ctx, s, func() {
			r.mu.Lock()
			h.loaded = true
			r.mu.Unlock()
			select {
			case wake <- struct{}{}:
			default:
			}
		})
	}()
}

// leave gives up the shards the leader asks for: this replica stops holding one
// first, and only then takes itself out of the map (AskLeave).
func (r *Replica) leave(ctx context.Context, l *Lease, m Map) {
	for s := range m {
		if !slices.Contains(m[s].Leaving, l.ID()) || (m[s].Primary == l.ID() && len(m[s].Readers) == 0) {
			continue
		}
		r.mu.Lock()
		h := r.held[s]
		delete(r.held, s) // Holds is false from here
		r.mu.Unlock()
		if h != nil {
			h.stop()
			<-h.done
		}
		if err := r.Store.GiveUp(ctx, s, l.ID(), ""); err != nil {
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
