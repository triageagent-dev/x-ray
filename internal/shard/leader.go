package shard

import (
	"context"
	"fmt"
	"maps"
	"sort"
	"sync"
	"time"

	"github.com/rs/zerolog"
	coordv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Leader ends the leases of replicas that are gone and spreads the shards over
// the others. Every write it makes is conditional, and what it remembers only
// makes it wait longer when it is lost, so a second leader does no harm and a
// new one needs nothing from the last.
type Leader struct {
	Store    Store
	Readers  int
	MaxMoves int
	Weight   func(s int) int
	Now      func() time.Time // time.Now when nil

	seen map[string]seenLease

	mu      sync.Mutex
	stalled map[string]bool
}

type seenLease struct {
	version string
	since   time.Time
}

// Report says that the replica id did not answer another one. Its lease is ended
// at the next Step although it is renewed (EndStuck).
func (l *Leader) Report(id string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stalled == nil {
		l.stalled = map[string]bool{}
	}
	l.stalled[id] = true
}

// Run calls Step every two seconds while leads says that this replica is the leader.
func (l *Leader) Run(ctx context.Context, leads func() bool, logger zerolog.Logger) {
	for ctx.Err() == nil {
		if leads() {
			call, done := context.WithTimeout(ctx, callTimeout)
			if err := l.Step(call); err != nil && ctx.Err() == nil && !apierrors.IsConflict(err) {
				logger.Warn().Err(err).Msg("shards: the leader's step failed, tried again")
			}
			done()
		}
		sleep(ctx, RenewEvery)
	}
}

// Step looks at the leases once and changes the map if it must. An error, a
// conflict too, means: call it again.
func (l *Leader) Step(ctx context.Context) error {
	now := time.Now
	if l.Now != nil {
		now = l.Now
	}
	// The map is read before the leases. A replica has its lease before it is in
	// the map, so an id in this map with no lease in the later list has lost it.
	// Read the other way round, a replica that has just joined would look gone.
	st, err := l.Store.Read(ctx)
	if err != nil {
		return err
	}
	var list coordv1.LeaseList
	if err := l.Store.c.List(ctx, &list, client.InNamespace(l.Store.ns), client.MatchingLabels{LabelLease: "true"}); err != nil {
		return fmt.Errorf("replica leases: %w", err)
	}
	l.mu.Lock()
	stalled := maps.Clone(l.stalled)
	l.mu.Unlock()
	at := now()
	held := map[string]bool{}
	for s := range st.Map {
		for _, id := range st.Map[s].all() {
			held[id] = true
		}
	}
	v := View{Gone: map[string]bool{}, Weight: l.Weight, Readers: l.Readers, MaxMoves: l.MaxMoves}
	answers := map[string]map[int]bool{}
	v.Answers = func(id string, s int) bool { return answers[id][s] }
	seen := make(map[string]seenLease, len(list.Items))
	for i := range list.Items {
		o := &list.Items[i]
		id := o.Name
		// Only this process's clock counts, from when it first saw this version:
		// the time written in the lease is from another machine.
		sl, ok := l.seen[id]
		if !ok || sl.version != o.ResourceVersion {
			sl = seenLease{version: o.ResourceVersion, since: at}
		}
		seen[id] = sl
		quiet := at.Sub(sl.since) >= WaitFor
		switch {
		case stopped(o) || (ended(o) && quiet):
			v.Gone[id] = true
			if !held[id] && quiet { // nothing refers to it any more
				if err := l.Store.c.Delete(ctx, o, client.Preconditions{UID: &o.UID, ResourceVersion: &o.ResourceVersion}); err == nil {
					delete(seen, id)
				}
			}
		case ended(o): // waiting until its owner has stopped trusting it
		case quiet:
			// Not renewed for so long: its owner has stopped by its own clock. Ending
			// it comes first (EvictFirst). If a late renewal wins, this is a conflict
			// and the replica lives; if this wins, no renewal can succeed any more.
			if err := end(ctx, l.Store.c, o, true); err == nil {
				v.Gone[id] = true
			} else if !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
				return fmt.Errorf("end the lease of %s: %w", id, err)
			}
		case stalled[id]:
			// It still trusts its lease, so this only starts the wait.
			if err := end(ctx, l.Store.c, o, false); err != nil && !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
				return fmt.Errorf("end the lease of %s: %w", id, err)
			}
		default:
			v.Live = append(v.Live, id)
			answers[id] = answersOf(o)
		}
	}
	l.seen = seen
	l.mu.Lock()
	for id := range stalled {
		if _, ok := seen[id]; !ok || v.Gone[id] {
			delete(l.stalled, id)
		}
	}
	l.mu.Unlock()
	for id := range held {
		if _, ok := seen[id]; !ok {
			v.Gone[id] = true
		}
	}
	sort.Strings(v.Live)
	m := Plan(&st.Map, v)
	if m == nil {
		return nil
	}
	_, err = l.Store.Write(ctx, st, m)
	return err
}
