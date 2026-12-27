package shard

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	coordv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	labelPrefix = "xray.triageagent.dev/"
	// LabelLease marks the lease of a replica.
	LabelLease = labelPrefix + "replica"

	annEnded   = labelPrefix + "ended"   // the lease is over: no renewal succeeds
	annStopped = labelPrefix + "stopped" // and its owner is known to have stopped
	annAnswers = labelPrefix + "answers" // the shards its owner answers searches for
)

// ErrLeaseLost is a renewal of a lease that was ended or is gone. The replica
// goes on under a new id.
var ErrLeaseLost = errors.New("shard: the lease was ended")

// Lease is a replica's own lease. Only its owner renews it; the leader can end
// it (EvictFirst). Both writes are conditional on the version that was read, so
// one of the two finds out that it came second.
type Lease struct {
	c   client.Client
	ns  string
	id  string
	now func() time.Time

	mu    sync.Mutex
	cur   *coordv1.Lease
	sent  time.Time // when the last renewal that succeeded was sent
	lost  bool
	holds string
}

// NewLease creates the lease of the replica id. It is stored
// before the replica can be given a shard.
func (s Store) NewLease(ctx context.Context, id string) (*Lease, error) {
	return newLease(ctx, s.c, s.ns, id, time.Now)
}

func newLease(ctx context.Context, c client.Client, ns, id string, now func() time.Time) (*Lease, error) {
	l := &Lease{c: c, ns: ns, id: id, now: now}
	at := now()
	stamp := metav1.NewMicroTime(at)
	secs := int32(max(1, WaitFor/time.Second))
	obj := &coordv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: id, Namespace: ns, Labels: map[string]string{LabelLease: "true"}, Annotations: map[string]string{}},
		Spec:       coordv1.LeaseSpec{HolderIdentity: &id, LeaseDurationSeconds: &secs, AcquireTime: &stamp, RenewTime: &stamp},
	}
	if err := c.Create(ctx, obj); err != nil {
		return nil, fmt.Errorf("create the replica's lease: %w", err)
	}
	l.cur, l.sent = obj, at
	return l, nil
}

// ID is the id the lease is for.
func (l *Lease) ID() string { return l.id }

// Valid reports whether the replica may act: confirm a write, or answer a search
// without the mark that it may be out of date (SelfStop). It asks nobody.
func (l *Lease) Valid() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.lost {
		return false
	}
	now := l.now()
	// Both clocks: the monotonic one stands still while a machine is suspended,
	// the wall clock can be set back.
	return now.Sub(l.sent) < TrustFor && now.Round(0).Sub(l.sent.Round(0)) < TrustFor
}

// Lost reports whether the lease was ended.
func (l *Lease) Lost() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lost
}

// Answers sets the shards the replica answers searches for. The next renewal
// carries it to the leader, which only prefers such a replica; no rule rests on it.
func (l *Lease) Answers(shards []int) {
	parts := make([]string, len(shards))
	for i, s := range shards {
		parts[i] = strconv.Itoa(s)
	}
	l.mu.Lock()
	l.holds = strings.Join(parts, ",")
	l.mu.Unlock()
}

// Renew renews the lease. ErrLeaseLost is final. Another error leaves the lease
// as it was, and the caller tries again; Valid turns false by itself.
func (l *Lease) Renew(ctx context.Context) error {
	l.mu.Lock()
	if l.lost {
		l.mu.Unlock()
		return ErrLeaseLost
	}
	next, at := l.cur.DeepCopy(), l.now()
	stamp := metav1.NewMicroTime(at)
	next.Spec.RenewTime = &stamp
	if next.Annotations == nil {
		next.Annotations = map[string]string{}
	}
	next.Annotations[annAnswers] = l.holds
	l.mu.Unlock()

	err := l.c.Update(ctx, next)
	if apierrors.IsConflict(err) {
		// The leader ended it, or an earlier renewal of ours landed although it
		// reported an error. Only the stored object tells.
		var cur coordv1.Lease
		if gerr := l.c.Get(ctx, client.ObjectKeyFromObject(next), &cur); gerr == nil && cur.UID == next.UID && !ended(&cur) {
			l.mu.Lock()
			l.cur = &cur
			l.mu.Unlock()
			return err // the next call renews from this version
		} else if gerr != nil && !apierrors.IsNotFound(gerr) {
			return gerr
		}
		err = ErrLeaseLost
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	switch {
	case err == nil:
		l.cur, l.sent = next, at
		return nil
	case errors.Is(err, ErrLeaseLost) || apierrors.IsNotFound(err):
		l.lost = true
		return ErrLeaseLost
	}
	return err
}

// Stop ends the lease in order: the caller has stopped answering and writing for
// every shard, so the leader need not wait.
func (l *Lease) Stop(ctx context.Context) error {
	l.mu.Lock()
	l.lost = true
	key := client.ObjectKeyFromObject(l.cur)
	l.mu.Unlock()
	// A renewal still on its way, or the leader, may write in between.
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cur coordv1.Lease
		if err := l.c.Get(ctx, key, &cur); err != nil {
			return client.IgnoreNotFound(err)
		}
		return client.IgnoreNotFound(end(ctx, l.c, &cur, true))
	})
}

func ended(l *coordv1.Lease) bool   { return l.Annotations[annEnded] != "" }
func stopped(l *coordv1.Lease) bool { return ended(l) && l.Annotations[annStopped] != "" }

// end marks the lease as over, if it is still the version in l.
func end(ctx context.Context, c client.Client, l *coordv1.Lease, ownerStopped bool) error {
	l = l.DeepCopy()
	if l.Annotations == nil {
		l.Annotations = map[string]string{}
	}
	l.Annotations[annEnded] = "true"
	if ownerStopped {
		l.Annotations[annStopped] = "true"
	}
	return c.Update(ctx, l)
}

func answersOf(l *coordv1.Lease) map[int]bool {
	out := map[int]bool{}
	for _, p := range strings.Split(l.Annotations[annAnswers], ",") {
		if s, err := strconv.Atoi(p); err == nil && s >= 0 && s < Count {
			out[s] = true
		}
	}
	return out
}
