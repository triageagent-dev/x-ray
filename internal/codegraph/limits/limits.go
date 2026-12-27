// Package limits keeps one tenant from slowing the others (ADR-073, section 6): how
// many requests a tenant may have at once, how often it may write, how much it may
// keep, and whose text the embedder takes next.
package limits

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrLimit is a request turned down because its tenant is at one of its limits.
var ErrLimit = errors.New("limit reached")

// Limits are what one tenant may use on the replica that serves it; 0 is no limit.
type Limits struct {
	AtOnce          int // requests
	WritesPerMinute int
	Notes           int
	Bytes           int64 // of the notes' texts
}

// Tenants counts what tenants use.
type Tenants struct {
	L    Limits
	Wait time.Duration // how long a request waits for its turn
	Now  func() time.Time

	mu sync.Mutex
	m  map[string]*tenant
}

type tenant struct {
	slots  chan struct{}
	users  int
	tokens float64 // writes it may make now
	at     time.Time
}

// New returns counters for l.
func New(l Limits) *Tenants {
	return &Tenants{L: l, Wait: 5 * time.Second, Now: time.Now, m: map[string]*tenant{}}
}

func (t *Tenants) get(key string) *tenant { // with mu held
	e := t.m[key]
	if e == nil {
		// Those that would start from the same state anew are not kept.
		for k, o := range t.m {
			if o.users == 0 && t.Now().Sub(o.at) > time.Minute {
				delete(t.m, k)
			}
		}
		e = &tenant{slots: make(chan struct{}, max(1, t.L.AtOnce)), tokens: float64(t.L.WritesPerMinute), at: t.Now()}
		t.m[key] = e
	}
	return e
}

// Enter takes a place among the tenant's requests, waiting for one a moment.
func (t *Tenants) Enter(ctx context.Context, key string) (leave func(), err error) {
	if t.L.AtOnce <= 0 {
		return func() {}, nil
	}
	t.mu.Lock()
	e := t.get(key)
	e.users++
	t.mu.Unlock()
	done := func() {
		t.mu.Lock()
		e.users--
		t.mu.Unlock()
	}
	timer := time.NewTimer(t.Wait)
	defer timer.Stop()
	select {
	case e.slots <- struct{}{}:
		return func() { <-e.slots; done() }, nil
	case <-ctx.Done():
		done()
		return nil, ctx.Err()
	case <-timer.C:
		done()
		return nil, fmt.Errorf("%w: %d requests for this memory are being served already. Try again in a moment", ErrLimit, t.L.AtOnce)
	}
}

// Write counts one write.
func (t *Tenants) Write(key string) error {
	if t.L.WritesPerMinute <= 0 {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	e, now := t.get(key), t.Now()
	full := float64(t.L.WritesPerMinute)
	e.tokens = min(full, e.tokens+now.Sub(e.at).Minutes()*full)
	e.at = now
	if e.tokens < 1 {
		return fmt.Errorf("%w: %d writes a minute for one memory. Try again in a moment", ErrLimit, t.L.WritesPerMinute)
	}
	e.tokens--
	return nil
}

// Room reports whether a memory that holds notes of size bytes may get one more of
// add bytes.
func (t *Tenants) Room(notes int, size, add int64) error {
	if t.L.Notes > 0 && notes >= t.L.Notes {
		return fmt.Errorf("%w: this memory holds %d notes, which is the most it may. Forget some first", ErrLimit, notes)
	}
	if t.L.Bytes > 0 && size+add > t.L.Bytes {
		return fmt.Errorf("%w: this memory may hold %d KB of text. Forget some notes first", ErrLimit, t.L.Bytes>>10)
	}
	return nil
}
