package limits

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTenants_OneAtItsLimitDoesNotHoldUpAnother(t *testing.T) {
	l := New(Limits{AtOnce: 2, WritesPerMinute: 3})
	l.Wait = 20 * time.Millisecond
	at := time.Unix(0, 0)
	l.Now = func() time.Time { return at }
	ctx := context.Background()
	a, err := l.Enter(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Enter(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Enter(ctx, "a"); !errors.Is(err, ErrLimit) {
		t.Fatalf("a third request at once: %v", err)
	}
	if _, err := l.Enter(ctx, "b"); err != nil {
		t.Fatalf("another tenant: %v", err)
	}
	a()
	if _, err := l.Enter(ctx, "a"); err != nil {
		t.Fatalf("after one ended: %v", err)
	}
	for range 3 {
		if err := l.Write("a"); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Write("a"); !errors.Is(err, ErrLimit) {
		t.Fatalf("a fourth write in a minute: %v", err)
	}
	if err := l.Write("b"); err != nil {
		t.Fatal(err)
	}
	at = at.Add(20 * time.Second)
	if err := l.Write("a"); err != nil {
		t.Fatalf("a third of a minute later: %v", err)
	}
}

func TestTenants_RoomIsBoundedByNumberAndSize(t *testing.T) {
	l := New(Limits{Notes: 2, Bytes: 100})
	if l.Room(1, 50, 50) != nil || !errors.Is(l.Room(2, 0, 1), ErrLimit) || !errors.Is(l.Room(1, 50, 51), ErrLimit) || New(Limits{}).Room(1<<30, 1<<50, 1) != nil {
		t.Fatal("room")
	}
}

// slowEmbedder does one thing at a time and records the order.
type slowEmbedder struct {
	mu   sync.Mutex
	got  []string
	gate chan struct{}
}

func (s *slowEmbedder) do(what string) {
	<-s.gate
	s.mu.Lock()
	s.got = append(s.got, what)
	s.mu.Unlock()
}
func (s *slowEmbedder) EmbedQuery(_ context.Context, t string) ([]float32, error) {
	s.do(t)
	return []float32{1}, nil
}
func (s *slowEmbedder) EmbedBatch(_ context.Context, ts []string) ([][]float32, error) {
	s.do(strings.Join(ts, "+"))
	return make([][]float32, len(ts)), nil
}

func waiting(q *Queue) (n int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for c := range q.wait {
		for _, w := range q.wait[c] {
			n += len(w)
		}
	}
	return n
}

func taken(q *Queue) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.free == 0
}

// A search goes before a write and a write before background work, whenever they
// came; tenants of one kind take turns.
func TestQueue_SearchesFirstAndTenantsInTurn(t *testing.T) {
	e := &slowEmbedder{gate: make(chan struct{})}
	q := NewQueue(e, 1)
	var wg sync.WaitGroup
	n := 0
	add := func(f func()) {
		wg.Add(1)
		go func() { defer wg.Done(); f() }()
		for waiting(q) != n || !taken(q) { // the first one has the embedder, each other one waits
			time.Sleep(time.Millisecond)
		}
		n++
	}
	ten := func(who string) context.Context { return WithTenant(context.Background(), who) }
	batch := func(ctx context.Context, ts ...string) func() { return func() { _, _ = q.EmbedBatch(ctx, ts) } }
	add(batch(ten("x"), "first")) // it has the embedder; the rest waits
	add(batch(Background(ten("x")), "bg"))
	add(batch(ten("a"), "a1"))
	add(batch(ten("a"), "a2"))
	add(batch(ten("a"), "a3"))
	add(batch(ten("b"), "b1"))
	add(func() { _, _ = q.EmbedQuery(ten("c"), "search") })
	close(e.gate)
	wg.Wait()
	if want := []string{"first", "search", "a1", "b1", "a2", "a3", "bg"}; !slices.Equal(e.got, want) {
		t.Fatalf("%v, want %v", e.got, want)
	}
}

func TestQueue_BackgroundWorkIsCutInPiecesAndAGivenUpPlaceIsFreed(t *testing.T) {
	e := &slowEmbedder{gate: make(chan struct{}, 100)}
	q := NewQueue(e, 1)
	for range 100 {
		e.gate <- struct{}{}
	}
	if v, err := q.EmbedBatch(Background(context.Background()), make([]string, 20)); err != nil || len(v) != 20 || len(e.got) != 3 {
		t.Fatal(len(v), err, len(e.got))
	}
	q.free = 0 // somebody has the place
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, err := q.EmbedQuery(ctx, "x"); err == nil || waiting(q) != 0 {
		t.Fatal("it still waits")
	}
	q.release()
	if _, err := q.EmbedQuery(context.Background(), "y"); err != nil {
		t.Fatal(err)
	}
}
