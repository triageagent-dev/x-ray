package limits

import (
	"context"
	"sync"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/embedder"
)

// Embedder is what the queue stands in front of (index.Embedder).
type Embedder interface {
	EmbedBatch(ctx context.Context, texts []string) ([][]float32, error)
	EmbedQuery(ctx context.Context, text string) ([]float32, error)
}

type class int

const (
	search class = iota
	write
	background
	classes
)

// backgroundBatch is how many texts of background work go to the embedder at once:
// a search waits for no more than that.
const backgroundBatch = 8

// Queue lets an embedder work on a few requests at once and chooses the next: a
// search before a write, a write before background work, and among requests of one
// kind the tenants in turn.
type Queue struct {
	in Embedder

	mu    sync.Mutex
	free  int
	wait  [classes]map[string][]chan struct{} // tenant → its requests in order
	order [classes][]string                   // tenants that wait, the next one first
}

// NewQueue lets atOnce requests go to in at a time.
func NewQueue(in Embedder, atOnce int) *Queue {
	q := &Queue{in: in, free: max(1, atOnce)}
	for c := range q.wait {
		q.wait[c] = map[string][]chan struct{}{}
	}
	return q
}

type tenantKey struct{}
type backgroundKey struct{}

// WithTenant names the tenant a request is for.
func WithTenant(ctx context.Context, tenant string) context.Context {
	return context.WithValue(ctx, tenantKey{}, tenant)
}

// Background marks work nobody waits for.
func Background(ctx context.Context) context.Context {
	return context.WithValue(ctx, backgroundKey{}, true)
}

func (q *Queue) acquire(ctx context.Context, c class) error {
	if ctx.Value(backgroundKey{}) != nil {
		c = background
	}
	who, _ := ctx.Value(tenantKey{}).(string)
	q.mu.Lock()
	if q.free > 0 {
		q.free--
		q.mu.Unlock()
		return nil
	}
	ch := make(chan struct{})
	if len(q.wait[c][who]) == 0 {
		q.order[c] = append(q.order[c], who)
	}
	q.wait[c][who] = append(q.wait[c][who], ch)
	q.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, o := range q.wait[c][who] {
		if o == ch {
			q.wait[c][who] = append(q.wait[c][who][:i:i], q.wait[c][who][i+1:]...)
			q.tidy(c, who)
			return ctx.Err()
		}
	}
	q.next() // it was its turn just now: pass that on
	return ctx.Err()
}

func (q *Queue) tidy(c class, who string) {
	if len(q.wait[c][who]) > 0 {
		return
	}
	delete(q.wait[c], who)
	for i, w := range q.order[c] {
		if w == who {
			q.order[c] = append(q.order[c][:i:i], q.order[c][i+1:]...)
			return
		}
	}
}

func (q *Queue) release() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.next()
}

// next gives a free place to whose turn it is; mu is held.
func (q *Queue) next() {
	for c := range q.wait {
		if len(q.order[c]) == 0 {
			continue
		}
		who := q.order[c][0]
		q.order[c] = q.order[c][1:]
		ch := q.wait[c][who][0]
		if q.wait[c][who] = q.wait[c][who][1:]; len(q.wait[c][who]) > 0 {
			q.order[c] = append(q.order[c], who) // to the back
		} else {
			delete(q.wait[c], who)
		}
		close(ch)
		return
	}
	q.free++
}

// EmbedQuery embeds the text of a search.
func (q *Queue) EmbedQuery(ctx context.Context, text string) ([]float32, error) {
	if err := q.acquire(ctx, search); err != nil {
		return nil, err
	}
	defer q.release()
	return q.in.EmbedQuery(ctx, text)
}

// EmbedBatch embeds texts to be stored.
func (q *Queue) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	size := len(texts)
	if ctx.Value(backgroundKey{}) != nil {
		size = backgroundBatch
	}
	out := make([][]float32, 0, len(texts))
	for len(texts) > 0 {
		n := min(size, len(texts))
		vecs, err := q.batch(ctx, texts[:n])
		if err != nil {
			return nil, err
		}
		out, texts = append(out, vecs...), texts[n:]
	}
	return out, nil
}

func (q *Queue) batch(ctx context.Context, texts []string) ([][]float32, error) {
	if err := q.acquire(ctx, write); err != nil {
		return nil, err
	}
	defer q.release()
	return q.in.EmbedBatch(ctx, texts)
}

// Metrics reports the embedder's own counts (index.EmbedStatter).
func (q *Queue) Metrics() embedder.EmbedMetrics {
	if m, ok := q.in.(interface{ Metrics() embedder.EmbedMetrics }); ok {
		return m.Metrics()
	}
	return embedder.EmbedMetrics{}
}
