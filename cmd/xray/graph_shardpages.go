package main

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/cellstore"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/httpguard"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/hub"
	"github.com/triageagent-dev/x-ray/v2/internal/shard"
)

// The web UI over several replicas (ADR-073, phase 3): a sign-in counts on all of
// them, a page about a tenant's memory comes from a replica that holds it, and the
// live feed shows what happens on the others too.

const (
	frameShardPage    = "shard-page"    // a passedPage
	frameShardSession = "shard-session" // a []httpguard.Record
	frameShardHit     = "shard-hit"     // a hub.HitEvent
	frameShardChange  = "shard-change"  // a hub.ChangeEvent
)

// pageMax bounds a page from another replica once it is unpacked.
const pageMax = 64 << 20

// pageFor is how long a page looks for a replica that can answer it.
var pageFor = 8 * time.Second

// passedPage is a read of the UI on its way to another replica. The credential is
// checked again there: a token, or the id of a browser session.
type passedPage struct {
	To         string `json:"to"`
	Path       string `json:"path"`
	Query      string `json:"query"`
	Credential string `json:"credential"`
	Session    bool   `json:"session,omitempty"`
}

type shardPages struct {
	s        *shardRouter
	sessions *httpguard.Sessions
	reg      *engine.Registry
	local    atomic.Pointer[http.Handler] // the UI's own routes; set by wrap
}

func newShardPages(s *shardRouter, sessions *httpguard.Sessions, reg *engine.Registry) *shardPages {
	p := &shardPages{s: s, sessions: sessions, reg: reg}
	m := s.mesh
	m.HandleRequest(frameShardPage, func(_ string, data json.RawMessage) any {
		var q passedPage
		if json.Unmarshal(data, &q) != nil {
			return refused
		}
		ctx, cancel := context.WithTimeout(context.Background(), readFor)
		defer cancel()
		return p.receive(ctx, q)
	})
	m.Handle(frameShardSession, func(_ string, data json.RawMessage) {
		var rs []httpguard.Record
		if json.Unmarshal(data, &rs) == nil {
			for _, r := range rs {
				sessions.Merge(r)
			}
		}
	})
	// The browser's next request may go to any replica, so it gets its cookie when the
	// others know the session. One that does not answer hears of it when it connects.
	sessions.Share(func(r httpguard.Record) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		m.BroadcastWait(ctx, frameShardSession, []httpguard.Record{r})
	})
	m.OnConnect(func(send func(kind string, v any)) {
		for rs := range slices.Chunk(sessions.Records(), 500) {
			send(frameShardSession, rs)
		}
	})
	p.relayFeed()
	return p
}

// relayFeed tells the other replicas what happens here. A search happens on one
// replica. A change comes to every holder of the shard, and only its primary tells
// the ones that do not hold it.
func (p *shardPages) relayFeed() {
	m, rep := p.s.mesh, p.s.rep
	shardOfChange := func(e hub.ChangeEvent) (int, bool) {
		if len(e.Paths) == 0 {
			return 0, false
		}
		label := hub.LabelOf(e.Paths[0])
		_, owned := engine.LabelTenant(label)
		return cellstore.ShardOf(label), owned
	}
	hub.Relay(func(event any) {
		switch e := event.(type) {
		case hub.HitEvent:
			m.Broadcast(frameShardHit, e)
		case hub.ChangeEvent:
			if s, owned := shardOfChange(e); owned && rep.Writes(s) {
				m.Broadcast(frameShardChange, e)
			}
		}
	})
	m.Handle(frameShardHit, func(_ string, data json.RawMessage) {
		var e hub.HitEvent
		if json.Unmarshal(data, &e) == nil {
			hub.Deliver(e)
		}
	})
	m.Handle(frameShardChange, func(_ string, data json.RawMessage) {
		var e hub.ChangeEvent
		if json.Unmarshal(data, &e) != nil {
			return
		}
		if s, owned := shardOfChange(e); owned && !rep.Holds(s) {
			hub.Deliver(e)
		}
	})
}

// labelOfPage is the map a page is about, "" when it names none.
func labelOfPage(path string, q url.Values, a access.Agent) string {
	switch path {
	case "/graph", "/search":
		label := q.Get("project")
		if label == "" && len(a.Tenants) == 1 && a.Tenants[0] != "*" {
			label = engine.TenantMapLabel(a.Tenants[0]) // the shared maps are there as well
		}
		return label
	case "/node":
		if qn := q.Get("qn"); strings.Contains(qn, "//") {
			return hub.LabelOf(qn)
		}
	}
	return ""
}

// wrap has next answer the pages this replica can, and others the rest. It stands
// behind the sign-in, so the request carries its agent.
func (p *shardPages) wrap(next http.Handler) http.Handler {
	p.local.Store(&next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a, ok := agentFrom(r.Context())
		if !ok || r.Method != http.MethodGet {
			next.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == "/projects" {
			writeJSON(w, p.projects(r, a))
			return
		}
		tenant, owned := engine.LabelTenant(labelOfPage(r.URL.Path, r.URL.Query(), a))
		if !owned || !a.Allows(tenant) {
			next.ServeHTTP(w, r)
			return
		}
		sh := cellstore.ShardOf(engine.TenantMapLabel(tenant))
		for start := time.Now(); time.Since(start) < pageFor && r.Context().Err() == nil; {
			if p.s.rep.Serves(sh) {
				next.ServeHTTP(w, r)
				return
			}
			for _, id := range p.s.others(sh, false) {
				if out, ok := p.pass(r, id); ok {
					w.Header().Set("Content-Type", out.Type)
					w.WriteHeader(out.Status)
					_, _ = w.Write(out.Body)
					return
				}
			}
			select {
			case <-r.Context().Done():
			case <-time.After(findAgain):
			}
		}
		http.Error(w, "no replica can show this memory at the moment", http.StatusServiceUnavailable)
	})
}

func (p *shardPages) pass(r *http.Request, id string) (reply, bool) {
	q := passedPage{To: id, Path: r.URL.Path, Query: r.URL.RawQuery}
	if tok, bearer := httpguard.Bearer(r); bearer {
		q.Credential = tok
	} else if c, err := r.Cookie(httpguard.SessionCookie); err == nil {
		q.Credential, q.Session = c.Value, true
	}
	ctx, cancel := context.WithTimeout(r.Context(), readFor)
	defer cancel()
	var out reply
	if err := p.s.mesh.Request(ctx, shard.PodOf(id), frameShardPage, q, &out); err != nil || out.Refused {
		return out, false
	}
	z, err := gzip.NewReader(bytes.NewReader(out.Body))
	if err != nil {
		return out, false
	}
	out.Body, err = io.ReadAll(io.LimitReader(z, pageMax+1))
	return out, err == nil && len(out.Body) <= pageMax
}

// receive answers a page for another replica, as the agent whose credential came
// with it.
func (p *shardPages) receive(ctx context.Context, q passedPage) reply {
	local := p.local.Load()
	if q.To != p.s.rep.ID() || local == nil {
		return refused
	}
	var a access.Agent
	var ok bool
	if !q.Session {
		a, ok = p.s.svc.Authenticate(ctx, q.Credential)
	} else if ses, live := p.sessions.Find(q.Credential); live {
		a, ok = p.s.svc.ByHash(ctx, ses.Subject)
	}
	vals, err := url.ParseQuery(q.Query)
	if !ok || err != nil {
		return refused
	}
	r, err := http.NewRequestWithContext(withAgent(ctx, a), http.MethodGet, (&url.URL{Path: q.Path, RawQuery: q.Query}).String(), nil)
	if err != nil {
		return refused
	}
	rec := httptest.NewRecorder()
	if q.Path == "/projects" {
		writeJSON(rec, p.written(r))
	} else {
		tenant, owned := engine.LabelTenant(labelOfPage(q.Path, vals, a))
		sh := cellstore.ShardOf(engine.TenantMapLabel(tenant))
		if !owned || !a.Allows(tenant) || !p.s.rep.Serves(sh) {
			return refused
		}
		(*local).ServeHTTP(rec, r)
		if !p.s.rep.Serves(sh) {
			return refused // the shard may have been dropped while it was read
		}
	}
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	_, _ = z.Write(rec.Body.Bytes())
	_ = z.Close()
	if b.Len() > passMax || rec.Body.Len() > pageMax {
		b.Reset()
		z.Reset(&b)
		_, _ = z.Write([]byte("this memory is too large to be shown from another replica"))
		_ = z.Close()
		return reply{Status: http.StatusRequestEntityTooLarge, Type: "text/plain; charset=utf-8", Body: b.Bytes()}
	}
	return reply{Status: rec.Code, Type: rec.Header().Get("Content-Type"), Body: b.Bytes()}
}

// written are the tenants' maps this replica writes, as far as the agent may see
// them. Each has one primary, so nothing is named twice or left out.
func (p *shardPages) written(r *http.Request) []engine.ProjectInfo {
	visible := pageVisibility(r, engine.TenantVisibility(""))
	return p.reg.ProjectListWhere(func(label string) bool {
		_, owned := engine.LabelTenant(label)
		return owned && (visible == nil || visible(label)) && p.s.rep.Writes(cellstore.ShardOf(label))
	})
}

// projects is what the agent may see on all replicas: what this one has, and what
// the primaries of the other shards have. One that does not answer is left out.
func (p *shardPages) projects(r *http.Request, a access.Agent) []engine.ProjectInfo {
	out := p.reg.ProjectListWhere(pageVisibility(r, engine.TenantVisibility("")))
	me := p.s.rep.ID()
	ask := map[string]bool{}
	for sh := range shard.Count {
		if h := p.s.rep.Holders(sh); h.Primary != "" && h.Primary != me && !p.s.rep.Serves(sh) {
			ask[h.Primary] = true
		}
	}
	if len(a.Tenants) == 0 {
		return out
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for id := range ask {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, ok := p.pass(r, id)
			var more []engine.ProjectInfo
			if !ok || json.Unmarshal(got.Body, &more) != nil {
				return
			}
			mu.Lock()
			out = append(out, more...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	slices.SortFunc(out, func(a, b engine.ProjectInfo) int { return cmp.Compare(a.Label, b.Label) })
	return slices.CompactFunc(out, func(a, b engine.ProjectInfo) bool { return a.Label == b.Label })
}
