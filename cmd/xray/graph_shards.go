package main

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"time"

	"github.com/mark3labs/mcp-go/server"
	"github.com/rs/zerolog"
	"k8s.io/client-go/rest"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/cellstore"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/httpguard"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/limits"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
	"github.com/triageagent-dev/x-ray/v2/internal/shard"
	"github.com/triageagent-dev/x-ray/v2/pkg/leaderlease"
	"github.com/triageagent-dev/x-ray/v2/pkg/mesh"
)

// Several replicas behind one address (ADR-073, section 3). Any of them takes a
// tenant's request. It answers when it holds the tenant's shard, and passes the
// request to a replica that does when it does not. Only the mesh carries that.

const (
	frameShardAsk   = "shard-ask"    // a shard.Question
	frameShardMCP   = "shard-mcp"    // a passedOn
	frameShardAsked = "shard-wanted" // a wantedWrite: does its caller still wait?

	// passMax bounds a request and an answer that are passed on, below the mesh's
	// limit for a frame after base64.
	passMax = 2 << 20
)

// How long a request looks for somebody to serve it.
var (
	findFor   = 40 * time.Second // a write: a primary that died is replaced within that
	searchFor = 10 * time.Second // a search: only a replica that is cut off finds nobody for so long
	staleFrom = 3 * time.Second  // a search takes an answer that may be out of date after that
	passFor   = 50 * time.Second // a write on another replica: longer than it may take there
	readFor   = 10 * time.Second // a search on another replica, before the next one is asked
	findAgain = 100 * time.Millisecond
	wantedFor = 2 * time.Second        // for the question whether a write is still wanted
	askNext   = 300 * time.Millisecond // a search without an answer goes to the next holder as well
)

// passedOn is a request on its way to another replica: these fields and nothing
// else of what the caller sent. The credential is checked again there.
type passedOn struct {
	To         string `json:"to"`
	Tenant     string `json:"tenant"`
	Credential string `json:"credential"`
	Write      bool   `json:"write,omitempty"`
	Stale      bool   `json:"stale,omitempty"` // an answer that may be out of date will do
	Body       []byte `json:"body"`
	// ID names a write among those of the replica that passes it on, which is asked
	// for it before anything is written (cellstore.WithWanted).
	ID string `json:"id,omitempty"`
}

type reply struct {
	Refused bool   `json:"refused,omitempty"` // nothing was done: this replica does not hold the shard, or does not know the caller yet
	Status  int    `json:"status,omitempty"`
	Type    string `json:"type,omitempty"`
	Body    []byte `json:"body,omitempty"`

	last bool // this replica can do nothing for the caller: the next request should go to another
}

var refused = reply{Refused: true}

// shardRouter serves tenants' requests over all replicas.
type shardRouter struct {
	rep    *shard.Replica
	mesh   *mesh.Mesh
	svc    *access.Service
	local  func(access.Tenant) http.Handler // this replica's own MCP handler of a tenant
	limits *limits.Tenants
	logger zerolog.Logger

	mu   sync.Mutex
	send func(context.Context, passedOn) (reply, error) // pass, or a test's
	open map[string]bool                                // writes passed on whose caller waits
	busy map[string]int                                 // replica → requests this one has passed to it and waits for
}

func newShardRouter(rep *shard.Replica, m *mesh.Mesh, svc *access.Service, local func(access.Tenant) http.Handler, l *limits.Tenants, logger zerolog.Logger) *shardRouter {
	s := &shardRouter{rep: rep, mesh: m, svc: svc, local: local, limits: l, logger: logger, busy: map[string]int{}}
	s.send = s.pass
	s.open = map[string]bool{}
	m.HandleRequest(frameShardAsked, func(_ string, data json.RawMessage) any {
		var id string
		_ = json.Unmarshal(data, &id)
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.open[id]
	})
	m.HandleRequest(frameShardMCP, func(from string, data json.RawMessage) any {
		var p passedOn
		if json.Unmarshal(data, &p) != nil {
			return refused
		}
		ctx, cancel := context.WithTimeout(context.Background(), passFor)
		defer cancel()
		if p.Write {
			if p.ID == "" {
				return refused
			}
			ctx = cellstore.WithWanted(ctx, func(ctx context.Context) bool {
				ctx, cancel := context.WithTimeout(ctx, wantedFor)
				defer cancel()
				var yes bool
				return m.Request(ctx, from, frameShardAsked, p.ID, &yes) == nil && yes
			})
		}
		return s.receive(ctx, p)
	})
	return s
}

// shardPeers lets the shard protocol ask over the mesh. A replica's name on the
// mesh is its pod's; the id in the question says which life of it is meant.
type shardPeers struct{ m *mesh.Mesh }

func (p shardPeers) Ask(ctx context.Context, q shard.Question) (a shard.Answer, err error) {
	err = p.m.Request(ctx, shard.PodOf(q.To), frameShardAsk, q, &a)
	return a, err
}

func answerShardQuestions(m *mesh.Mesh, rep *shard.Replica) {
	m.HandleRequest(frameShardAsk, func(origin string, data json.RawMessage) any {
		var q shard.Question
		if json.Unmarshal(data, &q) != nil || shard.PodOf(q.From) != origin {
			return shard.Answer{}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return rep.Answer(ctx, q)
	})
}

// call is what the router needs to know of an MCP request.
type call struct {
	id   json.RawMessage
	kind callKind
}

type callKind int

const (
	callAny   callKind = iota // touches no notes: any replica answers it
	callRead                  // needs a replica that answers searches for the shard
	callWrite                 // needs the primary
)

func parseCall(body []byte) call {
	var m struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
		Params struct {
			Name string `json:"name"`
		} `json:"params"`
	}
	if json.Unmarshal(body, &m) != nil || m.Method != "tools/call" {
		return call{}
	}
	if mcpserver.WritesNotes(m.Params.Name) {
		return call{id: m.ID, kind: callWrite}
	}
	return call{id: m.ID, kind: callRead}
}

// serve answers a request of a caller that is signed in and may use tenant.
func (s *shardRouter) serve(w http.ResponseWriter, r *http.Request, tenant access.Tenant, credential string) {
	if r.Method != http.MethodPost {
		s.local(tenant).ServeHTTP(w, r)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, passMax))
	if err != nil {
		http.Error(w, "the request is too large", http.StatusRequestEntityTooLarge)
		return
	}
	c := parseCall(body)
	if c.kind == callAny {
		r.Body = io.NopCloser(bytes.NewReader(body))
		s.local(tenant).ServeHTTP(w, r)
		return
	}
	out := s.find(r.Context(), tenant, credential, body, c)
	if out.Type != "" {
		w.Header().Set("Content-Type", out.Type)
	}
	if out.last {
		w.Header().Set("Connection", "close") // a Service chooses a replica for a connection, not for a request
	}
	w.WriteHeader(out.Status)
	_, _ = w.Write(out.Body)
}

// find has the request answered by a replica that can: this one, or another. While
// the shard moves it asks again. A write that may have been done is never sent twice.
func (s *shardRouter) find(ctx context.Context, tenant access.Tenant, credential string, body []byte, c call) reply {
	ctx, cancel := context.WithTimeout(ctx, findFor+passFor)
	defer cancel()
	sh := cellstore.ShardOf(engine.TenantMapLabel(tenant.Key))
	write := c.kind == callWrite
	within := searchFor
	if write {
		within = findFor
	}
	for start := time.Now(); time.Since(start) < within && ctx.Err() == nil; {
		stale := !write && time.Since(start) > staleFrom
		if write && time.Since(start) > staleFrom && !s.rep.Ready() {
			break // cut off itself: another replica can do it, and nothing was sent
		}
		if out := s.here(ctx, tenant, body, sh, write, stale); !out.Refused {
			return out
		}
		p := passedOn{Tenant: tenant.Key, Credential: credential, Write: write, Stale: stale, Body: body}
		if !write {
			if out, ok := s.search(ctx, s.others(sh, false), p); ok {
				return out
			}
		}
		for _, id := range s.others(sh, true) {
			if !write {
				break
			}
			p.To = id
			out, err := s.passWrite(ctx, sh, p)
			if err == nil && !out.Refused {
				return out
			}
			if err != nil && !errors.Is(err, mesh.ErrNoPeer) && !errors.Is(err, mesh.ErrNotSent) {
				s.logger.Warn().Err(err).Str("replica", id).Msg("shards: no answer to a write that was passed on")
				return toolError(c.id, cellstore.ErrMaybeSaved.Error()+": the replica that writes this memory did not answer. Look with recall, or save it again under the same name.")
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(findAgain):
		}
	}
	text := "no replica can answer for this memory at the moment. Try again."
	if write {
		text = cellstore.ErrNotSaved.Error() + ": no replica can write this memory at the moment. Try again."
	}
	out := toolError(c.id, text)
	out.last = true
	return out
}

// search asks the replicas ids one after another, the next one as soon as the last has
// not answered for askNext, and takes the first answer: a replica that died without a
// word costs a search no more than that.
func (s *shardRouter) search(ctx context.Context, ids []string, p passedOn) (reply, bool) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	got := make(chan reply, len(ids))
	open := 0
	for next := 0; next < len(ids) || open > 0; {
		var more <-chan time.Time
		if next < len(ids) {
			q := p
			q.To = ids[next]
			next++
			open++
			go func() {
				out, err := s.send(ctx, q)
				if err != nil {
					out = refused
				}
				got <- out
			}()
		}
		if next < len(ids) {
			more = time.After(askNext)
		}
		select {
		case out := <-got:
			open--
			if !out.Refused {
				return out, true
			}
		case <-more:
		case <-ctx.Done():
			return reply{}, false
		}
	}
	return reply{}, false
}

// passWrite passes a write to the primary of shard sh and waits for its answer for as
// long as it is the primary, and this replica is not cut off: after that none can come
// that says it is saved.
func (s *shardRouter) passWrite(ctx context.Context, sh int, p passedOn) (reply, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	p.ID = rand.Text()
	s.mu.Lock()
	s.open[p.ID] = true
	s.mu.Unlock()
	defer func() { // before the caller hears anything: from here on it is not to be done any more
		s.mu.Lock()
		delete(s.open, p.ID)
		s.mu.Unlock()
	}()
	go func() {
		for ctx.Err() == nil {
			if s.rep.Holders(sh).Primary != p.To || !s.rep.Ready() {
				// It may just have handed over, with this write done: its answer is on its way.
				select {
				case <-ctx.Done():
				case <-time.After(time.Second):
					cancel()
				}
				return
			}
			select {
			case <-ctx.Done():
			case <-time.After(findAgain):
			}
		}
	}()
	return s.pass(ctx, p)
}

// others are the replicas to ask, the least busy first.
func (s *shardRouter) others(sh int, write bool) []string {
	me, h := s.rep.ID(), s.rep.Holders(sh)
	ids := []string{h.Primary}
	if !write {
		ids = append(ids, h.Readers...)
	}
	ids = slices.DeleteFunc(ids, func(id string) bool { return id == "" || id == me })
	s.mu.Lock()
	defer s.mu.Unlock()
	slices.SortStableFunc(ids, func(a, b string) int { return cmp.Compare(s.busy[a], s.busy[b]) })
	return ids
}

func (s *shardRouter) pass(ctx context.Context, p passedOn) (out reply, err error) {
	s.mu.Lock()
	s.busy[p.To]++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		if s.busy[p.To]--; s.busy[p.To] == 0 {
			delete(s.busy, p.To)
		}
		s.mu.Unlock()
	}()
	within := readFor
	if p.Write {
		within = passFor
	}
	ctx, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	err = s.mesh.Request(ctx, shard.PodOf(p.To), frameShardMCP, p, &out)
	return out, err
}

// receive answers a request another replica passed on, as if the caller had come
// here: the other replica's word for who it is counts for nothing. It never passes
// the request on again.
func (s *shardRouter) receive(ctx context.Context, p passedOn) reply {
	if p.To != s.rep.ID() {
		return refused
	}
	agent, ok := s.svc.Authenticate(ctx, p.Credential)
	if !ok || !agent.Allows(p.Tenant) || !access.ValidTenantKey(p.Tenant) {
		return refused // or this replica has not read of the agent or its grant yet
	}
	tenant, ok := s.svc.Tenant(ctx, p.Tenant)
	if !ok {
		return refused
	}
	c := parseCall(p.Body)
	if c.kind == callAny || (c.kind == callWrite) != p.Write {
		return refused
	}
	return s.here(ctx, tenant, p.Body, cellstore.ShardOf(engine.TenantMapLabel(tenant.Key)), p.Write, p.Stale && !p.Write)
}

// here answers with what this replica holds, or refuses.
func (s *shardRouter) here(ctx context.Context, tenant access.Tenant, body []byte, sh int, write, stale bool) reply {
	can := func() bool { return s.rep.Serves(sh) }
	if write {
		can = func() bool { return s.rep.Writes(sh) }
	}
	fresh := can()
	if !fresh && !(stale && s.rep.Holds(sh)) {
		return refused
	}
	leave, err := s.limits.Enter(ctx, tenant.Key)
	if err != nil {
		return toolError(parseCall(body).id, err.Error())
	}
	defer leave()
	ctx, notPrimary := watchRefusal(limits.WithTenant(ctx, tenant.Key))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "/mcp/t/"+tenant.Key, bytes.NewReader(body))
	if err != nil {
		return refused
	}
	req.Host = "localhost" // the caller's own was checked where it came in (httpguard.Wrap)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	// The handler wants the id of a session and keeps nothing under it. One that was
	// begun on another replica is as good as any.
	req.Header.Set("Mcp-Session-Id", (&server.StatelessGeneratingSessionIdManager{}).Generate())
	rec := httptest.NewRecorder()
	s.local(tenant).ServeHTTP(rec, req)
	if write {
		if notPrimary() {
			return refused // it lost the shard meanwhile, and nothing was saved
		}
	} else if fresh && !can() {
		// The shard may have been dropped while it was searched.
		if !stale || !s.rep.Holds(sh) {
			return refused
		}
		fresh = false
	}
	out := reply{Status: rec.Code, Type: rec.Header().Get("Content-Type"), Body: rec.Body.Bytes()}
	if len(out.Body) > passMax {
		return toolError(parseCall(body).id, "the answer is too large; ask for less")
	}
	if !fresh {
		out.Body, out.Type = markStale(out.Body), "application/json"
	}
	return out
}

const staleNote = "This memory may be out of date: the server cannot check for newer notes at the moment."

// markStale adds staleNote to the result of a tool call. An answer it cannot read is
// replaced: one without the mark would claim to be current.
func markStale(body []byte) []byte {
	var m map[string]json.RawMessage
	var res map[string]json.RawMessage
	var content []json.RawMessage
	if json.Unmarshal(body, &m) != nil || json.Unmarshal(m["result"], &res) != nil || json.Unmarshal(res["content"], &content) != nil {
		return toolError(m["id"], "no replica can answer for this memory at the moment. Try again.").Body
	}
	note, _ := json.Marshal(map[string]string{"type": "text", "text": staleNote})
	res["content"], _ = json.Marshal(append(content, note))
	m["result"], _ = json.Marshal(res)
	out, _ := json.Marshal(m)
	return out
}

// toolError is the answer of a tool call that failed.
func toolError(id json.RawMessage, text string) reply {
	if len(id) == 0 {
		id = json.RawMessage("null")
	}
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{
		"isError": true, "content": []map[string]string{{"type": "text", "text": text}},
	}})
	return reply{Status: http.StatusOK, Type: "application/json", Body: b}
}

type refusalKey struct{}

// watchRefusal returns a context in which shardMemory notes that a write was turned
// down with nothing saved, because this replica is not the primary or could not ask
// whether the write is still wanted: it may be tried again.
func watchRefusal(ctx context.Context) (context.Context, func() bool) {
	var mu sync.Mutex
	hit := false
	set := func() { mu.Lock(); hit = true; mu.Unlock() }
	return context.WithValue(ctx, refusalKey{}, set), func() bool { mu.Lock(); defer mu.Unlock(); return hit }
}

// shardMemory is the Writer as the MCP tools use it, within the limits of the
// tenant.
type shardMemory struct {
	mcpserver.Rememberer
	reg    *engine.Registry
	limits *limits.Tenants
}

func (m shardMemory) allowed(label string, n *mcpserver.Note) error {
	tenant, ok := engine.LabelTenant(label)
	if !ok {
		return fmt.Errorf("%w: only a tenant's memory is kept here", cellstore.ErrNotSaved)
	}
	if n != nil {
		notes, size, had := m.reg.FollowedSize(label, n.Key)
		if had >= 0 { // it replaces a note: that one's place and size are free
			notes, size = notes-1, size-had
		}
		if err := m.limits.Room(notes, size, int64(len(n.Text))); err != nil {
			return fmt.Errorf("%w: %w", cellstore.ErrNotSaved, err)
		}
	}
	if err := m.limits.Write(tenant); err != nil {
		return fmt.Errorf("%w: %w", cellstore.ErrNotSaved, err)
	}
	return nil
}

func turnedDown(ctx context.Context, err error) {
	if (errors.Is(err, shard.ErrNotPrimary) || errors.Is(err, cellstore.ErrNotWanted)) && errors.Is(err, cellstore.ErrNotSaved) {
		if set, ok := ctx.Value(refusalKey{}).(func()); ok {
			set()
		}
	}
}

func (m shardMemory) Remember(ctx context.Context, label string, n mcpserver.Note) (mcpserver.Remembered, error) {
	if err := m.allowed(label, &n); err != nil {
		return mcpserver.Remembered{}, err
	}
	out, err := m.Rememberer.Remember(ctx, label, n)
	turnedDown(ctx, err)
	return out, err
}

func (m shardMemory) Forget(ctx context.Context, label, qn string) (mcpserver.Forgotten, error) {
	if err := m.allowed(label, nil); err != nil {
		return mcpserver.Forgotten{}, err
	}
	out, err := m.Rememberer.Forget(ctx, label, qn)
	turnedDown(ctx, err)
	return out, err
}

func (m shardMemory) ForgetKey(ctx context.Context, label, key string) (mcpserver.Forgotten, error) {
	if err := m.allowed(label, nil); err != nil {
		return mcpserver.Forgotten{}, err
	}
	out, err := m.Rememberer.ForgetKey(ctx, label, key)
	turnedDown(ctx, err)
	return out, err
}

// shardConfig is what serve-snapshots needs to share its tenants with others.
type shardConfig struct {
	rest      *rest.Config
	namespace string
	pod       string
	readers   int
	mesh      *mesh.Mesh
	limits    limits.Limits
	sessions  *httpguard.Sessions
}

// joinShards makes this process a replica: it holds a part of the tenants, writes
// what it is the primary of, and answers for the rest through the others. stop gives
// its shards back and waits until that is done.
func joinShards(ctx context.Context, cfg shardConfig, reg *engine.Registry, svc *access.Service, notes *cellstore.Notes, router *tenantRouter, logger zerolog.Logger) (stop func(), err error) {
	st, err := shard.Connect(cfg.rest, cfg.namespace)
	if err != nil {
		return nil, err
	}
	f, err := cellstore.ConnectFollower(cfg.rest, cfg.namespace, reg, logger)
	if err != nil {
		return nil, err
	}
	elect := leaderlease.New(leaderlease.Config{RestConfig: cfg.rest, Namespace: cfg.namespace, Name: "xray-shards-leader", Logger: logger})
	return shareTenants(ctx, cfg, st, f, elect.IsLeader, elect.Start, reg, svc, notes, router, logger), nil
}

func shareTenants(ctx context.Context, cfg shardConfig, st shard.Store, f *cellstore.Follower, leads func() bool, campaign func(context.Context) error,
	reg *engine.Registry, svc *access.Service, notes *cellstore.Notes, router *tenantRouter, logger zerolog.Logger) (stop func()) {
	rep := &shard.Replica{Store: st, Pod: cfg.pod, Shards: f, Peers: shardPeers{cfg.mesh}, Logger: logger}
	w := cellstore.NewWriter(f, rep)
	l := limits.New(cfg.limits)
	router.memory = shardMemory{Rememberer: w, reg: reg, limits: l}
	router.shards = newShardRouter(rep, cfg.mesh, svc, router.handlerFor, l, logger)
	answerShardQuestions(cfg.mesh, rep)
	router.pages = newShardPages(router.shards, cfg.sessions, reg)

	ctx, cancel := context.WithCancel(ctx)
	meshCtx, meshStop := context.WithCancel(context.WithoutCancel(ctx))
	var wg sync.WaitGroup
	run := func(f func()) { wg.Add(1); go func() { defer wg.Done(); f() }() }
	var meshDone sync.WaitGroup
	meshDone.Add(1)
	go func() {
		defer meshDone.Done()
		if err := cfg.mesh.Start(meshCtx); err != nil && meshCtx.Err() == nil {
			logger.Error().Err(err).Msg("shards: the replica mesh stopped")
		}
	}()
	run(func() { _ = campaign(ctx) })
	run(func() { rep.Run(ctx) })
	run(func() { (&shard.Leader{Store: st, Readers: cfg.readers, MaxMoves: 4}).Run(ctx, leads, logger) })
	run(func() { tendShards(ctx, rep, w, reg, svc, notes, logger) })
	return func() { // the mesh goes last: a primary asks over it whom to hand over to
		cancel()
		wg.Wait()
		meshStop()
		meshDone.Wait()
	}
}

// tendShards does what must be done once for a shard, on its primary: expired notes
// go, notes of another model are embedded, and the memory of a deleted tenant is
// removed.
func tendShards(ctx context.Context, rep *shard.Replica, w *cellstore.Writer, reg *engine.Registry, svc *access.Service, notes *cellstore.Notes, logger zerolog.Logger) {
	ctx = limits.Background(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(10 * time.Minute):
		}
		for s := range shard.Count {
			if err := w.Tend(ctx, s, time.Now()); err != nil && ctx.Err() == nil {
				logger.Warn().Err(err).Int("shard", s).Msg("shards: not everything was tidied, tried again later")
			}
		}
		// The notes' maps first and the tenants after: a tenant is stored before its
		// first note, so a map whose tenant is missing then is one of a deleted tenant.
		labels := reg.Labels()
		if err := svc.Load(ctx); err != nil {
			continue
		}
		for _, label := range labels {
			key, owned := engine.LabelTenant(label)
			if !owned || !rep.Writes(cellstore.ShardOf(label)) {
				continue
			}
			if _, live := svc.Tenant(ctx, key); live {
				continue
			}
			// Not through the Writer: nobody waits for a confirmation, and the tenant is
			// gone, so no replica takes a write for it any more. The marks it leaves stop
			// one that is still on its way.
			if err := notes.Delete(ctx, label); err != nil {
				logger.Warn().Err(err).Msg("shards: the memory of a deleted tenant is not removed yet")
			}
		}
	}
}
