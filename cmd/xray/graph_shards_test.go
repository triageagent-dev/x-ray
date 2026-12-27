package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	coordv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/cellstore"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/httpguard"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/hub"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/limits"
	"github.com/triageagent-dev/x-ray/v2/internal/kubetest"
	"github.com/triageagent-dev/x-ray/v2/internal/shard"
	"github.com/triageagent-dev/x-ray/v2/pkg/mesh"
	"github.com/triageagent-dev/x-ray/v2/pkg/mesh/meshtest"
)

// cutOff is a replica's way to the API server, which can go.
type cutOff struct {
	client.WithWatch
	down *atomic.Bool
}

var errAPIDown = errors.New("the API server is not reachable")

func (c cutOff) Get(ctx context.Context, k client.ObjectKey, o client.Object, opts ...client.GetOption) error {
	if c.down.Load() {
		return errAPIDown
	}
	return c.WithWatch.Get(ctx, k, o, opts...)
}
func (c cutOff) List(ctx context.Context, l client.ObjectList, opts ...client.ListOption) error {
	if c.down.Load() {
		return errAPIDown
	}
	return c.WithWatch.List(ctx, l, opts...)
}
func (c cutOff) Update(ctx context.Context, o client.Object, opts ...client.UpdateOption) error {
	if c.down.Load() {
		return errAPIDown
	}
	return c.WithWatch.Update(ctx, o, opts...)
}

type shardServer struct {
	url    string
	router *tenantRouter
	reg    *engine.Registry
	mesh   *mesh.Mesh
	stop   func()
}

type shardCluster struct {
	servers []*shardServer
	svc     *access.Service
	down    atomic.Bool
}

func (c *shardCluster) served() bool {
	for s := range shard.Count {
		n, w := 0, 0
		for _, v := range c.servers {
			if v.router.shards.rep.Serves(s) {
				n++
			}
			if v.router.shards.rep.Writes(s) {
				w++
			}
		}
		if n != 2 || w != 1 {
			return false
		}
	}
	return true
}

func newShardCluster(t *testing.T, n int, l limits.Limits) *shardCluster {
	t.Helper()
	t.Cleanup(shard.SpeedUpForTest(10))
	was := []time.Duration{findFor, staleFrom, searchFor}
	findFor, staleFrom, searchFor = 6*time.Second, 1500*time.Millisecond, 6*time.Second
	t.Cleanup(func() { findFor, staleFrom, searchFor = was[0], was[1], was[2] })
	s := runtime.NewScheme()
	if err := errors.Join(mcell.AddToScheme(s), coordv1.AddToScheme(s)); err != nil {
		t.Fatal(err)
	}
	c := &shardCluster{}
	api := cutOff{kubetest.New(s), &c.down}
	ctx := context.Background()
	for i, m := range meshtest.Group(t, n) {
		reg := engine.NewRegistry(limits.NewQueue(hashEmbedder{dims: 16}, 2), engine.EmbedFingerprint{Model: "hash", Dims: 16, MaxInputChars: 8192}, 1, 0, false, zerolog.Nop())
		svc := access.NewService(cellstore.NewAccess(api, "xray"))
		if err := svc.Load(ctx); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			c.svc = svc
		}
		watch, cancel := context.WithCancel(ctx)
		go svc.Watch(watch, 50*time.Millisecond, func() {})
		router := newTenantRouter(svc, reg, nil, "", zerolog.Nop())
		sessions := httpguard.NewSessions(httpguard.SessionTTL)
		cfg := shardConfig{sessions: sessions, namespace: "xray", pod: fmt.Sprint("r", i), readers: 1, mesh: m, limits: l}
		stop := shareTenants(ctx, cfg, shard.ForTest(api, "xray"), cellstore.FollowerForTest(api, "xray", reg, zerolog.Nop()),
			func() bool { return true }, func(context.Context) error { return nil }, reg, svc, cellstore.NewNotes(api, "xray"), router, zerolog.Nop())
		// The routes the UI reads, as buildServeSnapshots has them.
		mux := http.NewServeMux()
		mux.Handle("/mcp/t/", router)
		mux.HandleFunc("/graph", func(w http.ResponseWriter, r *http.Request) {
			res, err := reg.ResolveMap(visibleCtx(r.Context(), pageVisibility(r, nil)), r.URL.Query().Get("project"))
			if err != nil {
				http.Error(w, err.Error(), http.StatusNotFound)
				return
			}
			writeJSON(w, res.Graph.Dump())
		})
		srv := httptest.NewServer(authOnly(svc, sessions, router.pages.wrap(mux)))
		var once atomic.Bool
		v := &shardServer{url: srv.URL, router: router, reg: reg, mesh: m, stop: func() {
			if once.CompareAndSwap(false, true) {
				stop()
			}
		}}
		t.Cleanup(func() { srv.Close(); v.stop(); cancel() })
		c.servers = append(c.servers, v)
	}
	for end := time.Now().Add(30 * time.Second); !c.served(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("not every shard is served")
		}
	}
	return c
}

// tenant makes a tenant and an agent for it, known to every replica.
func (c *shardCluster) tenant(t *testing.T, key string) (token string) {
	t.Helper()
	ctx := context.Background()
	if _, err := c.svc.CreateTenant(ctx, key, key, ""); err != nil {
		t.Fatal(err)
	}
	token, err := c.svc.CreateAgent(ctx, key+"-bot", []string{key}, false, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range c.servers {
		for end := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			if a, ok := v.router.svc.Authenticate(ctx, token); ok && a.Allows(key) {
				break
			}
			if time.Now().After(end) {
				t.Fatal("a replica does not learn of the agent")
			}
		}
	}
	return token
}

func (c *shardCluster) client(t *testing.T, server int, tenant, token string) *mcpClient {
	return &mcpClient{t: t, url: c.servers[server].url + "/mcp/t/" + tenant, token: token}
}

func save(c *mcpClient, name, text string) (string, bool) {
	return c.call("remember", map[string]any{"project": "p", "name": name, "description": "about " + name, "type": "project", "text": text})
}

// An agent may call any replica: what it saves through one it finds through every
// other at once, and forgets through a third. Nobody else finds it.
func TestShards_AnyReplicaServesAnyTenant(t *testing.T) {
	c := newShardCluster(t, 3, limits.Limits{})
	passed := 0
	for i := range 12 {
		key := fmt.Sprint("team", i)
		tok := c.tenant(t, key)
		sh := cellstore.ShardOf(engine.TenantMapLabel(key))
		if !c.servers[i%3].router.shards.rep.Writes(sh) {
			passed++
		}
		if out, bad := save(c.client(t, i%3, key, tok), "deploy", "we deploy "+key+" on fridays"); bad {
			t.Fatalf("remember through %d: %s", i%3, out)
		}
		for j := range 3 {
			out, bad := c.client(t, j, key, tok).call("recall", map[string]any{"query": "when do we deploy"})
			if bad || !strings.Contains(out, "we deploy "+key+" on fridays") {
				t.Fatalf("recall through %d: %s", j, out)
			}
			if strings.Contains(out, staleNote) {
				t.Fatal("a current answer is marked as out of date")
			}
		}
		if i > 0 {
			if code := c.client(t, i%3, "team0", tok).init(); code != 404 {
				t.Fatalf("another tenant's agent got %d", code)
			}
		}
		if out, bad := c.client(t, (i+2)%3, key, tok).call("forget", map[string]any{"project": "p", "name": "deploy"}); bad {
			t.Fatalf("forget: %s", out)
		}
		if out, _ := c.client(t, i%3, key, tok).call("recall", map[string]any{"query": "when do we deploy"}); strings.Contains(out, "on fridays") {
			t.Fatalf("found after it was forgotten: %s", out)
		}
	}
	if passed == 0 {
		t.Fatal("no request had to be passed on: the test shows nothing")
	}
}

// A replica checks what another passes to it as if the caller had come itself.
func TestShards_APassedOnRequestIsCheckedAgain(t *testing.T) {
	c := newShardCluster(t, 2, limits.Limits{})
	tok, other := c.tenant(t, "acme"), c.tenant(t, "evil")
	if out, bad := save(c.client(t, 0, "acme", tok), "secret", "the acme secret"); bad {
		t.Fatal(out)
	}
	body := []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"recall","arguments":{"query":"secret"}}}`)
	writes := []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"forget","arguments":{"project":"p","name":"secret"}}}`)
	to := c.servers[1].router.shards.rep.ID()
	for name, p := range map[string]passedOn{
		"no credential":               {To: to, Tenant: "acme", Body: body},
		"a made-up credential":        {To: to, Tenant: "acme", Credential: "xat_made_up", Body: body},
		"another tenant's credential": {To: to, Tenant: "acme", Credential: other, Body: body},
		"a former life":               {To: "r1-0000000000", Tenant: "acme", Credential: tok, Body: body},
		"a write said to be a search": {To: to, Tenant: "acme", Credential: tok, Body: writes},
		"no tool call":                {To: to, Tenant: "acme", Credential: tok, Body: []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)},
	} {
		var out reply
		if err := c.servers[0].mesh.Request(context.Background(), "r1", frameShardMCP, p, &out); err != nil {
			t.Fatal(err)
		}
		if !out.Refused || len(out.Body) > 0 {
			t.Errorf("%s: %+v %s", name, out, out.Body)
		}
	}
	var out reply
	if err := c.servers[0].mesh.Request(context.Background(), "r1", frameShardMCP, passedOn{To: to, Tenant: "acme", Credential: tok, Body: body}, &out); err != nil || out.Refused || !strings.Contains(string(out.Body), "the acme secret") {
		t.Fatalf("the caller's own request: %v %+v %s", err, out, out.Body)
	}
	// Nobody speaks for another pod in the shard protocol either.
	var a shard.Answer
	q := shard.Question{Kind: shard.AskHave, From: "r7-0000000000", To: "nobody", Shard: 1}
	if err := c.servers[0].mesh.Request(context.Background(), "r1", frameShardAsk, q, &a); err != nil || a.Yes {
		t.Fatal(a, err)
	}
}

// Replicas come to an end while agents work: a search is always answered, and a
// write is either saved or says that it is not sure.
func TestShards_AgentsGoOnWhileReplicasAreReplaced(t *testing.T) {
	c := newShardCluster(t, 4, limits.Limits{})
	tok := c.tenant(t, "acme")
	sh := cellstore.ShardOf(engine.TenantMapLabel("acme"))
	primary := func() int {
		for i, v := range c.servers {
			if v.router.shards.rep.Writes(sh) {
				return i
			}
		}
		return -1
	}
	at := (primary() + 1) % 4 // the replica the agent talks to, which lives on
	cl := c.client(t, at, "acme", tok)
	stops, unsure := 0, 0
	for round := 1; round <= 150; round++ {
		if p := primary(); round%50 == 0 && p >= 0 && p != at {
			stops++
			go c.servers[p].stop()
		}
		want := fmt.Sprint("round ", round)
		out, bad := save(cl, "n", want)
		for bad && strings.Contains(out, cellstore.ErrMaybeSaved.Error()) { // then it is safe to save it again
			unsure++
			out, bad = save(cl, "n", want)
		}
		if bad {
			t.Fatalf("round %d: %s", round, out)
		}
		if out, bad := cl.call("recall", map[string]any{"query": "round"}); bad || !strings.Contains(out, want) || strings.Contains(out, staleNote) {
			t.Fatalf("round %d: %s", round, out)
		}
	}
	if stops == 0 {
		t.Fatal("no replica was stopped: the test shows nothing")
	}
	t.Logf("%d replicas stopped while they wrote the memory, %d writes not sure", stops, unsure)
}

// Without the API server searches go on, marked, and nothing is said to be saved.
func TestShards_WithoutTheAPIServerSearchesGoOnMarked(t *testing.T) {
	c := newShardCluster(t, 3, limits.Limits{})
	tok := c.tenant(t, "acme")
	if out, bad := save(c.client(t, 0, "acme", tok), "n", "still known"); bad {
		t.Fatal(out)
	}
	c.down.Store(true)
	time.Sleep(shard.TrustFor + 100*time.Millisecond)
	for i := range 3 {
		cl := c.client(t, i, "acme", tok)
		cl.n++
		_, raw := cl.post(map[string]any{"jsonrpc": "2.0", "id": cl.n, "method": "tools/call", "params": map[string]any{"name": "recall", "arguments": map[string]any{"query": "known"}}})
		if !strings.Contains(string(raw), "still known") || !strings.Contains(string(raw), staleNote) || !json.Valid(raw) {
			t.Fatalf("through %d: %s", i, raw)
		}
	}
	if out, bad := save(c.client(t, 1, "acme", tok), "m", "new"); !bad || !strings.Contains(out, "nothing was saved") {
		t.Fatalf("a write without the API server: %s", out)
	}
	c.down.Store(false)
	for end := time.Now().Add(20 * time.Second); !c.served(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("it does not recover")
		}
	}
	if out, bad := save(c.client(t, 1, "acme", tok), "m", "new"); bad {
		t.Fatal(out)
	}
}

func TestShards_ATenantAtItsLimitIsToldAndOthersGoOn(t *testing.T) {
	c := newShardCluster(t, 2, limits.Limits{AtOnce: 4, WritesPerMinute: 100, Notes: 2, Bytes: 1000})
	a, b := c.tenant(t, "acme"), c.tenant(t, "beta")
	cl := c.client(t, 0, "acme", a)
	for _, n := range []string{"one", "two", "one"} { // the third replaces the first
		if out, bad := save(cl, n, "text"); bad {
			t.Fatal(out)
		}
	}
	if out, bad := save(cl, "three", "text"); !bad || !strings.Contains(out, "2 notes") {
		t.Fatalf("a third note: %s", out)
	}
	if out, bad := save(cl, "one", strings.Repeat("x", 1001)); !bad || !strings.Contains(out, "nothing was saved") {
		t.Fatalf("too much text: %s", out)
	}
	if out, bad := save(c.client(t, 1, "beta", b), "three", "text"); bad {
		t.Fatalf("another tenant: %s", out)
	}
}

func TestShards_FlagsThatDoNotGoTogetherAreRefused(t *testing.T) {
	t.Setenv("POD_NAME", "")
	for want, args := range map[string][]string{
		"-store cells":      {"-shards", "-store-path", filepath.Join(t.TempDir(), "x.db"), "-snapshot-dir", t.TempDir()},
		"POD_NAME":          {"-shards", "-store", "cells", "-require-token"},
		"-tenant-maps 0":    {"-shards", "-store", "cells", "-require-token", "-mesh-tls-dir", "x", "-mesh-service", "x", "POD"},
		"-memory-flush-dir": {"-shards", "-store", "cells", "-require-token", "-mesh-tls-dir", "x", "-mesh-service", "x", "-tenant-maps", "0", "-memory-flush-dir", "a=b", "POD"},
	} {
		if args[len(args)-1] == "POD" {
			t.Setenv("POD_NAME", "r0")
			args = args[:len(args)-1]
		} else {
			t.Setenv("POD_NAME", "")
		}
		if _, err := buildServeSnapshots(context.Background(), append(args, "-log-level", "error")); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v: %v, want something about %s", args, err, want)
		}
	}
}

// The server itself, started with its flags on a real API server: it becomes the
// leader, takes every shard, keeps a note over a restart and gives its lease back.
func TestShards_TheServerOnARealAPIServer(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("no KUBEBUILDER_ASSETS")
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "charts", "xray", "crds")}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	user, err := env.AddUser(envtest.User{Name: "xray", Groups: []string{"system:masters"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	kc, err := user.KubeConfig()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "kubeconfig"), kc, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KUBECONFIG", filepath.Join(dir, "kubeconfig"))
	t.Setenv("POD_NAME", "xray-0")
	meshtest.WriteTLS(t, dir)
	s := runtime.NewScheme()
	if err := errors.Join(mcell.AddToScheme(s), coordv1.AddToScheme(s)); err != nil {
		t.Fatal(err)
	}
	api, err := client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	svc := access.NewService(cellstore.NewAccess(api, "default"))
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", ""); err != nil {
		t.Fatal(err)
	}
	tok, err := svc.CreateAgent(ctx, "acme-bot", []string{"acme"}, true, time.Hour) // an admin, so that the server makes none
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"-shards", "-store", "cells", "-store-namespace", "default", "-require-token", "-tenant-maps", "0",
		"-mesh-tls-dir", dir, "-mesh-service", "localhost", "-mesh-address", "127.0.0.1:0", "-embedding-endpoint", fakeEmbeddings(t),
		"-embedding-model", isoModel, "-embedding-dims", fmt.Sprint(isoDims), "-log-level", "error"}
	for life := range 2 {
		srv, err := buildServeSnapshots(ctx, args)
		if err != nil {
			t.Fatal(err)
		}
		web := httptest.NewServer(srv.handler)
		c := &mcpClient{t: t, url: web.URL + "/mcp/t/acme", token: tok}
		started := time.Now()
		if life == 0 {
			if out, bad := save(c, "n", "kept over a restart"); bad {
				t.Fatal(out)
			}
		}
		if out, bad := c.call("recall", map[string]any{"query": "kept"}); bad || !strings.Contains(out, "kept over a restart") || strings.Contains(out, staleNote) {
			t.Fatalf("life %d: %s", life, out)
		}
		t.Logf("life %d: served after %s", life, time.Since(started).Round(100*time.Millisecond))
		web.Close()
		srv.close()
		var leases coordv1.LeaseList
		if err := api.List(ctx, &leases, client.MatchingLabels{shard.LabelLease: "true"}); err != nil {
			t.Fatal(err)
		}
		if len(leases.Items) != life+1 {
			t.Fatalf("%d leases", len(leases.Items))
		}
		for _, l := range leases.Items {
			if l.Annotations["xray.triageagent.dev/stopped"] == "" {
				t.Fatalf("the lease %s was not given back", l.Name)
			}
		}
	}
}

// browser keeps its cookie and may be sent to any replica: here each has an address
// of its own, so the cookie is carried over by hand, as one address would.
type browser struct {
	t      *testing.T
	client http.Client
	cookie *http.Cookie
}

func newBrowser(t *testing.T) *browser {
	jar, _ := cookiejar.New(nil)
	return &browser{t: t, client: http.Client{Jar: jar, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

func (b *browser) do(method, u string, form url.Values) (int, string) {
	b.t.Helper()
	req, _ := http.NewRequest(method, u, strings.NewReader(form.Encode()))
	if form != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	if b.cookie != nil {
		req.AddCookie(b.cookie)
	}
	b.client.Jar = nil
	resp, err := b.client.Do(req)
	if err != nil {
		b.t.Fatal(err)
	}
	defer resp.Body.Close()
	for _, c := range resp.Cookies() {
		if c.Name == httpguard.SessionCookie && c.Value != "" {
			b.cookie = c
		}
	}
	var sb strings.Builder
	_, _ = io.Copy(&sb, resp.Body)
	return resp.StatusCode, sb.String()
}

// A person signs in on one replica and is signed in on all; every replica shows the
// memories they may see, whichever holds them, and no other; signing out counts
// everywhere, also on a replica that was told of the session again.
func TestShards_TheUIIsTheSameOnEveryReplica(t *testing.T) {
	c := newShardCluster(t, 3, limits.Limits{})
	toks := map[string]string{}
	for _, k := range []string{"acme", "beta", "gamma"} {
		toks[k] = c.tenant(t, k)
		if out, bad := save(c.client(t, 0, k, toks[k]), "n", "text of "+k); bad {
			t.Fatal(out)
		}
	}
	all, err := c.svc.CreateAgent(context.Background(), "ops", []string{"*"}, false, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)

	b := newBrowser(t)
	if code, _ := b.do("POST", c.servers[0].url+"/login", url.Values{"token": {toks["acme"]}}); code != http.StatusSeeOther {
		t.Fatalf("sign in: %d", code)
	}
	for i, v := range c.servers {
		code, body := b.do("GET", v.url+"/graph?project=mem.acme", nil)
		if code != 200 || !strings.Contains(body, "acme") {
			t.Fatalf("replica %d: %d %.200s", i, code, body)
		}
		if code, body := b.do("GET", v.url+"/graph?project=mem.beta", nil); code != 404 || strings.Contains(body, "text of beta") {
			t.Fatalf("replica %d shows another tenant's memory: %d %s", i, code, body)
		}
		if code, body := b.do("GET", v.url+"/projects", nil); code != 200 || strings.Count(body, "mem.") != 1 || !strings.Contains(body, "mem.acme") {
			t.Fatalf("replica %d: projects %d %s", i, code, body)
		}
		req, _ := http.NewRequest("GET", v.url+"/projects", nil)
		req.Header.Set("Authorization", "Bearer "+all)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if strings.Count(string(raw), "mem.") != 3 {
			t.Fatalf("replica %d: an agent of every tenant sees %s", i, raw)
		}
	}
	// A page passed on is checked where it arrives.
	to := c.servers[1].router.shards.rep.ID()
	for name, q := range map[string]passedPage{
		"no credential":        {To: to, Path: "/graph", Query: "project=mem.beta"},
		"a made-up session":    {To: to, Path: "/graph", Query: "project=mem.beta", Credential: "00", Session: true},
		"another tenant's":     {To: to, Path: "/graph", Query: "project=mem.beta", Credential: toks["acme"]},
		"a route of the agent": {To: to, Path: "/mcp/t/acme", Query: "", Credential: toks["acme"]},
	} {
		var out reply
		if err := c.servers[0].mesh.Request(context.Background(), "r1", frameShardPage, q, &out); err != nil || !out.Refused {
			t.Errorf("%s: %v %+v", name, err, out)
		}
	}
	known := c.servers[0].router.pages.sessions.Records()
	if code, _ := b.do("POST", c.servers[1].url+"/logout", url.Values{}); code != http.StatusSeeOther {
		t.Fatalf("sign out: %d", code)
	}
	for _, r := range known { // as when a replica that missed the sign-out connects
		c.servers[2].router.pages.sessions.Merge(r)
	}
	for i, v := range c.servers {
		if code, _ := b.do("GET", v.url+"/graph?project=mem.acme", nil); code != http.StatusUnauthorized {
			t.Fatalf("replica %d after the sign-out: %d", i, code)
		}
	}
}

// What happens on one replica is seen on the others' live feed, by those who may.
// All replicas of this test share one feed, so an event comes once from here and
// once from each other replica.
func TestShards_TheLiveFeedShowsTheOtherReplicas(t *testing.T) {
	newShardCluster(t, 3, limits.Limits{})
	mine, stopMine := hub.SubscribeVisible(engine.TenantVisibility("acme"))
	defer stopMine()
	other, stopOther := hub.SubscribeVisible(engine.TenantVisibility("beta"))
	defer stopOther()
	hub.PublishHit(hub.HitEvent{QNs: []string{"mem.acme//memory/p/a.md::a"}, Query: "secret words"})
	for i := range 3 {
		select {
		case f := <-mine:
			if !strings.Contains(string(f.Data), "mem.acme") || strings.Contains(string(f.Data), "secret words") {
				t.Fatalf("%s", f.Data)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("%d events, want 3", i)
		}
	}
	select {
	case f := <-other:
		t.Fatalf("another tenant sees %s", f.Data)
	case <-time.After(100 * time.Millisecond):
	}
}

// A replica that died without a word costs a search a moment and not the time it takes
// to give up on it. One that refuses costs nothing.
func TestShards_ASearchDoesNotWaitForASilentReplica(t *testing.T) {
	s := &shardRouter{send: func(ctx context.Context, p passedOn) (reply, error) {
		switch p.To {
		case "silent":
			<-ctx.Done()
			return reply{}, ctx.Err()
		case "refuses":
			return refused, nil
		}
		return reply{Status: 200, Body: []byte(p.To)}, nil
	}}
	for _, tc := range []struct {
		ids  []string
		want string
		most time.Duration
	}{
		{[]string{"good", "silent"}, "good", askNext / 2},
		{[]string{"refuses", "good"}, "good", askNext / 2},
		{[]string{"silent", "good"}, "good", askNext + 200*time.Millisecond},
		{[]string{"refuses", "refuses"}, "", askNext / 2},
		{nil, "", askNext / 2},
	} {
		at := time.Now()
		out, ok := s.search(context.Background(), tc.ids, passedOn{})
		if took := time.Since(at); string(out.Body) != tc.want || ok != (tc.want != "") || took > tc.most {
			t.Errorf("%v: %q %v after %s", tc.ids, out.Body, ok, took)
		}
	}
}

// A replica that is cut off tells the agent so within moments, and closes the
// connection, so that the next request goes to another replica.
func TestShards_ACutOffReplicaSendsTheAgentElsewhere(t *testing.T) {
	c := newShardCluster(t, 2, limits.Limits{})
	tok := c.tenant(t, "acme")
	c.down.Store(true) // it can do nothing any more
	time.Sleep(shard.TrustFor + 100*time.Millisecond)
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": "remember",
		"arguments": map[string]any{"project": "p", "name": "n", "description": "d", "type": "project", "text": "x"}}})
	req, _ := http.NewRequest("POST", c.servers[0].url+"/mcp/t/acme", strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Authorization", "Bearer "+tok)
	at := time.Now()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(raw), "nothing was saved") || !resp.Close {
		t.Fatalf("closed: %v, %s", resp.Close, raw)
	}
	if took := time.Since(at); took > staleFrom+time.Second {
		t.Fatalf("it took %s", took)
	}
}

// A save lies on a broken connection. Its agent is told that nobody knows, and saves
// something newer through another replica, which is confirmed. The old one arrives after
// that: it must not be carried out.
func TestShards_AStaleSaveThatArrivesLateIsNotCarriedOut(t *testing.T) {
	c := newShardCluster(t, 3, limits.Limits{})
	tok := c.tenant(t, "acme")
	sh := cellstore.ShardOf(engine.TenantMapLabel("acme"))
	at := -1
	for i, v := range c.servers {
		if v.router.shards.rep.Writes(sh) {
			at = i
		}
	}
	primary, via := c.servers[at], c.servers[(at+1)%3]
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": "remember",
		"arguments": map[string]any{"project": "p", "name": "n", "description": "d", "type": "project", "text": "the old one"}}})
	p := passedOn{To: primary.router.shards.rep.ID(), Tenant: "acme", Credential: tok, Write: true, Body: body, ID: "given up"}
	if out, bad := save(c.client(t, (at+2)%3, "acme", tok), "n", "the newer one"); bad {
		t.Fatal(out)
	}
	arrive := func() reply {
		var out reply
		if err := via.mesh.Request(context.Background(), fmt.Sprint("r", at), frameShardMCP, p, &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	find := func(want string) {
		t.Helper()
		if out, bad := c.client(t, at, "acme", tok).call("recall", map[string]any{}); bad || !strings.Contains(out, want) {
			t.Fatalf("want %q, found %s", want, out)
		}
	}
	if out := arrive(); strings.Contains(string(out.Body), "qn") {
		t.Errorf("a save nobody waits for was carried out: %s", out.Body)
	}
	find("the newer one")
	// While its agent waits it is carried out: the question is what makes the difference.
	r := via.router.shards
	r.mu.Lock()
	r.open["given up"] = true
	r.mu.Unlock()
	arrive()
	find("the old one")
	r.mu.Lock()
	n := len(r.open)
	r.mu.Unlock()
	if n != 1 {
		t.Fatalf("%d writes are still open", n)
	}
}
