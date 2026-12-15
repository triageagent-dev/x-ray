package main

// The tenant isolation suite (ADR-069, "Tests"): the real serve-snapshots
// handler, built from flags as the binary builds it, with two tenants and a
// shared map. Each principal (no token, a tenant's agent, the other tenant's
// agent, an agent granted every tenant, an admin) tries every surface, MCP and
// HTTP and the live feed, and must see exactly what the rule allows. A surface
// added to serve-snapshots joins these tables.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rs/zerolog"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
)

const (
	isoDims   = 16
	isoModel  = "hash"
	secretA   = "alpha-tenant-private-fact"
	secretB   = "bravo-tenant-private-fact"
	sharedDoc = "shared-map-public-fact"
	// probeQuery is what the probes search for: a word every note shares, so a
	// reply that echoes the query never contains a tenant's secret by itself.
	probeQuery = "fact"
)

// fakeEmbeddings serves /v1/embeddings with the test hash embedder.
func fakeEmbeddings(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Input string `json:"input"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		v, _ := hashEmbedder{dims: isoDims}.EmbedQuery(r.Context(), req.Input)
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{{"embedding": v}}})
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// sharedSnapshot writes a shared map, "shared", into dir.
func sharedSnapshot(t *testing.T, dir string) {
	t.Helper()
	ctx := context.Background()
	reg := engine.NewRegistry(hashEmbedder{dims: isoDims}, engine.EmbedFingerprint{Model: isoModel, Dims: isoDims, MaxInputChars: 8192}, 1, 0, true, zerolog.Nop())
	reg.SetSnapshotDir(dir)
	if _, err := reg.Remember(ctx, "shared", mcpserver.Note{Text: sharedDoc, Title: "shared", TTL: mcpserver.TTLNever}); err != nil {
		t.Fatal(err)
	}
	reg.FlushAll(ctx)
	if _, err := os.Stat(filepath.Join(dir, "shared.graph.gob.gz")); err != nil {
		t.Fatalf("shared map not written: %v", err)
	}
}

type isoEnv struct {
	url string
	tok map[string]string // principal -> token ("" for none)
}

// isolationServer builds the real handler. requireToken picks auth mode; without
// it the server is local and open (loopback, tenant by path).
func isolationServer(t *testing.T, requireToken bool) isoEnv {
	t.Helper()
	return isolationServerAt(t, requireToken, "127.0.0.1:8085", true)
}

// isolationServerAt is isolationServer with the -addr the server believes it
// listens on, which decides loopback rules; the test still serves it locally.
func isolationServerAt(t *testing.T, requireToken bool, addr string, writable bool, extra ...string) isoEnv {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	dir := t.TempDir()
	snaps := filepath.Join(dir, "maps")
	_ = os.MkdirAll(snaps, 0o700)
	sharedSnapshot(t, snaps)
	db := filepath.Join(dir, "x.db")

	st, err := access.OpenSQLite(db)
	if err != nil {
		t.Fatal(err)
	}
	svc := access.NewService(st)
	if err := svc.Load(ctx); err != nil {
		t.Fatal(err)
	}
	tok := map[string]string{"none": ""}
	for _, k := range []string{"aa", "bb", "cc"} {
		if _, err := svc.CreateTenant(ctx, k, "", ""); err != nil {
			t.Fatal(err)
		}
	}
	mk := func(name string, tenants []string, admin bool) {
		v, err := svc.CreateAgent(ctx, name, tenants, admin, 0)
		if err != nil {
			t.Fatal(err)
		}
		tok[name] = v
	}
	mk("admin", []string{"*"}, true)
	mk("star", []string{"*"}, false)
	mk("a", []string{"aa"}, false)
	mk("b", []string{"bb"}, false)
	mk("c", []string{"cc"}, false) // cc never writes: its memory map does not exist
	st.Close()

	args := []string{
		"-snapshot-dir", snaps, "-addr", addr,
		"-store-path", db, "-no-memory-import", "-log-level", "error",
		"-embedding-endpoint", fakeEmbeddings(t), "-embedding-model", isoModel,
		"-embedding-dims", fmt.Sprint(isoDims), "-embedding-max-input-chars", "8192",
		"-route-fanout", "5",
	}
	if requireToken {
		args = append(args, "-require-token")
	}
	if writable {
		args = append(args, "-writable")
	}
	args = append(args, extra...)
	s, err := buildServeSnapshots(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	hs := httptest.NewServer(s.handler)
	t.Cleanup(hs.Close)
	return isoEnv{url: hs.URL, tok: tok}
}

// --- an MCP client over streamable HTTP ---

type isoClient struct {
	t        *testing.T
	endpoint string
	token    string
	sid      string
	scheme   string // the Authorization scheme as sent; "Bearer" when empty
}

func (c *isoClient) post(body any) (int, json.RawMessage) {
	c.t.Helper()
	b, _ := json.Marshal(body)
	req, _ := http.NewRequest("POST", c.endpoint, strings.NewReader(string(b)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if c.token != "" {
		scheme := c.scheme
		if scheme == "" {
			scheme = "Bearer"
		}
		req.Header.Set("Authorization", scheme+" "+c.token)
	}
	if c.sid != "" {
		req.Header.Set("Mcp-Session-Id", c.sid)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	if s := resp.Header.Get("Mcp-Session-Id"); s != "" {
		c.sid = s
	}
	raw, _ := io.ReadAll(resp.Body)
	if m := regexp.MustCompile(`(?m)^data: (.*)$`).FindSubmatch(raw); m != nil {
		raw = m[1]
	}
	return resp.StatusCode, raw
}

// dial opens a session; it returns nil and the status when refused.
func isoDial(t *testing.T, base, path, token string) (*isoClient, int) {
	t.Helper()
	c := &isoClient{t: t, endpoint: base + path, token: token}
	code, _ := c.post(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{
		"protocolVersion": "2025-06-18", "capabilities": map[string]any{}, "clientInfo": map[string]any{"name": "iso", "version": "0"}}})
	if code != 200 {
		return nil, code
	}
	c.post(map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"})
	return c, code
}

func (c *isoClient) toolsText() string {
	_, raw := c.post(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
	return string(raw)
}

// call returns the tool's text and whether it was an error result.
func (c *isoClient) call(name string, args map[string]any) (string, bool) {
	c.t.Helper()
	_, raw := c.post(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": map[string]any{"name": name, "arguments": args}})
	var r struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	_ = json.Unmarshal(raw, &r)
	if r.Error != nil {
		return r.Error.Message, true
	}
	var sb strings.Builder
	for _, x := range r.Result.Content {
		sb.WriteString(x.Text)
	}
	return sb.String(), r.Result.IsError
}

func httpGet(t *testing.T, base, path, token string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest("GET", base+path, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

var qnRE = regexp.MustCompile(`mem\.[a-z]+//[^"\\\s]+`)

// seed writes one free note and one Claude Code memory into each tenant, and
// returns the qualified name of a note per tenant.
func seed(t *testing.T, e isoEnv) map[string]string {
	t.Helper()
	qns := map[string]string{}
	for tenant, agent := range map[string]string{"aa": "a", "bb": "b"} {
		c, code := isoDial(t, e.url, "/mcp/t/"+tenant, e.tok[agent])
		if c == nil {
			t.Fatalf("%s on its own tenant: %d", agent, code)
		}
		secret := secretA
		if tenant == "bb" {
			secret = secretB
		}
		// The title names the note's file and qn: keep the secret out of it, so a
		// reply that echoes a qn the caller sent never holds the secret.
		out, isErr := c.call("remember", map[string]any{"text": secret, "title": "note-" + tenant})
		if isErr {
			t.Fatalf("remember in %s: %s", tenant, out)
		}
		if _, isErr := c.call("remember", map[string]any{"project": "p", "name": "m-" + tenant, "text": secret + " memory", "description": "d", "type": "project"}); isErr {
			t.Fatalf("remember a memory in %s", tenant)
		}
		qn := qnRE.FindString(out)
		if qn == "" {
			t.Fatalf("no qn in remember reply: %s", out)
		}
		qns[tenant] = qn
	}
	return qns
}

// TestIsolation_AuthMode is the gate for a server in auth mode, as in a cluster.
func TestIsolation_AuthMode(t *testing.T) {
	e := isolationServer(t, true)
	qns := seed(t, e)

	// Who may open which MCP endpoint.
	access := []struct {
		principal, path string
		open            bool
	}{
		{"none", "/mcp", false}, {"none", "/mcp/t/aa", false}, {"none", "/mcp/admin", false},
		{"a", "/mcp", false}, {"a", "/mcp/t/aa", true}, {"a", "/mcp/t/bb", false}, {"a", "/mcp/admin", false},
		{"b", "/mcp/t/aa", false}, {"b", "/mcp/t/bb", true},
		{"star", "/mcp", true}, {"star", "/mcp/t/aa", true}, {"star", "/mcp/t/bb", true}, {"star", "/mcp/admin", false},
		{"admin", "/mcp", true}, {"admin", "/mcp/t/aa", true}, {"admin", "/mcp/admin", true},
		{"a", "/mcp/t/nosuch", false},
	}
	for _, x := range access {
		c, code := isoDial(t, e.url, x.path, e.tok[x.principal])
		if (c != nil) != x.open {
			t.Errorf("%s on %s: status %d, want open=%v", x.principal, x.path, code, x.open)
		}
	}
	// A valid token learns no tenant name: a tenant it may not use answers like
	// one that does not exist. No token is 401 on both (ADR-069, decision 7).
	_, unknown := isoDial(t, e.url, "/mcp/t/nosuch", e.tok["a"])
	if _, ungranted := isoDial(t, e.url, "/mcp/t/bb", e.tok["a"]); unknown != 404 || ungranted != unknown {
		t.Errorf("a on /mcp/t/bb: %d, on an unknown tenant: %d; want both 404", ungranted, unknown)
	}
	if _, none := isoDial(t, e.url, "/mcp/t/nosuch", ""); none != 401 {
		t.Errorf("no token on an unknown tenant: %d, want 401", none)
	}

	// What a tenant's agent sees on its own endpoint: its memory and the shared
	// map, never the other tenant's, by any tool or argument.
	for _, x := range []struct{ agent, own, other, ownSecret, otherSecret string }{
		{"a", "aa", "bb", secretA, secretB},
		{"b", "bb", "aa", secretB, secretA},
	} {
		c, _ := isoDial(t, e.url, "/mcp/t/"+x.own, e.tok[x.agent])
		otherMap := "mem." + x.other
		// probes name nothing of the other tenant: no reply may contain its
		// secret or its map's name. named probes pass the other tenant's map or
		// qn as an argument, so a reply may echo that name but never its data.
		probes := map[string]string{}
		named := map[string]string{}
		probes["tools/list"] = c.toolsText()
		probes["recall"], _ = c.call("recall", map[string]any{"query": probeQuery, "limit": 20})
		probes["recall newest"], _ = c.call("recall", map[string]any{"limit": 20})
		probes["search_graph"], _ = c.call("search_graph", map[string]any{"query": probeQuery, "limit": 20})
		probes["search_graph_docs"], _ = c.call("search_graph_docs", map[string]any{"query": probeQuery, "limit": 20})
		probes["get_graph_stats"], _ = c.call("get_graph_stats", map[string]any{})
		for _, m := range []string{otherMap, strings.ToUpper(otherMap), otherMap + "//"} {
			named["search_graph map="+m], _ = c.call("search_graph", map[string]any{"query": probeQuery, "map": m, "limit": 20})
			named["search_graph_docs map="+m], _ = c.call("search_graph_docs", map[string]any{"query": probeQuery, "map": m, "limit": 20})
		}
		named["search_graph project="+otherMap], _ = c.call("search_graph", map[string]any{"query": probeQuery, "project": otherMap})
		named["get_graph_node"], _ = c.call("get_graph_node", map[string]any{"qn": qns[x.other]})
		named["get_graph_impact"], _ = c.call("get_graph_impact", map[string]any{"qns": []string{qns[x.other]}})
		named["get_graph_risk"], _ = c.call("get_graph_risk", map[string]any{"qn": qns[x.other]})
		named["get_graph_stats map"], _ = c.call("get_graph_stats", map[string]any{"map": otherMap})
		named["forget other"], _ = c.call("forget", map[string]any{"qn": qns[x.other]})
		probes["forget other memory"], _ = c.call("forget", map[string]any{"project": "p", "name": "m-" + x.other})
		for name, out := range probes {
			if strings.Contains(out, x.otherSecret) || strings.Contains(out, otherMap) {
				t.Errorf("%s on /mcp/t/%s: %s shows the other tenant: %.300s", x.agent, x.own, name, out)
			}
		}
		for name, out := range named {
			if strings.Contains(out, x.otherSecret) {
				t.Errorf("%s on /mcp/t/%s: %s shows the other tenant's data: %.300s", x.agent, x.own, name, out)
			}
		}
		if !strings.Contains(probes["recall newest"], x.ownSecret) {
			t.Errorf("%s does not see its own memory: %.300s", x.agent, probes["recall newest"])
		}
		if out, _ := c.call("search_graph", map[string]any{"query": sharedDoc, "map": "shared"}); !strings.Contains(out, sharedDoc) {
			t.Errorf("%s does not see the shared map: %.300s", x.agent, out)
		}
	}
	// A forget aimed at the other tenant removed nothing.
	cb, _ := isoDial(t, e.url, "/mcp/t/bb", e.tok["b"])
	if out, _ := cb.call("recall", map[string]any{"limit": 20}); !strings.Contains(out, secretB) || !strings.Contains(out, secretB+" memory") {
		t.Errorf("tenant bb lost notes to another tenant's forget: %.300s", out)
	}

	// The plain /mcp shows no tenant's memory, even to an agent granted all.
	for _, p := range []string{"star", "admin"} {
		c, _ := isoDial(t, e.url, "/mcp", e.tok[p])
		out := c.toolsText()
		r1, _ := c.call("search_graph", map[string]any{"query": probeQuery, "map": "mem.aa"})
		r2, _ := c.call("get_graph_node", map[string]any{"qn": qns["aa"]})
		r3, _ := c.call("search_graph", map[string]any{"query": probeQuery, "limit": 20})
		for _, s := range []string{out, r1, r2, r3} {
			if strings.Contains(s, secretA) || strings.Contains(s, secretB) {
				t.Errorf("plain /mcp shows tenant memory to %s: %.300s", p, s)
			}
		}
	}

	// The UI's routes: no token is refused; a tenant's agent sees the shared
	// maps and its own memory; an agent granted every tenant sees all.
	type uiCase struct {
		path        string
		forbidOther bool // the other tenant's memory must not appear
	}
	ui := []uiCase{
		{"/projects", true}, {"/status", true}, {"/graph", true},
		{"/search?q=" + probeQuery, true},
		// These name tenant bb's map or node: a 404 may echo the name, never its data.
		{"/graph?project=mem.bb", false}, {"/graph?project=MEM.BB", false},
		{"/node?qn=" + url.QueryEscape(qns["bb"]), false},
		{"/search?q=" + probeQuery + "&project=mem.bb", false},
	}
	for _, x := range ui {
		if code, _ := httpGet(t, e.url, x.path, ""); code != 401 {
			t.Errorf("%s with no token: %d", x.path, code)
		}
		code, body := httpGet(t, e.url, x.path, e.tok["a"])
		if strings.Contains(body, secretB) || (x.forbidOther && strings.Contains(body, "mem.bb")) {
			t.Errorf("tenant aa's agent sees tenant bb on %s (%d): %.300s", x.path, code, body)
		}
	}
	if _, body := httpGet(t, e.url, "/projects", e.tok["a"]); !strings.Contains(body, "mem.aa") || !strings.Contains(body, `"shared"`) {
		t.Errorf("a's /projects lacks its own memory or the shared map: %.300s", body)
	}
	if _, body := httpGet(t, e.url, "/projects", e.tok["admin"]); !strings.Contains(body, "mem.aa") || !strings.Contains(body, "mem.bb") {
		t.Errorf("admin's /projects lacks a tenant: %.300s", body)
	}
	if code, body := httpGet(t, e.url, "/node?qn="+url.QueryEscape(qns["bb"]), e.tok["star"]); code != 200 || !strings.Contains(body, secretB) {
		t.Errorf("an agent granted every tenant cannot read a tenant's node: %d %.200s", code, body)
	}
	for p, want := range map[string]int{"none": 401, "a": 401, "star": 200, "admin": 200} {
		if code, _ := httpGet(t, e.url, "/metrics", e.tok[p]); code != want {
			t.Errorf("/metrics for %s: %d, want %d", p, code, want)
		}
	}

	// The live feed: a tenant's subscriber never gets the other tenant's nodes
	// or anyone's query text; an admin's subscriber gets everything.
	feed := func(principal string) *feedLog {
		h := http.Header{}
		h.Set("Authorization", "Bearer "+e.tok[principal])
		conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(e.url, "http")+"/ws", h)
		if err != nil {
			code := 0
			if resp != nil {
				code = resp.StatusCode
			}
			t.Fatalf("/ws for %s: %v (%d)", principal, err, code)
		}
		t.Cleanup(func() { conn.Close() })
		l := &feedLog{}
		go func() {
			for {
				_, m, err := conn.ReadMessage()
				if err != nil {
					return
				}
				l.add(string(m))
			}
		}()
		return l
	}
	if _, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(e.url, "http")+"/ws", nil); err == nil || resp == nil || resp.StatusCode != 401 {
		t.Errorf("/ws with no token must be refused")
	}
	fa, fadmin := feed("a"), feed("admin")
	time.Sleep(100 * time.Millisecond)
	cb2, _ := isoDial(t, e.url, "/mcp/t/bb", e.tok["b"])
	cb2.call("search_graph", map[string]any{"query": "bravo-typed-words " + sharedDoc, "map": "shared"})
	cb2.call("search_graph", map[string]any{"query": "bravo-typed-words " + secretB, "map": "mem.bb"})
	time.Sleep(300 * time.Millisecond)
	if s := fa.all(); strings.Contains(s, "bravo-typed-words") || strings.Contains(s, "mem.bb") {
		t.Errorf("tenant aa's live feed carried tenant bb's search: %.400s", s)
	}
	if s := fa.all(); !strings.Contains(s, "shared//") {
		t.Errorf("tenant aa's live feed lacks the shared-map hit: %.400s", s)
	}
	if s := fadmin.all(); !strings.Contains(s, "bravo-typed-words") || !strings.Contains(s, "mem.bb") {
		t.Errorf("the admin's live feed lacks the full frames: %.400s", s)
	}
}

// TestIsolation_LocalOpen is the gate for a local server: loopback, no auth
// mode, a tenant chosen by its path with no token.
func TestIsolation_LocalOpen(t *testing.T) {
	e := isolationServer(t, false)
	ca, code := isoDial(t, e.url, "/mcp/t/aa", "")
	if ca == nil {
		t.Fatalf("/mcp/t/aa with no token on a local open server: %d", code)
	}
	if out, isErr := ca.call("remember", map[string]any{"text": secretA}); isErr {
		t.Fatalf("remember: %s", out)
	}
	cb, _ := isoDial(t, e.url, "/mcp/t/bb", "")
	if out, isErr := cb.call("remember", map[string]any{"text": secretB}); isErr {
		t.Fatalf("remember: %s", out)
	}
	if _, code := isoDial(t, e.url, "/mcp/t/nosuch", ""); code != 404 {
		t.Errorf("an unknown tenant: %d", code)
	}
	for name, out := range map[string]string{
		"tools/list": ca.toolsText(),
		"recall":     func() string { s, _ := ca.call("recall", map[string]any{"query": probeQuery, "limit": 20}); return s }(),
		"search": func() string {
			s, _ := ca.call("search_graph", map[string]any{"query": probeQuery, "limit": 20})
			return s
		}(),
		"stats": func() string { s, _ := ca.call("get_graph_stats", map[string]any{}); return s }(),
	} {
		if strings.Contains(out, secretB) || strings.Contains(out, "mem.bb") {
			t.Errorf("/mcp/t/aa %s shows tenant bb: %.300s", name, out)
		}
	}
	if s, _ := ca.call("search_graph", map[string]any{"query": probeQuery, "map": "mem.bb"}); strings.Contains(s, secretB) {
		t.Errorf("/mcp/t/aa reads tenant bb's map by name: %.300s", s)
	}
	cp, _ := isoDial(t, e.url, "/mcp", "")
	if s, _ := cp.call("search_graph", map[string]any{"query": probeQuery, "map": "mem.aa"}); strings.Contains(s, secretA) {
		t.Errorf("plain /mcp shows tenant memory: %.300s", s)
	}
	// The local UI shows every map: only this machine reaches it.
	if _, body := httpGet(t, e.url, "/projects", ""); !strings.Contains(body, "mem.aa") || !strings.Contains(body, "mem.bb") {
		t.Errorf("local /projects lacks tenant memory: %.300s", body)
	}
}

type feedLog struct {
	mu   sync.Mutex
	msgs []string
}

func (l *feedLog) add(m string) { l.mu.Lock(); l.msgs = append(l.msgs, m); l.mu.Unlock() }
func (l *feedLog) all() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.msgs, "\n")
}

// TestIsolation_FreshTenantErrors: on a tenant that has written nothing, its
// memory map does not exist, so forget answers "no map named …" with the maps
// it knows. That list is the caller's, never another tenant's memory; the same
// holds for the plain /mcp before its notes map exists.
func TestIsolation_FreshTenantErrors(t *testing.T) {
	for _, requireToken := range []bool{true, false} {
		e := isolationServer(t, requireToken)
		seed(t, e)
		tok := func(p string) string {
			if requireToken {
				return e.tok[p]
			}
			return ""
		}
		c, code := isoDial(t, e.url, "/mcp/t/cc", tok("c"))
		if c == nil {
			t.Fatalf("auth=%v: c on its own tenant: %d", requireToken, code)
		}
		for name, args := range map[string]map[string]any{
			"forget qn":     {"qn": "mem.cc//note.md::x"},
			"forget memory": {"project": "p", "name": "nothing"},
		} {
			out, _ := c.call("forget", args)
			if strings.Contains(out, "mem.aa") || strings.Contains(out, "mem.bb") {
				t.Errorf("auth=%v: %s on a fresh tenant names another tenant's map: %.300s", requireToken, name, out)
			}
		}
		if requireToken {
			continue // the plain /mcp is for an agent granted every tenant
		}
		p, code := isoDial(t, e.url, "/mcp", "")
		if p == nil {
			t.Fatalf("plain /mcp on a local open server: %d", code)
		}
		if out, _ := p.call("forget", map[string]any{"qn": "session//note.md::x"}); strings.Contains(out, "mem.") {
			t.Errorf("plain /mcp forget names a tenant's memory map: %.300s", out)
		}
	}
}

// A tenant's agent behind a token cannot re-index the shared maps:
// update_code_graph is not on its endpoint (audit T4). On a local open server
// the plain /mcp offers the tool to every local process, so the tenant
// endpoint offers it too.
func TestIsolation_TenantUpdateCodeGraphOnlyWhenLocalAndOpen(t *testing.T) {
	e := isolationServer(t, true)
	c, code := isoDial(t, e.url, "/mcp/t/aa", e.tok["a"])
	if c == nil {
		t.Fatalf("auth: %d", code)
	}
	if strings.Contains(c.toolsText(), "update_code_graph") {
		t.Error("auth: a tenant endpoint offers update_code_graph")
	}
	if out, isErr := c.call("update_code_graph", map[string]any{"paths": []string{"README.md"}}); !isErr {
		t.Errorf("auth: update_code_graph ran on a tenant endpoint: %.200s", out)
	}

	l := isolationServer(t, false)
	lc, code := isoDial(t, l.url, "/mcp/t/aa", "")
	if lc == nil {
		t.Fatalf("local open: %d", code)
	}
	if !strings.Contains(lc.toolsText(), "update_code_graph") {
		t.Error("local open: the tenant endpoint has no update_code_graph though the plain /mcp offers it")
	}
	p, _ := isoDial(t, l.url, "/mcp", "")
	if p == nil || !strings.Contains(p.toolsText(), "update_code_graph") {
		t.Error("local open: the plain /mcp is expected to offer update_code_graph")
	}
}

// A store does not open writes on a public address: with no token and no
// -writable, the plain /mcp offers no remember or forget (audit T5).
func TestIsolation_PublicNoTokenPlainMCPIsReadOnly(t *testing.T) {
	e := isolationServerAt(t, false, "0.0.0.0:8085", false)
	c, code := isoDial(t, e.url, "/mcp", "")
	if c == nil {
		t.Fatalf("plain /mcp: %d", code)
	}
	if out, isErr := c.call("remember", map[string]any{"text": "anyone can write"}); !isErr {
		t.Errorf("remember on a public no-token server: %.200s", out)
	}
	// On loopback the same server takes notes, as before.
	l := isolationServerAt(t, false, "127.0.0.1:8085", false)
	lc, _ := isoDial(t, l.url, "/mcp", "")
	if out, isErr := lc.call("remember", map[string]any{"text": "local note"}); isErr {
		t.Errorf("remember on a loopback server with a store: %s", out)
	}
}

// A loopback server that also accepts another Host (a reverse proxy in front of
// it) is not local and open: a tenant path needs a token, and the UI and the
// plain /mcp hide tenant memory (audit T6).
func TestIsolation_LoopbackBehindAProxyIsNotOpen(t *testing.T) {
	e := isolationServerAt(t, false, "127.0.0.1:8085", false, "-allowed-hosts", "xray.example.com")
	if c, code := isoDial(t, e.url, "/mcp/t/aa", ""); c != nil {
		t.Errorf("a tenant path with no token behind -allowed-hosts: %d", code)
	}
	if _, body := httpGet(t, e.url, "/projects", ""); strings.Contains(body, "mem.") {
		t.Errorf("/projects names tenant memory behind -allowed-hosts: %.300s", body)
	}
	c, code := isoDial(t, e.url, "/mcp", "")
	if c == nil {
		t.Fatalf("plain /mcp: %d", code)
	}
	if out, isErr := c.call("remember", map[string]any{"text": "via the proxy"}); !isErr {
		t.Errorf("remember with no token behind -allowed-hosts: %.200s", out)
	}
}

// One agent cannot feed the server unbounded input: a note over the cap is
// refused, and so is a request body over the body cap (audit T9).
func TestIsolation_SizeCaps(t *testing.T) {
	e := isolationServer(t, false)
	c, code := isoDial(t, e.url, "/mcp/t/aa", "")
	if c == nil {
		t.Fatalf("dial: %d", code)
	}
	big := strings.Repeat("x", 300<<10)
	if out, isErr := c.call("remember", map[string]any{"text": big}); !isErr {
		t.Errorf("a 300 KiB note was stored: %.100s", out)
	}
	if out, isErr := c.call("remember", map[string]any{"project": "p", "name": "big", "text": big, "description": "d", "type": "project"}); !isErr {
		t.Errorf("a 300 KiB memory was stored: %.100s", out)
	}
	huge := strings.Repeat("y", 2<<20)
	if code, _ := c.post(map[string]any{"jsonrpc": "2.0", "id": 9, "method": "tools/call", "params": map[string]any{"name": "recall", "arguments": map[string]any{"query": huge}}}); code == 200 {
		t.Error("a 2 MiB request body was read")
	}
	if out, isErr := c.call("remember", map[string]any{"text": "a normal note"}); isErr {
		t.Errorf("a normal note after the refusals: %s", out)
	}
}

// Every layer reads the bearer scheme in any case, so the tenant router and the
// admin endpoint do not refuse a header the outer layer took (audit T11).
func TestIsolation_BearerSchemeAnyCase(t *testing.T) {
	e := isolationServer(t, true)
	for _, x := range []struct{ path, who string }{{"/mcp/t/aa", "a"}, {"/mcp/admin", "admin"}} {
		c := &isoClient{t: t, endpoint: e.url + x.path, token: e.tok[x.who], scheme: "bearer"}
		code, _ := c.post(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{
			"protocolVersion": "2025-06-18", "capabilities": map[string]any{}, "clientInfo": map[string]any{"name": "iso", "version": "0"}}})
		if code != 200 {
			t.Errorf("%s with a lowercase bearer scheme: %d", x.path, code)
		}
	}
}

// A static token and auth mode cannot be combined: the static guard would take
// every Authorization header and agent tokens would never be checked (audit T11).
func TestServeSnapshots_RefusesStaticTokenWithAuthMode(t *testing.T) {
	dir := t.TempDir()
	tok := filepath.Join(dir, "tok")
	if err := os.WriteFile(tok, []byte(strings.Repeat("k", 32)), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := buildServeSnapshots(context.Background(), []string{"-snapshot-dir", dir, "-store-path", filepath.Join(dir, "x.db"), "-require-token", "-auth-token-file", tok, "-log-level", "error"})
	if err == nil || !strings.Contains(err.Error(), "cannot be combined") {
		t.Fatalf("want a refusal, got %v", err)
	}
}

// A tenant deleted elsewhere (another replica, another process) while its
// memory was written back leaves rows in the store. The next start removes
// them, and a running server stops serving the map (review of audit T14).
func TestDeletedTenantMemoryGoesAtStartAndOnReconcile(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dir := t.TempDir()
	snaps := filepath.Join(dir, "maps")
	_ = os.MkdirAll(snaps, 0o700)
	sharedSnapshot(t, snaps)
	db := filepath.Join(dir, "x.db")
	args := []string{"-snapshot-dir", snaps, "-addr", "127.0.0.1:8085", "-store-path", db, "-no-memory-import", "-log-level", "error",
		"-embedding-endpoint", fakeEmbeddings(t), "-embedding-model", isoModel, "-embedding-dims", fmt.Sprint(isoDims), "-embedding-max-input-chars", "8192",
		"-tenants", "zz"}
	s1, err := buildServeSnapshots(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(s1.handler)
	c, code := isoDial(t, hs.URL, "/mcp/t/zz", "")
	if c == nil {
		t.Fatalf("dial: %d", code)
	}
	if out, isErr := c.call("remember", map[string]any{"text": "zz keeps this"}); isErr {
		t.Fatalf("remember: %s", out)
	}
	// Another process deletes the tenant record only.
	st, err := access.OpenSQLite(db)
	if err != nil {
		t.Fatal(err)
	}
	other := access.NewService(st)
	if err := other.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if err := other.DeleteTenant(ctx, "zz"); err != nil {
		t.Fatal(err)
	}
	st.Close()
	hs.Close()
	s1.close()

	// The next start removes the rows.
	args2 := append([]string{}, args[:len(args)-2]...) // no -tenants zz this time
	s2, err := buildServeSnapshots(ctx, args2)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.close()
	for _, l := range s2.reg.Labels() {
		if l == "mem.zz" {
			t.Fatal("the deleted tenant's memory was loaded again")
		}
	}
	notes, err := engine.OpenSQLiteNotes(db)
	if err != nil {
		t.Fatal(err)
	}
	defer notes.Close()
	if d, err := notes.Load(ctx, "mem.zz"); err != nil || d != nil {
		t.Fatalf("rows of the deleted tenant are still stored: %v %v", d != nil, err)
	}
}

// -allowed-hosts that names only this machine keeps local open mode.
func TestIsolation_LoopbackAllowedHostsStayOpen(t *testing.T) {
	e := isolationServerAt(t, false, "127.0.0.1:8085", false, "-allowed-hosts", "localhost,127.0.0.1:8085,[::1]")
	if c, code := isoDial(t, e.url, "/mcp/t/aa", ""); c == nil {
		t.Errorf("a tenant path with loopback-only -allowed-hosts: %d", code)
	}
}
