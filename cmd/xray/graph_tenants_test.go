package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/tenantadmin"
)

type mcpClient struct {
	t     *testing.T
	url   string
	token string
	sid   string
	n     int
}

func (c *mcpClient) post(body any) (int, []byte) {
	b, _ := json.Marshal(body)
	req, _ := http.NewRequest("POST", c.url, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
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
	if bytes.HasPrefix(raw, []byte("event:")) || bytes.Contains(raw, []byte("\ndata:")) {
		sc := bufio.NewScanner(bytes.NewReader(raw))
		sc.Buffer(make([]byte, 1<<20), 1<<24)
		for sc.Scan() {
			if strings.HasPrefix(sc.Text(), "data:") {
				return resp.StatusCode, []byte(strings.TrimSpace(sc.Text()[5:]))
			}
		}
	}
	return resp.StatusCode, raw
}

func (c *mcpClient) init() int {
	c.n++
	code, _ := c.post(map[string]any{"jsonrpc": "2.0", "id": c.n, "method": "initialize", "params": map[string]any{"protocolVersion": "2025-03-26", "capabilities": map[string]any{}, "clientInfo": map[string]any{"name": "t", "version": "1"}}})
	if code == 200 {
		c.post(map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"})
	}
	return code
}

// call returns the tool's text and whether it was an error.
func (c *mcpClient) call(name string, args map[string]any) (string, bool) {
	c.n++
	_, raw := c.post(map[string]any{"jsonrpc": "2.0", "id": c.n, "method": "tools/call", "params": map[string]any{"name": name, "arguments": args}})
	var r struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	if err := json.Unmarshal(raw, &r); err != nil || len(r.Result.Content) == 0 {
		c.t.Fatalf("call %s: %v %s", name, err, raw)
	}
	return r.Result.Content[0].Text, r.Result.IsError
}

func tenancyServer(t *testing.T) (*httptest.Server, *access.Service) {
	t.Helper()
	ctx := context.Background()
	db := filepath.Join(t.TempDir(), "x.db")
	reg := engine.NewRegistry(hashEmbedder{dims: 16}, engine.EmbedFingerprint{Model: "hash", Dims: 16, MaxInputChars: 8192}, 1, 0, false, zerolog.Nop())
	notes, err := engine.OpenSQLiteNotes(db)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { notes.Close() })
	reg.SetNotesStore(notes)
	st, err := access.OpenSQLite(db)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	svc := access.NewService(st)
	if err := svc.Load(ctx); err != nil {
		t.Fatal(err)
	}
	router := newTenantRouter(svc, reg, reg, "", zerolog.Nop())
	admin := tenantadmin.Handler(svc, tenantadmin.Hooks{
		DeleteMemory: func(ctx context.Context, tenant string) error {
			router.forget(tenant)
			_, err := reg.RemoveNotesMap(ctx, engine.TenantMapLabel(tenant))
			return err
		},
		Changed: router.forgetAll,
	})
	mux := http.NewServeMux()
	mux.Handle("/mcp/t/", router)
	mux.Handle("/mcp/admin", admin)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	_ = ctx
	return srv, svc
}

func TestAdminCreatesTenantsAndAgentsWhileRunning(t *testing.T) {
	srv, svc := tenancyServer(t)
	ctx := context.Background()
	rootTok, err := svc.CreateAgent(ctx, "root", []string{"*"}, true, 0)
	if err != nil {
		t.Fatal(err)
	}

	// No token, a non-admin token: refused.
	if c := (&mcpClient{t: t, url: srv.URL + "/mcp/admin"}); c.init() != 401 {
		t.Fatal("the admin endpoint opened without a token")
	}
	root := &mcpClient{t: t, url: srv.URL + "/mcp/admin", token: rootTok}
	if root.init() != 200 {
		t.Fatal("admin token refused")
	}

	// A tenant that does not exist is 404, before anything is created.
	if c := (&mcpClient{t: t, url: srv.URL + "/mcp/t/acme", token: rootTok}); c.init() != 404 {
		t.Fatal("a tenant exists before it was created")
	}

	// Create it through the admin tool: no restart.
	if out, isErr := root.call("tenant_create", map[string]any{"tenant": "acme", "name": "Acme"}); isErr {
		t.Fatalf("tenant_create: %s", out)
	}
	out, isErr := root.call("agent_create", map[string]any{"agent": "acme-bot", "tenants": "acme"})
	if isErr {
		t.Fatalf("agent_create: %s", out)
	}
	var made struct{ Token string }
	json.Unmarshal([]byte(out), &made)
	if !strings.HasPrefix(made.Token, "xat_") {
		t.Fatalf("no token in %s", out)
	}

	// The new agent uses the new tenant at once.
	bot := &mcpClient{t: t, url: srv.URL + "/mcp/t/acme", token: made.Token}
	if bot.init() != 200 {
		t.Fatal("the new tenant is not served")
	}
	if out, isErr := bot.call("remember", map[string]any{"project": "p", "name": "first", "text": "acme's first memory", "description": "d", "type": "project"}); isErr {
		t.Fatalf("remember in the new tenant: %s", out)
	}
	if out, _ := bot.call("recall", map[string]any{"query": "first memory"}); !strings.Contains(out, "acme's first memory") {
		t.Fatalf("recall: %s", out)
	}

	// Another tenant stays closed to it, and its own token does not open admin.
	if _, isErr := root.call("tenant_create", map[string]any{"tenant": "beta"}); isErr {
		t.Fatal("create beta")
	}
	if c := (&mcpClient{t: t, url: srv.URL + "/mcp/t/beta", token: made.Token}); c.init() != 404 {
		t.Fatal("a token opened a tenant it was not granted, or was told the tenant exists")
	}
	if c := (&mcpClient{t: t, url: srv.URL + "/mcp/admin", token: made.Token}); c.init() != 401 {
		t.Fatal("a non-admin token opened the admin endpoint")
	}

	// Grant, revoke, rotate and delete are live.
	root.call("agent_grant", map[string]any{"agent": "acme-bot", "tenant": "beta"})
	if c := (&mcpClient{t: t, url: srv.URL + "/mcp/t/beta", token: made.Token}); c.init() != 200 {
		t.Fatal("grant not live")
	}
	root.call("agent_revoke_grant", map[string]any{"agent": "acme-bot", "tenant": "beta"})
	if c := (&mcpClient{t: t, url: srv.URL + "/mcp/t/beta", token: made.Token}); c.init() != 404 {
		t.Fatal("revoke not live")
	}
	out, _ = root.call("agent_rotate", map[string]any{"agent": "acme-bot"})
	var rot struct{ Token string }
	json.Unmarshal([]byte(out), &rot)
	if c := (&mcpClient{t: t, url: srv.URL + "/mcp/t/acme", token: made.Token}); c.init() != 401 {
		t.Fatal("the old token still works after a rotation")
	}
	if c := (&mcpClient{t: t, url: srv.URL + "/mcp/t/acme", token: rot.Token}); c.init() != 200 {
		t.Fatal("the rotated token does not work")
	}

	// The list never shows a token or a hash.
	out, _ = root.call("agent_list", nil)
	if strings.Contains(out, "xat_") || strings.Contains(strings.ToLower(out), "sha") || strings.Contains(out, "hash") {
		t.Fatalf("agent_list leaks credentials: %s", out)
	}

	// Deleting needs the key repeated; it removes the memory and the endpoint.
	if _, isErr := root.call("tenant_delete", map[string]any{"tenant": "acme", "confirm": "nope"}); !isErr {
		t.Fatal("tenant_delete without a matching confirm")
	}
	if out, isErr := root.call("tenant_delete", map[string]any{"tenant": "acme", "confirm": "acme"}); isErr {
		t.Fatalf("tenant_delete: %s", out)
	}
	if c := (&mcpClient{t: t, url: srv.URL + "/mcp/t/acme", token: rot.Token}); c.init() != 404 {
		t.Fatal("a deleted tenant is still served")
	}
	// The last admin cannot be removed.
	if out, isErr := root.call("agent_delete", map[string]any{"agent": "root"}); !isErr || !strings.Contains(out, "last admin") {
		t.Fatalf("last admin: %v %s", isErr, out)
	}
}

// A tenant was deleted and its memory was not (the removal failed, or a late write
// put some of it back). The next tenant of that key does not get to read it.
func TestTenantCreate_StartsWithoutTheNotesOfADeletedOne(t *testing.T) {
	srv, svc := tenancyServer(t)
	ctx := context.Background()
	rootTok, err := svc.CreateAgent(ctx, "root", []string{"*"}, true, 0)
	if err != nil {
		t.Fatal(err)
	}
	root := &mcpClient{t: t, url: srv.URL + "/mcp/admin", token: rootTok}
	root.init()
	recall := func(save string) string {
		if out, isErr := root.call("tenant_create", map[string]any{"tenant": "acme"}); isErr {
			t.Fatalf("tenant_create: %s", out)
		}
		c := &mcpClient{t: t, url: srv.URL + "/mcp/t/acme", token: rootTok}
		if code := c.init(); code != 200 {
			t.Fatalf("acme is not served: %d", code)
		}
		if out, isErr := c.call("remember", map[string]any{"text": save}); isErr {
			t.Fatalf("remember: %s", out)
		}
		out, isErr := c.call("recall", nil)
		if isErr {
			t.Fatalf("recall: %s", out)
		}
		return out
	}
	if out := recall("a secret of the first acme"); !strings.Contains(out, "secret of the first") {
		t.Fatalf("recall: %s", out)
	}
	if err := svc.DeleteTenant(ctx, "acme"); err != nil { // and nothing removes its memory
		t.Fatal(err)
	}
	if out := recall("a note of the second acme"); strings.Contains(out, "secret of the first") || !strings.Contains(out, "note of the second") {
		t.Fatalf("the new tenant reads: %s", out)
	}
	// Creating a tenant that exists is refused and leaves its memory alone.
	if _, isErr := root.call("tenant_create", map[string]any{"tenant": "acme"}); !isErr {
		t.Fatal("a tenant was created twice")
	}
	c := &mcpClient{t: t, url: srv.URL + "/mcp/t/acme", token: rootTok}
	c.init()
	if out, _ := c.call("recall", nil); !strings.Contains(out, "note of the second") {
		t.Fatalf("a refused tenant_create removed the memory: %s", out)
	}
}

func TestManyTenantsAreCreatedAndServedWithoutARestart(t *testing.T) {
	srv, svc := tenancyServer(t)
	ctx := context.Background()
	rootTok, _ := svc.CreateAgent(ctx, "root", []string{"*"}, true, 0)
	root := &mcpClient{t: t, url: srv.URL + "/mcp/admin", token: rootTok}
	root.init()
	start := time.Now()
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("t%03d", i)
		if out, isErr := root.call("tenant_create", map[string]any{"tenant": key}); isErr {
			t.Fatalf("%s: %s", key, out)
		}
	}
	ts, _ := svc.Tenants(ctx)
	if len(ts) != 100 {
		t.Fatalf("%d tenants", len(ts))
	}
	// Every one is served at once, with no list to edit.
	for _, key := range []string{"t000", "t057", "t099"} {
		if c := (&mcpClient{t: t, url: srv.URL + "/mcp/t/" + key, token: rootTok}); c.init() != 200 {
			t.Fatalf("%s not served", key)
		}
	}
	t.Logf("100 tenants created in %v", time.Since(start))
}

var _ = mcpserver.TTLNever

func TestAdminTokenTTL(t *testing.T) {
	srv, svc := tenancyServer(t)
	ctx := context.Background()
	rootTok, _ := svc.CreateAgent(ctx, "root", []string{"*"}, true, 0)
	root := &mcpClient{t: t, url: srv.URL + "/mcp/admin", token: rootTok}
	root.init()
	root.call("tenant_create", map[string]any{"tenant": "acme"})

	if _, isErr := root.call("agent_create", map[string]any{"agent": "bad", "tenants": "acme", "ttl": "soon"}); !isErr {
		t.Fatal("a nonsense ttl was accepted")
	}
	out, isErr := root.call("agent_create", map[string]any{"agent": "temp", "tenants": "acme", "ttl": "1h"})
	if isErr {
		t.Fatalf("agent_create with a ttl: %s", out)
	}
	var made struct{ Token, Expires string }
	json.Unmarshal([]byte(out), &made)
	if made.Expires == "never" || made.Expires == "" {
		t.Fatalf("no expiry in %s", out)
	}
	out, _ = root.call("agent_create", map[string]any{"agent": "keeper", "tenants": "acme", "ttl": "never"})
	if !strings.Contains(out, `"expires": "never"`) {
		t.Fatalf("never: %s", out)
	}
	out, _ = root.call("agent_list", nil)
	if !strings.Contains(out, `"expired": false`) || strings.Contains(out, made.Token) {
		t.Fatalf("agent_list: %s", out)
	}
	// Ending a token by shortening it, then moving it back.
	if out, isErr := root.call("agent_set_ttl", map[string]any{"agent": "temp", "ttl": "90d"}); isErr || strings.Contains(out, "never") {
		t.Fatalf("agent_set_ttl: %v %s", isErr, out)
	}
	if _, isErr := root.call("agent_set_ttl", map[string]any{"agent": "temp", "ttl": "forever-ish"}); !isErr {
		t.Fatal("a nonsense ttl was accepted by agent_set_ttl")
	}
	if c := (&mcpClient{t: t, url: srv.URL + "/mcp/t/acme", token: made.Token}); c.init() != 200 {
		t.Fatal("a token inside its ttl was refused")
	}
}

// A local open server serves a tenant by its path with no token; an unknown
// tenant is still 404.
func TestTenantRouter_OpenServesByPathWithNoToken(t *testing.T) {
	ctx := context.Background()
	st, err := access.OpenSQLite(filepath.Join(t.TempDir(), "x.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	svc := access.NewService(st)
	_ = svc.Load(ctx)
	_, _ = svc.CreateTenant(ctx, "cc", "", "")
	reg := engine.NewRegistry(hashEmbedder{dims: 16}, engine.EmbedFingerprint{Model: "hash", Dims: 16, MaxInputChars: 8192}, 1, 0, false, zerolog.Nop())
	router := newTenantRouter(svc, reg, reg, "", zerolog.Nop())
	init := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"0"}}}`
	call := func(path string) int {
		r := httptest.NewRequest("POST", path, strings.NewReader(init))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Accept", "application/json, text/event-stream")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		return w.Code
	}
	if c := call("/mcp/t/cc"); c != 401 {
		t.Fatalf("closed: no token must be 401, got %d", c)
	}
	router.open = true
	if c := call("/mcp/t/cc"); c != 200 {
		t.Fatalf("open: a tenant by its path with no token, got %d", c)
	}
	if c := call("/mcp/t/nobody"); c != 404 {
		t.Fatalf("open: an unknown tenant, got %d", c)
	}
}

// A tenant's view names only its own memory map: the tool descriptions, the
// metrics, an error and the default map of /graph never name another tenant's.
func TestScopedResolver_NamesOnlyVisibleMaps(t *testing.T) {
	ctx := context.Background()
	reg := engine.NewRegistry(hashEmbedder{dims: 16}, engine.EmbedFingerprint{Model: "hash", Dims: 16, MaxInputChars: 8192}, 1, 0, false, zerolog.Nop())
	notes, err := engine.OpenSQLiteNotes(filepath.Join(t.TempDir(), "x.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer notes.Close()
	reg.SetNotesStore(notes)
	for _, l := range []string{"mem.aa", "mem.bb"} {
		if _, err := reg.Remember(ctx, l, mcpserver.Note{Text: "note in " + l}); err != nil {
			t.Fatal(err)
		}
	}
	a := scopedResolver{Registry: reg, visible: engine.TenantVisibility("aa")}
	for _, l := range a.Labels() {
		if l == "mem.bb" {
			t.Fatal("Labels names another tenant's memory map")
		}
	}
	if b, _ := json.Marshal(a.Metrics()); strings.Contains(string(b), "mem.bb") {
		t.Fatalf("Metrics names another tenant's memory map: %s", b)
	}
	if _, err := reg.Forget(engine.WithLabelFilter(ctx, a.visible), "mem.zz", "mem.zz//x"); err == nil || strings.Contains(err.Error(), "mem.bb") {
		t.Fatalf("forget error names another tenant's map: %v", err)
	}
	res, err := reg.ResolveMap(engine.WithLabelFilter(ctx, engine.TenantVisibility("zz")), "")
	if err == nil && strings.HasPrefix(res.Label, "mem.") {
		t.Fatalf("/graph default map is a tenant's memory: %s", res.Label)
	}
	if err != nil && strings.Contains(err.Error(), "mem.") {
		t.Fatalf("/graph default map error names a tenant's memory: %v", err)
	}
}

// A tenant path answers a failed sign-in the same way on every path: no token, or
// a wrong or expired one, is 401 with a challenge whatever the path names (RFC
// 6750 section 3.1), and a valid token gets one 404 for a tenant that does not
// exist and one it may not use (ADR-069, decision 7).
func TestTenantRouter_SignInFailsWith401AndUngrantedLooksLikeUnknown(t *testing.T) {
	ctx := context.Background()
	st, err := access.OpenSQLite(filepath.Join(t.TempDir(), "x.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	svc := access.NewService(st)
	_ = svc.Load(ctx)
	_, _ = svc.CreateTenant(ctx, "alpha", "", "")
	_, _ = svc.CreateTenant(ctx, "secret", "", "")
	tokA, err := svc.CreateAgent(ctx, "agent-a", []string{"alpha"}, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	tokAll, err := svc.CreateAgent(ctx, "root", []string{"*"}, true, 0)
	if err != nil {
		t.Fatal(err)
	}
	tokOld, err := svc.CreateAgent(ctx, "old", []string{"*"}, false, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	reg := engine.NewRegistry(hashEmbedder{dims: 16}, engine.EmbedFingerprint{Model: "hash", Dims: 16, MaxInputChars: 8192}, 1, 0, false, zerolog.Nop())
	router := newTenantRouter(svc, reg, reg, "", zerolog.Nop())
	init := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"0"}}}`
	call := func(path, token string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", path, strings.NewReader(init))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Accept", "application/json, text/event-stream")
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		return w
	}
	same := func(name string, got, want *httptest.ResponseRecorder) {
		t.Helper()
		if got.Code != want.Code || got.Body.String() != want.Body.String() || got.Header().Get("WWW-Authenticate") != want.Header().Get("WWW-Authenticate") {
			t.Errorf("%s: %d %q %q, want %d %q %q", name, got.Code, got.Header().Get("WWW-Authenticate"), got.Body.String(),
				want.Code, want.Header().Get("WWW-Authenticate"), want.Body.String())
		}
	}
	for _, path := range []string{"/mcp/t/secret", "/mcp/t/no-such-tenant", "/mcp/t/NOT_VALID!"} {
		none := call(path, "")
		if none.Code != 401 || none.Header().Get("WWW-Authenticate") != `Bearer realm="x-ray"` {
			t.Errorf("%s with no token: %d %q, want 401 with a challenge", path, none.Code, none.Header().Get("WWW-Authenticate"))
		}
		for name, tok := range map[string]string{"wrong": "xat_not-a-real-token", "expired": tokOld} {
			got := call(path, tok)
			if got.Code != 401 || got.Header().Get("WWW-Authenticate") != `Bearer realm="x-ray"` {
				t.Errorf("%s with a %s token: %d %q, want 401 with a challenge", path, name, got.Code, got.Header().Get("WWW-Authenticate"))
			}
		}
		same(path+" with no token, against an existing tenant", none, call("/mcp/t/secret", ""))
	}
	unknown := call("/mcp/t/no-such-tenant", tokA)
	if unknown.Code != 404 {
		t.Fatalf("a valid token on an unknown tenant must be 404, got %d", unknown.Code)
	}
	same("a valid token on a tenant it was not granted", call("/mcp/t/secret", tokA), unknown)
	same("a valid token on an invalid tenant key", call("/mcp/t/NOT_VALID!", tokAll), unknown)
	if c := call("/mcp/t/alpha", tokA).Code; c != 200 {
		t.Fatalf("a granted token must reach its tenant, got %d", c)
	}
	if c := call("/mcp/t/secret", tokAll).Code; c != 200 {
		t.Fatalf("a token granted every tenant must reach it, got %d", c)
	}
}

// Local open mode asks no token: the path names the tenant, an unknown one is
// 404 and a known one opens.
func TestTenantRouter_OpenModeServesByPathAndUnknownIs404(t *testing.T) {
	ctx := context.Background()
	st, err := access.OpenSQLite(filepath.Join(t.TempDir(), "x.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	svc := access.NewService(st)
	_ = svc.Load(ctx)
	_, _ = svc.CreateTenant(ctx, "alpha", "", "")
	reg := engine.NewRegistry(hashEmbedder{dims: 16}, engine.EmbedFingerprint{Model: "hash", Dims: 16, MaxInputChars: 8192}, 1, 0, false, zerolog.Nop())
	router := newTenantRouter(svc, reg, reg, "", zerolog.Nop())
	router.open = true
	init := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"0"}}}`
	for path, want := range map[string]int{"/mcp/t/alpha": 200, "/mcp/t/no-such-tenant": 404, "/mcp/t/NOT_VALID!": 404} {
		r := httptest.NewRequest("POST", path, strings.NewReader(init))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Accept", "application/json, text/event-stream")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		if w.Code != want {
			t.Errorf("open mode %s: %d, want %d", path, w.Code, want)
		}
	}
}

// The plain endpoint of a server with a store: its notes are read by every agent,
// and the tools say so. Once there is a tenant, remember does not take there what
// belongs to one.
func TestPlainRemember_WithTenantsSaysItIsShared(t *testing.T) {
	for name, tc := range map[string]struct {
		shared          func() bool
		says, takesName bool
	}{
		"no store":         {nil, false, true},
		"store, no tenant": {func() bool { return false }, true, true},
		"store, a tenant":  {func() bool { return true }, true, false},
	} {
		t.Run(name, func(t *testing.T) {
			reg := engine.NewRegistry(hashEmbedder{dims: 16}, engine.EmbedFingerprint{Model: "hash", Dims: 16, MaxInputChars: 8192}, 1, 0, true, zerolog.Nop())
			reg.SetSnapshotDir(t.TempDir())
			srv := httptest.NewServer(mcpserver.NewReadOnly(mcpserver.Deps{Resolver: reg, Logger: zerolog.Nop(), Memory: reg, MemoryMap: "session", SharedNotes: tc.shared}))
			defer srv.Close()
			c := &mcpClient{t: t, url: srv.URL}
			if code := c.init(); code != 200 {
				t.Fatalf("init: %d", code)
			}
			c.n++
			_, raw := c.post(map[string]any{"jsonrpc": "2.0", "id": c.n, "method": "tools/list"})
			var list struct {
				Result struct {
					Tools []struct{ Name, Description string }
				}
			}
			if err := json.Unmarshal(raw, &list); err != nil {
				t.Fatal(err)
			}
			for _, tool := range list.Result.Tools {
				if tool.Name != "remember" && tool.Name != "recall" && tool.Name != "forget" {
					continue
				}
				if own := strings.Contains(strings.ToLower(tool.Description), "your own notes"); own == tc.says {
					t.Errorf("%s calls the notes the caller's own: %v", tool.Name, own)
				}
			}
			out, isErr := c.call("remember", map[string]any{"text": "for one team", "project": "lab", "name": "plan"})
			if isErr == tc.takesName {
				t.Errorf("a project memory: error %v, %s", isErr, out)
			}
			out, isErr = c.call("remember", map[string]any{"text": "for everyone"})
			if isErr || strings.Contains(out, "every agent of this server can read") != tc.says {
				t.Errorf("a note: error %v, %s", isErr, out)
			}
			if out, _ = c.call("recall", nil); strings.Contains(out, "for one team") != tc.takesName {
				t.Errorf("recall: %s", out)
			}
		})
	}
}
