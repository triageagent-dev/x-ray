package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
)

func authFixture(t *testing.T) (http.Handler, map[string]string) {
	t.Helper()
	ctx := context.Background()
	st, err := access.OpenSQLite(filepath.Join(t.TempDir(), "x.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	svc := access.NewService(st)
	if err := svc.Load(ctx); err != nil {
		t.Fatal(err)
	}
	_, _ = svc.CreateTenant(ctx, "den", "", "")
	tok := map[string]string{}
	tok["platform"], _ = svc.CreateAgent(ctx, "platform", []string{"*"}, false, 0)
	tok["den"], _ = svc.CreateAgent(ctx, "den-bot", []string{"den"}, false, 0)
	mux := http.NewServeMux()
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	for _, p := range []string{"/healthz", "/mcp", "/mcp/t/den", "/mcp/t/den/x", "/mcp/admin", "/ui", "/graph", "/projects", "/ws", "/status", "/metrics", "/search", "/node", "/version"} {
		mux.Handle(p, ok)
	}
	return authOnly(svc, mux), tok
}

func do(h http.Handler, path, bearer string, cookie *http.Cookie) *httptest.ResponseRecorder {
	r := httptest.NewRequest("GET", path, nil)
	if bearer != "" {
		r.Header.Set("Authorization", "Bearer "+bearer)
	}
	if cookie != nil {
		r.AddCookie(cookie)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestAuthMode_NothingAnswersWithoutAToken(t *testing.T) {
	h, tok := authFixture(t)
	for _, p := range []string{"/mcp", "/mcp/t/den", "/mcp/t/nobody", "/mcp/admin", "/ui", "/graph", "/projects", "/ws", "/status", "/metrics", "/search", "/node", "/version"} {
		if w := do(h, p, "", nil); w.Code != 401 {
			t.Errorf("%s without a token: %d", p, w.Code)
		}
		if w := do(h, p, "xat_wrong", nil); w.Code != 401 {
			t.Errorf("%s with a wrong token: %d", p, w.Code)
		}
	}
	if w := do(h, "/healthz", "", nil); w.Code != 200 {
		t.Errorf("/healthz must stay open for probes: %d", w.Code)
	}
	// A platform agent (every tenant) reaches everything.
	for _, p := range []string{"/mcp", "/ui", "/graph", "/projects", "/ws", "/mcp/t/den", "/mcp/admin"} {
		if w := do(h, p, tok["platform"], nil); w.Code != 200 {
			t.Errorf("%s with a platform token: %d", p, w.Code)
		}
	}
	// A tenant agent reaches tenant routes only; the shared surfaces are the platform's.
	for _, p := range []string{"/mcp/t/den", "/mcp/t/den/x", "/mcp/admin"} {
		if w := do(h, p, tok["den"], nil); w.Code != 200 {
			t.Errorf("%s with a tenant token must reach the handler that checks the grant: %d", p, w.Code)
		}
	}
	for _, p := range []string{"/mcp", "/ui", "/graph", "/projects", "/ws", "/status", "/metrics", "/search", "/node"} {
		if w := do(h, p, tok["den"], nil); w.Code != 401 {
			t.Errorf("%s with a tenant-limited token: %d", p, w.Code)
		}
	}
}

func TestAuthMode_TheBrowserTradesTheTokenForACookie(t *testing.T) {
	h, tok := authFixture(t)
	w := do(h, "/ui?token="+tok["platform"], "", nil)
	if w.Code != http.StatusSeeOther || w.Header().Get("Location") != "/ui" {
		t.Fatalf("redirect: %d %q", w.Code, w.Header().Get("Location"))
	}
	var c *http.Cookie
	for _, k := range w.Result().Cookies() {
		if k.Name == authCookie {
			c = k
		}
	}
	if c == nil || !c.HttpOnly || c.SameSite != http.SameSiteStrictMode {
		t.Fatalf("cookie: %+v", c)
	}
	if w := do(h, "/graph", "", c); w.Code != 200 {
		t.Fatalf("the cookie must authenticate the JSON the UI reads: %d", w.Code)
	}
	if w := do(h, "/ui?token=xat_wrong", "", nil); w.Code != 401 {
		t.Fatalf("a wrong token at /ui: %d", w.Code)
	}
	if w := do(h, "/ui?token="+tok["den"], "", nil); w.Code != 401 {
		t.Fatalf("a tenant-limited token must not open the platform UI: %d", w.Code)
	}
	if w := do(h, "/graph", "", &http.Cookie{Name: authCookie, Value: "forged"}); w.Code != 401 {
		t.Fatalf("a forged cookie: %d", w.Code)
	}
}
