package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/httpguard"
)

func authFixture(t *testing.T) (http.Handler, map[string]string) {
	t.Helper()
	h, tok, _ := authFixtureSvc(t)
	return h, tok
}

func authFixtureSvc(t *testing.T) (http.Handler, map[string]string, *access.Service) {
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
	return authOnly(svc, httpguard.NewSessions(httpguard.SessionTTL), mux), tok, svc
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
	// A tenant agent reaches its tenant routes and reads the UI (filtered by its
	// grants); the plain /mcp, /metrics and writes are the platform's.
	for _, p := range []string{"/mcp/t/den", "/mcp/t/den/x", "/mcp/admin", "/ui", "/graph", "/projects", "/ws", "/status", "/search", "/node"} {
		if w := do(h, p, tok["den"], nil); w.Code != 200 {
			t.Errorf("%s with a tenant token: %d", p, w.Code)
		}
	}
	for _, p := range []string{"/mcp", "/metrics"} {
		if w := do(h, p, tok["den"], nil); w.Code != 401 {
			t.Errorf("%s with a tenant-limited token: %d", p, w.Code)
		}
	}
	r := httptest.NewRequest("POST", "/graph", nil)
	r.Header.Set("Authorization", "Bearer "+tok["den"])
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 401 {
		t.Errorf("a tenant token must not write through a UI route: %d", w.Code)
	}
}

func post(h http.Handler, path, form string, cookie *http.Cookie) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", path, strings.NewReader(form))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if cookie != nil {
		r.AddCookie(cookie)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func sessionCookie(t *testing.T, w *httptest.ResponseRecorder) *http.Cookie {
	t.Helper()
	for _, k := range w.Result().Cookies() {
		if k.Name == httpguard.SessionCookie {
			return k
		}
	}
	t.Fatalf("no session cookie: %d %v", w.Code, w.Result().Cookies())
	return nil
}

func TestAuthMode_TheBrowserSignsInWithAForm(t *testing.T) {
	h, tok, svc := authFixtureSvc(t)

	// A token in the URL opens nothing and sets nothing.
	if w := do(h, "/ui?token="+tok["platform"], "", nil); w.Code == 200 || w.Code == http.StatusSeeOther && w.Header().Get("Location") != "/login" ||
		len(w.Result().Cookies()) != 0 {
		t.Fatalf("?token= must not sign in: %d %q %v", w.Code, w.Header().Get("Location"), w.Result().Cookies())
	}
	// A browser opening the UI signed out is sent to the form.
	r := httptest.NewRequest("GET", "/ui", nil)
	r.Header.Set("Accept", "text/html")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusSeeOther || w.Header().Get("Location") != "/login" {
		t.Fatalf("signed-out browser: %d %q", w.Code, w.Header().Get("Location"))
	}
	if w := do(h, "/login", "", nil); w.Code != 200 {
		t.Fatalf("the form must answer without a token: %d", w.Code)
	}
	if w := post(h, "/login", "token=xat_wrong", nil); w.Code != http.StatusUnauthorized || len(w.Result().Cookies()) != 0 {
		t.Fatalf("a wrong token must not sign in: %d", w.Code)
	}

	w = post(h, "/login", "token="+tok["platform"], nil)
	if w.Code != http.StatusSeeOther || w.Header().Get("Location") != "/ui" {
		t.Fatalf("sign in: %d %q", w.Code, w.Header().Get("Location"))
	}
	c := sessionCookie(t, w)
	if strings.Contains(c.Value, tok["platform"]) || strings.Contains(c.Value, access.HashToken(tok["platform"])) ||
		!c.HttpOnly || c.SameSite != http.SameSiteStrictMode {
		t.Fatalf("the cookie must be an opaque session id: %+v", c)
	}
	if w := do(h, "/graph", "", c); w.Code != 200 {
		t.Fatalf("the session must open the JSON the UI reads: %d", w.Code)
	}
	if w := do(h, "/mcp/t/den", "", c); w.Code != 401 {
		t.Fatalf("a browser session must not open an agent route: %d", w.Code)
	}
	if w := do(h, "/graph", "", &http.Cookie{Name: httpguard.SessionCookie, Value: "forged"}); w.Code != 401 {
		t.Fatalf("a forged cookie: %d", w.Code)
	}

	// Rotating the token ends the session at once.
	if _, err := svc.RotateAgent(context.Background(), "platform", 0); err != nil {
		t.Fatal(err)
	}
	if w := do(h, "/graph", "", c); w.Code != 401 {
		t.Fatalf("a session outlived its rotated token: %d", w.Code)
	}
}

func TestAuthMode_LogoutEndsTheSession(t *testing.T) {
	h, tok := authFixture(t)
	c := sessionCookie(t, post(h, "/login", "token="+tok["platform"], nil))
	if w := post(h, "/logout", "", c); w.Code != http.StatusSeeOther {
		t.Fatalf("logout: %d", w.Code)
	}
	if w := do(h, "/graph", "", c); w.Code != 401 {
		t.Fatalf("a session after logout: %d", w.Code)
	}
}

// The UI shows a tenant agent the shared maps and its own tenant's memory, and
// an agent granted every tenant all of it.
func TestAuthMode_TheUIShowsWhatTheGrantsAllow(t *testing.T) {
	var seen func(string) bool
	var got bool
	_, tok, svc := authFixtureSvc(t)
	_, _ = svc.CreateTenant(context.Background(), "cc", "", "")
	ccTok, _ := svc.CreateAgent(context.Background(), "cc-bot", []string{"cc"}, false, 0)
	capture := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen, got = pageVisibility(r, func(string) bool { return false }), true
	})
	h := authOnly(svc, httpguard.NewSessions(httpguard.SessionTTL), capture)
	check := func(token string) func(string) bool {
		got = false
		r := httptest.NewRequest("GET", "/projects", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		h.ServeHTTP(httptest.NewRecorder(), r)
		if !got {
			t.Fatal("request did not reach the handler")
		}
		return seen
	}
	v := check(ccTok)
	if v == nil || !v("mem.cc") || v("mem.den") || !v("xray") {
		t.Fatal("a tenant agent must see its own memory and the shared maps, and no other tenant's memory")
	}
	if v := check(tok["platform"]); v != nil {
		t.Fatal("an agent granted every tenant must see everything")
	}
}
