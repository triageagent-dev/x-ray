package httpguard

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// token is a fixed test value, long enough for MinTokenLen and low-entropy on purpose
// so secret scanners do not read it as a credential.
const token = "test-token-test-token"

func serve(cfg Config, method, target string, hdr map[string]string) *httptest.ResponseRecorder {
	h := Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}), cfg)
	req := httptest.NewRequest(method, target, nil)
	for k, v := range hdr {
		if k == "Host" {
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestIsLoopback(t *testing.T) {
	for addr, want := range map[string]bool{
		"127.0.0.1:8084": true, "localhost:8084": true, "[::1]:8084": true, "127.0.0.2:1": true,
		":8084": false, "0.0.0.0:8084": false, "[::]:8084": false, "10.0.0.5:8084": false, "garbage": false,
	} {
		if got := IsLoopback(addr); got != want {
			t.Errorf("IsLoopback(%q) = %v, want %v", addr, got, want)
		}
	}
}

// DNS rebinding: the page resolves its own name to 127.0.0.1, so the request
// reaches a loopback listener carrying the attacker's hostname — and its own
// origin, which is why the Origin check alone cannot stop it.
func TestLoopbackRefusesForeignHost(t *testing.T) {
	cfg := Config{Addr: "127.0.0.1:8084"}
	rebound := map[string]string{"Host": "evil.example:8084", "Origin": "http://evil.example:8084"}
	if rec := serve(cfg, http.MethodPost, "/update", rebound); rec.Code != http.StatusForbidden {
		t.Fatalf("rebound host: got %d, want 403", rec.Code)
	}
	for _, host := range []string{"localhost:8084", "127.0.0.1:8084", "[::1]:8084", "LOCALHOST:8084"} {
		if rec := serve(cfg, http.MethodGet, "/status", map[string]string{"Host": host}); rec.Code != http.StatusOK {
			t.Errorf("host %s: got %d, want 200", host, rec.Code)
		}
	}
	allowed := Config{Addr: "127.0.0.1:8084", AllowedHosts: []string{"devbox.lan"}}
	if rec := serve(allowed, http.MethodGet, "/status", map[string]string{"Host": "devbox.lan:8084"}); rec.Code != http.StatusOK {
		t.Fatalf("allowed host: got %d, want 200", rec.Code)
	}
}

// Every interface: the Host is whatever name the cluster or proxy uses, so it
// is only checked when the operator lists names.
func TestAllInterfacesSkipsHostCheckUnlessListed(t *testing.T) {
	svc := map[string]string{"Host": "xray-memory.tools.svc:8085"}
	if rec := serve(Config{Addr: ":8085"}, http.MethodGet, "/status", svc); rec.Code != http.StatusOK {
		t.Fatalf("unlisted: got %d, want 200", rec.Code)
	}
	if rec := serve(Config{Addr: ":8085", AllowedHosts: []string{"xray.example.com"}}, http.MethodGet, "/status", svc); rec.Code != http.StatusForbidden {
		t.Fatalf("listed elsewhere: got %d, want 403", rec.Code)
	}
}

func TestOrigin(t *testing.T) {
	cfg := Config{Addr: ":8085", AllowedOrigins: []string{"https://inspector.example/"}}
	cases := []struct {
		origin string
		want   int
	}{
		{"", http.StatusOK},                            // curl, MCP clients, hooks
		{"http://xray:8085", http.StatusOK},            // the UI's own origin
		{"https://inspector.example", http.StatusOK},   // listed
		{"https://evil.example", http.StatusForbidden}, // cross-site
		{"null", http.StatusForbidden},                 // sandboxed frame, file://
		{"http://xray:9999", http.StatusForbidden},     // same host, other port
	}
	for _, c := range cases {
		hdr := map[string]string{"Host": "xray:8085"}
		if c.origin != "" {
			hdr["Origin"] = c.origin
		}
		if rec := serve(cfg, http.MethodPost, "/mcp", hdr); rec.Code != c.want {
			t.Errorf("origin %q: got %d, want %d", c.origin, rec.Code, c.want)
		}
	}
}

func TestToken(t *testing.T) {
	cfg := Config{Addr: ":8085", Token: token}
	cases := []struct {
		name string
		hdr  map[string]string
		want int
	}{
		{"none", nil, http.StatusUnauthorized},
		{"wrong", map[string]string{"Authorization": "Bearer nope-nope-nope-nope"}, http.StatusUnauthorized},
		{"prefix of the token", map[string]string{"Authorization": "Bearer " + token[:10]}, http.StatusUnauthorized},
		{"bearer", map[string]string{"Authorization": "Bearer " + token}, http.StatusOK},
		{"bearer, any case", map[string]string{"Authorization": "bearer " + token}, http.StatusOK},
		{"the token as a cookie", map[string]string{"Cookie": SessionCookie + "=" + token}, http.StatusUnauthorized},
	}
	for _, c := range cases {
		rec := serve(cfg, http.MethodPost, "/mcp", c.hdr)
		if rec.Code != c.want {
			t.Errorf("%s: got %d, want %d", c.name, rec.Code, c.want)
		}
		if c.want == http.StatusUnauthorized && !strings.HasPrefix(rec.Header().Get("WWW-Authenticate"), "Bearer") {
			t.Errorf("%s: 401 without a Bearer challenge", c.name)
		}
	}
	// A token in a URL authenticates nothing, anywhere, and sets no cookie.
	for _, p := range []string{"/graph?token=" + token, "/ui?token=" + token} {
		if rec := serve(cfg, http.MethodGet, p, nil); rec.Code != http.StatusUnauthorized || len(rec.Result().Cookies()) != 0 {
			t.Fatalf("query token on %s: got %d with cookies %v", p, rec.Code, rec.Result().Cookies())
		}
	}
}

func TestBrowserLogin(t *testing.T) {
	h := Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }),
		Config{Addr: ":8085", Token: token})
	do := func(method, target, body string, hdr map[string]string, c *http.Cookie) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, target, strings.NewReader(body))
		if body != "" {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		if c != nil {
			req.AddCookie(c)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	html := map[string]string{"Accept": "text/html"}
	if rec := do("GET", "/ui", "", html, nil); rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/login" {
		t.Fatalf("a browser opening /ui signed out: %d %q", rec.Code, rec.Header().Get("Location"))
	}
	if rec := do("GET", "/login", "", html, nil); rec.Code != 200 || !strings.Contains(rec.Body.String(), `type="password"`) ||
		rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("login page: %d %q", rec.Code, rec.Header().Get("Cache-Control"))
	}
	if rec := do("POST", "/login", "token=wrong-wrong-wrong-wrong", nil, nil); rec.Code != http.StatusUnauthorized || len(rec.Result().Cookies()) != 0 {
		t.Fatalf("wrong token: %d %v", rec.Code, rec.Result().Cookies())
	}
	if rec := do("GET", "/login", "", html, nil); rec.Header().Get("Referrer-Policy") == "no-referrer" {
		t.Fatal("no-referrer makes the browser post the form with Origin: null, which is refused")
	}
	// A browser posts the form with its own origin; that must pass the origin check.
	rec := do("POST", "/login", "token="+token, map[string]string{"Origin": "http://example.com"}, nil)
	if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/ui" {
		t.Fatalf("sign in: %d %q", rec.Code, rec.Header().Get("Location"))
	}
	cs := rec.Result().Cookies()
	if len(cs) != 1 || cs[0].Name != SessionCookie || cs[0].Value == token || strings.Contains(cs[0].Value, token) ||
		!cs[0].HttpOnly || cs[0].SameSite != http.SameSiteStrictMode {
		t.Fatalf("cookie must hold a session id, not the token: %+v", cs)
	}
	ses := cs[0]
	if rec := do("GET", "/graph", "", nil, ses); rec.Code != 200 {
		t.Fatalf("the session must open the JSON the UI reads: %d", rec.Code)
	}
	if rec := do("GET", "/graph", "", nil, &http.Cookie{Name: SessionCookie, Value: "forged"}); rec.Code != http.StatusUnauthorized {
		t.Fatalf("forged session: %d", rec.Code)
	}
	if rec := do("GET", "/logout", "", nil, ses); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("logout must be a POST: %d", rec.Code)
	}
	if rec := do("POST", "/logout", "", nil, ses); rec.Code != http.StatusSeeOther {
		t.Fatalf("logout: %d", rec.Code)
	}
	if rec := do("GET", "/graph", "", nil, ses); rec.Code != http.StatusUnauthorized {
		t.Fatalf("a session after logout: %d", rec.Code)
	}
}

func TestSessionsExpire(t *testing.T) {
	s := NewSessions(time.Hour)
	now := time.Unix(1000, 0)
	s.now = func() time.Time { return now }
	id, ses, err := s.New("x", now.Add(10*time.Minute))
	if err != nil || !ses.Expires.Equal(now.Add(10*time.Minute)) {
		t.Fatalf("a token expiring sooner must cap the session: %v %v", ses.Expires, err)
	}
	r := httptest.NewRequest("GET", "/", nil)
	r.AddCookie(&http.Cookie{Name: SessionCookie, Value: id})
	if _, ok := s.Get(r); !ok {
		t.Fatal("live session not found")
	}
	now = now.Add(11 * time.Minute)
	if _, ok := s.Get(r); ok {
		t.Fatal("expired session still served")
	}
}

// Probes carry no token and hit the pod IP, so /healthz passes every check.
func TestHealthzIsOpen(t *testing.T) {
	cfg := Config{Addr: "127.0.0.1:8085", Token: token, AllowedHosts: []string{"x"}}
	if rec := serve(cfg, http.MethodGet, "/healthz", map[string]string{"Host": "10.1.2.3:8085", "Origin": "https://evil.example"}); rec.Code != http.StatusOK {
		t.Fatalf("got %d, want 200", rec.Code)
	}
}

func TestLoadToken(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "good")
	short := filepath.Join(dir, "short")
	_ = os.WriteFile(good, []byte("  "+token+"\n"), 0o600)
	_ = os.WriteFile(short, []byte("abc\n"), 0o600)
	if got, err := LoadToken(good); err != nil || got != token {
		t.Fatalf("LoadToken(good) = %q, %v", got, err)
	}
	if _, err := LoadToken(short); err == nil {
		t.Fatal("a 3-character token was accepted")
	}
	if _, err := LoadToken(filepath.Join(dir, "missing")); err == nil {
		t.Fatal("a missing file was accepted")
	}
}
