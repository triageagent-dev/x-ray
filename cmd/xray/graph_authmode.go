package main

// Auth mode: with -require-token no route answers without an agent's token
// except /healthz (ADR-069). It sits in front of every route, MCP and UI alike.
//
//   - /mcp/t/<tenant> and /mcp/admin need a valid token here, so an unknown
//     tenant name is not learned by probing; their own handlers then check the
//     tenant grant and the admin flag.
//   - Every other route (the plain /mcp, the UI page and the JSON it reads, /ws)
//     is the platform's, not a tenant's, and needs an agent granted every
//     tenant ("*"): a tenant-limited agent reaches shared maps through its own
//     tenant path and cannot write to the shared notes.
//   - A browser cannot attach a header to a page load or a WebSocket, so
//     /ui?token=<token> checks the token, keeps it in an HttpOnly cookie and
//     redirects to /ui without it.

import (
	"net/http"
	"net/url"
	"strings"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
)

const authCookie = "xray_token"

func authOnly(svc *access.Service, next http.Handler) http.Handler {
	deny := func(w http.ResponseWriter) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="x-ray"`)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}
	token := func(r *http.Request) string {
		if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
			return strings.TrimSpace(auth[len("Bearer "):])
		}
		if c, err := r.Cookie(authCookie); err == nil {
			return c.Value
		}
		return ""
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		if path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		// The browser's way in: swap ?token= for a cookie.
		if (path == "/ui" || path == "/ui/") && r.URL.Query().Get("token") != "" {
			t := r.URL.Query().Get("token")
			if a, ok := svc.Authenticate(r.Context(), t); !ok || !a.Allows("*") {
				deny(w)
				return
			}
			http.SetCookie(w, &http.Cookie{Name: authCookie, Value: t, Path: "/", HttpOnly: true, SameSite: http.SameSiteStrictMode,
				Secure: r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https")})
			q := r.URL.Query()
			q.Del("token")
			dest := url.URL{Path: path, RawQuery: q.Encode()}
			http.Redirect(w, r, dest.String(), http.StatusSeeOther)
			return
		}
		a, ok := svc.Authenticate(r.Context(), token(r))
		if !ok {
			deny(w)
			return
		}
		tenantRoute := strings.HasPrefix(path, "/mcp/t/") || path == "/mcp/admin" || path == "/mcp/admin/"
		if !tenantRoute && !a.Allows("*") {
			deny(w)
			return
		}
		next.ServeHTTP(w, r)
	})
}
