package main

// Auth mode: with -require-token no route answers without an agent's token
// except /healthz and the sign-in form (ADR-069). It sits in front of every
// route, MCP and UI alike.
//
//   - /mcp/t/<tenant> and /mcp/admin need a valid bearer token here, so an
//     unknown tenant name is not learned by probing; their own handlers then
//     check the tenant grant and the admin flag. A browser session does not
//     open them: they are for agents, which send a header.
//   - Every other route (the plain /mcp, the UI page and the JSON it reads, /ws)
//     is the platform's, not a tenant's, and needs an agent granted every
//     tenant ("*"): a tenant-limited agent reaches shared maps through its own
//     tenant path and cannot write to the shared notes.
//   - A browser signs in at /login with the token in a POST body; it never goes
//     in a URL. The cookie holds a random session id. The server keeps the
//     session in memory with the token's hash, never the token, and looks the
//     agent up by that hash on every request, so a rotated, deleted or expired
//     token ends its sessions at once. A restart ends every session.

import (
	"net/http"
	"strings"
	"time"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/httpguard"
)

func authOnly(svc *access.Service, next http.Handler) http.Handler {
	sessions := httpguard.NewSessions(httpguard.SessionTTL)
	checkLogin := func(r *http.Request, tok string) (string, time.Time, bool) {
		a, ok := svc.Authenticate(r.Context(), tok)
		if !ok || !a.Allows("*") {
			return "", time.Time{}, false
		}
		return access.HashToken(tok), a.ExpiresAt, true
	}
	deny := func(w http.ResponseWriter, r *http.Request) {
		if httpguard.WantsPage(r) {
			http.Redirect(w, r, "/login", http.StatusSeeOther)
			return
		}
		w.Header().Set("WWW-Authenticate", `Bearer realm="x-ray"`)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		if path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		if httpguard.Login(w, r, sessions, checkLogin) {
			return
		}
		tenantRoute := strings.HasPrefix(path, "/mcp/t/") || path == "/mcp/admin" || path == "/mcp/admin/"

		var (
			a  access.Agent
			ok bool
		)
		if auth := r.Header.Get("Authorization"); len(auth) > 7 && strings.EqualFold(auth[:7], "bearer ") {
			a, ok = svc.Authenticate(r.Context(), strings.TrimSpace(auth[7:]))
		} else if !tenantRoute {
			if ses, live := sessions.Get(r); live {
				a, ok = svc.ByHash(r.Context(), ses.Subject)
			}
		}
		if !ok || (!tenantRoute && !a.Allows("*")) {
			deny(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}
