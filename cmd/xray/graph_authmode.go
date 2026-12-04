package main

// Auth mode: with -require-token no route answers without an agent's token
// except /healthz and the sign-in form (ADR-069). It sits in front of every
// route, MCP and UI alike.
//
//   - /mcp/t/<tenant> and /mcp/admin need a valid bearer token here, so an
//     unknown tenant name is not learned by probing; their own handlers then
//     check the tenant grant and the admin flag. A browser session does not
//     open them: they are for agents, which send a header.
//   - The UI (its page, the JSON it reads and /ws, GET only) opens for any
//     agent. What it shows follows the agent's grants (pageVisibility): the
//     shared maps, plus the memory of each tenant it holds; an agent granted
//     every tenant ("*") sees every tenant's memory.
//   - Every other route (the plain /mcp, /metrics, writes) is the platform's
//     and needs an agent granted every tenant ("*").
//   - A browser signs in at /login with the token in a POST body; it never goes
//     in a URL. The cookie holds a random session id. The server keeps the
//     session in memory with the token's hash, never the token, and looks the
//     agent up by that hash on every request, so a rotated, deleted or expired
//     token ends its sessions at once. A restart ends every session.

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/httpguard"
)

type agentCtxKey struct{}

func withAgent(ctx context.Context, a access.Agent) context.Context {
	return context.WithValue(ctx, agentCtxKey{}, a)
}

func agentFrom(ctx context.Context) (access.Agent, bool) {
	a, ok := ctx.Value(agentCtxKey{}).(access.Agent)
	return a, ok
}

// uiRoute is a read the UI makes: open to any signed-in agent, filtered by its grants.
func uiRoute(r *http.Request) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return false
	}
	switch p := r.URL.Path; p {
	case "/ui", "/ws", "/projects", "/graph", "/search", "/node", "/status", "/version":
		return true
	default:
		return strings.HasPrefix(p, "/ui/")
	}
}

// pageVisibility is what the UI may show this request. With a signed-in agent:
// everything for one granted every tenant, else the shared maps and the memory
// of the tenants it holds. With none (no auth mode), the server's rule.
func pageVisibility(r *http.Request, fallback func(string) bool) func(string) bool {
	a, ok := agentFrom(r.Context())
	if !ok {
		return fallback
	}
	if a.Allows("*") {
		return nil
	}
	own := map[string]bool{}
	for _, t := range a.Tenants {
		own[engine.TenantMapLabel(t)] = true
	}
	return func(label string) bool {
		if strings.HasPrefix(label, engine.TenantLabelPrefix) {
			return own[label]
		}
		return true
	}
}

func authOnly(svc *access.Service, next http.Handler) http.Handler {
	sessions := httpguard.NewSessions(httpguard.SessionTTL)
	checkLogin := func(r *http.Request, tok string) (string, time.Time, bool) {
		a, ok := svc.Authenticate(r.Context(), tok)
		if !ok {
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
		if !ok || (!tenantRoute && !uiRoute(r) && !a.Allows("*")) {
			deny(w, r)
			return
		}
		next.ServeHTTP(w, r.WithContext(withAgent(r.Context(), a)))
	})
}
