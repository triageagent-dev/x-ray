// Package viewer serves the browser graph page and the read endpoints it
// calls (projects, graph, node, search, version, metrics) from a map
// registry, under a path prefix of a host that has its own routes. The
// standalone `xray graph serve-snapshots` mounts the same page at /ui next to
// root-level endpoints; the main server cannot give those names up, so it
// mounts this under /v1/maps/, behind its own sign-in.
package viewer

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/graph"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/ui"
)

// Maps is what the page reads: the registry behind the MCP tools plus the
// project list and the whole-graph resolve the page needs.
type Maps interface {
	mcpserver.Resolver
	ProjectList() []engine.ProjectInfo
	ResolveMap(ctx context.Context, label string) (mcpserver.Resolved, error)
}

// Handler serves the page at prefix (for example "/v1/maps/") and its
// endpoints beneath it. prefix is the full public path, base path included:
// it is the page's <base>. The caller routes prefix to the handler and puts
// its own authentication in front; Handler does no authentication.
func Handler(prefix string, m Maps, deps mcpserver.Deps, version string) http.Handler {
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	page := ui.PageFor(prefix, false)
	mux := http.NewServeMux()
	noStore := func(w http.ResponseWriter, ctype, body string) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", ctype)
		_, _ = w.Write([]byte(body))
	}
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		noStore(w, "text/html; charset=utf-8", page)
	})
	mux.HandleFunc("GET /version", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]string{"version": version})
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, m.Metrics())
	})
	mux.HandleFunc("GET /projects", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, m.ProjectList())
	})
	graphOf := func(r mcpserver.Resolved, err error) (*graph.Graph, error) { return r.Graph, err }
	mux.HandleFunc("GET /graph", GraphPage(func(ctx context.Context, project string) (*graph.Graph, error) {
		return graphOf(m.ResolveMap(ctx, project))
	}))
	mux.HandleFunc("GET /node", NodePage(func(ctx context.Context, qn string) (*graph.Graph, error) {
		return graphOf(m.ResolveByQN(ctx, qn))
	}))
	mux.HandleFunc("GET /search", SearchPage(MapSearch(deps)))
	return http.StripPrefix(strings.TrimSuffix(prefix, "/"), mux)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
