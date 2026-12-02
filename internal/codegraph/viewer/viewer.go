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
	"strconv"
	"strings"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/index"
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
	mux.HandleFunc("GET /graph", func(w http.ResponseWriter, r *http.Request) {
		res, err := m.ResolveMap(r.Context(), r.URL.Query().Get("project"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		writeJSON(w, res.Graph.Dump())
	})
	mux.HandleFunc("GET /node", func(w http.ResponseWriter, r *http.Request) {
		qn := r.URL.Query().Get("qn")
		if qn == "" {
			http.Error(w, "qn query param required", http.StatusBadRequest)
			return
		}
		res, err := m.ResolveByQN(r.Context(), qn)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		out, ok := mcpserver.NodeJSON(res.Graph, qn)
		if !ok {
			http.Error(w, "node not found", http.StatusNotFound)
			return
		}
		writeJSON(w, out)
	})
	mux.HandleFunc("GET /search", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("q")
		if q == "" {
			http.Error(w, "q query param required", http.StatusBadRequest)
			return
		}
		attr, err := index.ParseAttrFilter(r.URL.Query().Get("attr"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		order, err := index.ParseOrder(r.URL.Query().Get("order"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		limit := 0
		if v := r.URL.Query().Get("limit"); v != "" {
			if n, err := strconv.Atoi(v); err == nil && n > 0 {
				limit = n
			}
		}
		out, err := mcpserver.SearchDirect(r.Context(), deps,
			r.URL.Query().Get("project"), q, limit,
			mcpserver.KindsForFilter(r.URL.Query().Get("kind")), index.Select{Attr: attr, Order: order},
			r.URL.Query().Get("cutoff") == "gap")
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(out))
	})
	return http.StripPrefix(strings.TrimSuffix(prefix, "/"), mux)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
