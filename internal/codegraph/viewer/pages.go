package viewer

import (
	"context"
	"net/http"
	"strconv"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/graph"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/index"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
)

// The reads behind the graph page. The memory server, serve-snapshots and serve each
// find a graph in their own way; what they answer is the same.

// GraphPage answers GET /graph?project=… with the whole graph: titles and edges, no bodies.
func GraphPage(find func(ctx context.Context, project string) (*graph.Graph, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		g, err := find(r.Context(), r.URL.Query().Get("project"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		writeJSON(w, g.Dump())
	}
}

// NodePage answers GET /node?qn=… with one node's content and relationships, as
// get_graph_node does.
func NodePage(find func(ctx context.Context, qn string) (*graph.Graph, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		qn := r.URL.Query().Get("qn")
		if qn == "" {
			http.Error(w, "qn query param required", http.StatusBadRequest)
			return
		}
		g, err := find(r.Context(), qn)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		out, ok := mcpserver.NodeJSON(g, qn)
		if !ok {
			http.Error(w, "node not found", http.StatusNotFound)
			return
		}
		writeJSON(w, out)
	}
}

// Query is what the page's search box asks for.
type Query struct {
	Project, Text string
	Limit         int // 0: the search's own default
	Kinds         map[string]bool
	Select        index.Select
	Cutoff        bool
}

// SearchPage answers GET /search?q=…&kind=all|code|docs&limit=…&project=…&attr=k=v
// &order=key[:desc]&cutoff=gap with the search of search_graph and search_graph_docs.
func SearchPage(search func(ctx context.Context, q Query) (string, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		v := r.URL.Query()
		q := Query{Project: v.Get("project"), Text: v.Get("q"), Kinds: mcpserver.KindsForFilter(v.Get("kind")), Cutoff: v.Get("cutoff") == "gap"}
		if q.Text == "" {
			http.Error(w, "q query param required", http.StatusBadRequest)
			return
		}
		var err error
		if q.Select.Attr, err = index.ParseAttrFilter(v.Get("attr")); err == nil {
			q.Select.Order, err = index.ParseOrder(v.Get("order"))
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if n, err := strconv.Atoi(v.Get("limit")); err == nil && n > 0 {
			q.Limit = n
		}
		out, err := search(r.Context(), q)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(out))
	}
}

// MapSearch searches the maps of deps, so a search from the page counts like one of the
// MCP tools.
func MapSearch(deps mcpserver.Deps) func(ctx context.Context, q Query) (string, error) {
	return func(ctx context.Context, q Query) (string, error) {
		out, err := mcpserver.SearchDirect(ctx, deps, q.Project, q.Text, q.Limit, q.Kinds, q.Select, q.Cutoff)
		if err != nil {
			deps.Logger.Error().Err(err).Str("q", q.Text).Msg("search failed")
		}
		return out, err
	}
}
