package viewer

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/graph"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

type fakeMaps struct{ g *graph.Graph }

func (f fakeMaps) Resolve(context.Context, string, string) ([]mcpserver.Resolved, error) {
	return nil, errors.New("not used")
}
func (f fakeMaps) ResolveByQN(_ context.Context, qn string) (mcpserver.Resolved, error) {
	if !strings.HasPrefix(qn, "svc//") {
		return mcpserver.Resolved{}, errors.New("unknown map")
	}
	return mcpserver.Resolved{Label: "svc", Graph: f.g}, nil
}
func (f fakeMaps) ResolveMap(_ context.Context, label string) (mcpserver.Resolved, error) {
	if label != "svc" && label != "" {
		return mcpserver.Resolved{}, errors.New("unknown map " + label)
	}
	return mcpserver.Resolved{Label: "svc", Graph: f.g}, nil
}
func (f fakeMaps) UpdateByPaths(context.Context, []string) (int, int, int, []string, error) {
	return 0, 0, 0, nil, nil
}
func (f fakeMaps) RecordSearch(string, int) {}
func (f fakeMaps) Metrics() map[string]any  { return map[string]any{"maps": 1} }
func (f fakeMaps) ProjectList() []engine.ProjectInfo {
	return []engine.ProjectInfo{{Label: "svc", Loaded: true}}
}

func testHandler(t *testing.T, prefix string) http.Handler {
	t.Helper()
	g := graph.New()
	g.Build(graph.RepoGraph{Repo: "svc", Nodes: []parser.NodeInfo{
		{Kind: "service", Name: "frontend", FilePath: "catalog.json", Content: "frontend calls cart"},
		{Kind: "service", Name: "cart", FilePath: "catalog.json", Content: "cart"},
	}})
	m := fakeMaps{g: g}
	return Handler(prefix, m, mcpserver.Deps{Resolver: m, Logger: zerolog.Nop()}, "v-test")
}

func get(h http.Handler, path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
	return w
}

func TestPageIsServedUnderThePrefix(t *testing.T) {
	h := testHandler(t, "/xray/v1/maps/")
	w := get(h, "/xray/v1/maps/")
	if w.Code != 200 {
		t.Fatalf("page: %d", w.Code)
	}
	body := w.Body.String()
	if !strings.Contains(body, `<head><base href="/xray/v1/maps/">`) {
		t.Error("page has no <base> for its prefix")
	}
	if !strings.Contains(body, `name="xray-stream" content="off"`) {
		t.Error("page would dial /ws, which this host does not serve")
	}
	if strings.Contains(body, `href="/ui/about"`) {
		t.Error("About link points at /ui/about, which this host does not serve")
	}
	if w.Header().Get("Cache-Control") != "no-store" {
		t.Error("page is cacheable across builds")
	}
}

func TestEndpointsAnswerBeneathThePrefix(t *testing.T) {
	h := testHandler(t, "/v1/maps/")

	var projects []engine.ProjectInfo
	w := get(h, "/v1/maps/projects")
	if err := json.Unmarshal(w.Body.Bytes(), &projects); err != nil || len(projects) != 1 || projects[0].Label != "svc" {
		t.Fatalf("projects: %d %s", w.Code, w.Body)
	}

	w = get(h, "/v1/maps/graph?project=svc")
	var dump struct{ Nodes []struct{ QN string } }
	if err := json.Unmarshal(w.Body.Bytes(), &dump); err != nil || len(dump.Nodes) != 2 {
		t.Fatalf("graph: %d %s", w.Code, w.Body)
	}
	if w := get(h, "/v1/maps/graph?project=nope"); w.Code != http.StatusNotFound {
		t.Errorf("unknown map: %d", w.Code)
	}

	if w := get(h, "/v1/maps/node?qn=svc//catalog.json::frontend"); w.Code != 200 {
		t.Errorf("node: %d %s", w.Code, w.Body)
	}
	if w := get(h, "/v1/maps/node"); w.Code != http.StatusBadRequest {
		t.Errorf("node without qn: %d", w.Code)
	}
	if w := get(h, "/v1/maps/search"); w.Code != http.StatusBadRequest {
		t.Errorf("search without q: %d", w.Code)
	}
	if w := get(h, "/v1/maps/search?q=x&attr=bad"); w.Code != http.StatusBadRequest {
		t.Errorf("search with a bad attr: %d", w.Code)
	}

	var v map[string]string
	if err := json.Unmarshal(get(h, "/v1/maps/version").Body.Bytes(), &v); err != nil || v["version"] != "v-test" {
		t.Errorf("version: %v", v)
	}
	if w := get(h, "/v1/maps/metrics"); !strings.Contains(w.Body.String(), `"maps"`) {
		t.Errorf("metrics: %s", w.Body)
	}
}

func TestOnlyReadsAreServed(t *testing.T) {
	h := testHandler(t, "/v1/maps/")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/maps/graph", nil))
	if w.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST /graph: %d", w.Code)
	}
}
