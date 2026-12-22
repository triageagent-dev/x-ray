package xray

import (
	"context"
	"strings"
	"testing"

	"github.com/rs/zerolog"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/graph"
	recallmcp "github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

type oneMap struct {
	recallmcp.Resolver
	g *graph.Graph
}

func (m oneMap) ResolveByQN(context.Context, string) (recallmcp.Resolved, error) {
	return recallmcp.Resolved{Label: "m", Graph: m.g}, nil
}

// The voice tool takes the arguments its description and replies speak of.
func TestVoiceImpact_TakesDirectionAndExcludeTests(t *testing.T) {
	g := graph.New()
	call := func(src, name string) parser.EdgeInfo {
		return parser.EdgeInfo{Kind: "calls", Source: "x.go::" + src, Target: name, File: "x.go",
			Extra: map[string]string{"callName": name, "bare": "1"}}
	}
	g.Build(graph.RepoGraph{Repo: "m", Nodes: []parser.NodeInfo{
		{Kind: "Func", Name: "caller", FilePath: "x.go"}, {Kind: "Func", Name: "seed", FilePath: "x.go"},
		{Kind: "Func", Name: "callee", FilePath: "x.go"}, {Kind: "Test", Name: "TestSeed", FilePath: "x.go", IsTest: true},
	}, Edges: []parser.EdgeInfo{call("caller", "seed"), call("seed", "callee"), call("TestSeed", "seed")}})

	for _, tool := range buildMemsnapVoiceTools(&recallmcp.Deps{Resolver: oneMap{g: g}}, 0, zerolog.Nop()) {
		if tool.decl.Name != "get_graph_impact" {
			continue
		}
		for _, arg := range []string{"direction", "exclude_tests"} {
			if tool.decl.Parameters.Properties[arg] == nil {
				t.Errorf("%s is not declared", arg)
			}
		}
		out, err := tool.handler(context.Background(), map[string]any{
			"seeds": []any{"m//x.go::seed"}, "direction": "callers", "exclude_tests": true})
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(out, "x.go::caller") || strings.Contains(out, "x.go::callee") || strings.Contains(out, "TestSeed") {
			t.Errorf("want the caller only: %s", out)
		}
		return
	}
	t.Fatal("no get_graph_impact voice tool")
}
