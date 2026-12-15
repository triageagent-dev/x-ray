package index

import (
	"context"
	"testing"

	"github.com/rs/zerolog"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/graph"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

// noteCorpus is a set of notes that share a vocabulary: every note says
// "cluster", one says "certificate".
func noteCorpus(t *testing.T) (*graph.Graph, *Index) {
	t.Helper()
	nodes := []parser.NodeInfo{
		{Kind: "Memory", Name: "a", FilePath: "memory/a.md", Content: "the cluster was rolled on monday and the cluster is healthy"},
		{Kind: "Memory", Name: "b", FilePath: "memory/b.md", Content: "the cluster certificate expired and the agent lost its connection"},
		{Kind: "Memory", Name: "c", FilePath: "memory/c.md", Content: "the cluster has three nodes"},
		{Kind: "Memory", Name: "d", FilePath: "memory/d.md", Content: "lunch is at noon"},
		{Kind: "Func", Name: "Certificate", FilePath: "a.go", Content: "func Certificate() certificate certificate"},
	}
	g := graph.New()
	g.Build(graph.RepoGraph{Repo: "notes", Nodes: nodes})
	ix := New(g, &hashEmbedder{dims: 16}, zerolog.Nop())
	if err := ix.Build(context.Background()); err != nil {
		t.Fatal(err)
	}
	return g, ix
}

func memoryNodes(g *graph.Graph) []*graph.Node {
	var out []*graph.Node
	for _, n := range g.Nodes() {
		if n.Kind == "Memory" {
			out = append(out, n)
		}
	}
	return out
}

func TestBM25Rank_TheRareWordDecides(t *testing.T) {
	g, _ := noteCorpus(t)
	got := bm25Rank(memoryNodes(g), "What happened to the cluster certificate?")
	if len(got) != 3 {
		t.Fatalf("the three notes that share a word with the query are ranked and the fourth is left out, got %v", got)
	}
	if got[0] != "notes//memory/b.md::b" {
		t.Fatalf("the note holding the rare word ranks first, got %v", got)
	}
}

func TestBM25Rank_AQueryOfStopwordsRanksNothing(t *testing.T) {
	g, _ := noteCorpus(t)
	if got := bm25Rank(memoryNodes(g), "what is it about?"); got != nil {
		t.Fatalf("a query with no content word has no keyword order, got %v", got)
	}
	if got := bm25Rank(nil, "certificate"); got != nil {
		t.Fatalf("an empty set has no order, got %v", got)
	}
}

func TestSearch_FusedSelectionKeepsEveryMemberAndLeadsWithTheKeywordMatch(t *testing.T) {
	_, ix := noteCorpus(t)
	sel := Select{Kinds: map[string]bool{"Memory": true}, Fuse: true}
	hits, err := ix.Search(context.Background(), "certificate", nil, "", sel, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 4 {
		t.Fatalf("fusing reorders the set and drops no member, got %d hits", len(hits))
	}
	for _, h := range hits {
		if h.Kind != "Memory" {
			t.Fatalf("a node outside the set came back: %s", h.QN)
		}
	}
	// The hash embedder's cosine order is arbitrary. The one note holding the
	// word has a keyword vote no other member has, so it is first or, when
	// cosine put it last, at worst behind the cosine leader.
	plain, err := ix.Search(context.Background(), "certificate", nil, "", Select{Kinds: sel.Kinds}, 10)
	if err != nil {
		t.Fatal(err)
	}
	pos := func(hs []Hit) int {
		for i, h := range hs {
			if h.QN == "notes//memory/b.md::b" {
				return i
			}
		}
		return -1
	}
	if pos(hits) != 0 {
		t.Fatalf("the keyword match leads the fused order (cosine alone had it at %d), got %d", pos(plain), pos(hits))
	}
}

func TestFuseSelected_AnAttributeOrderIsNotFused(t *testing.T) {
	_, ix := noteCorpus(t)
	sel := Select{Kinds: map[string]bool{"Memory": true}, Order: Order{Key: "at"}, Fuse: true}
	a, err := ix.Search(context.Background(), "certificate", nil, "", sel, 10)
	if err != nil {
		t.Fatal(err)
	}
	sel.Fuse = false
	b, _ := ix.Search(context.Background(), "certificate", nil, "", sel, 10)
	for i := range a {
		if a[i].QN != b[i].QN {
			t.Fatalf("an order by attribute ignores Fuse, got %v and %v", a, b)
		}
	}
}
