package index

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"sort"
	"sync"
	"testing"

	"github.com/rs/zerolog"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/graph"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

// randEmbedder gives every text its own stable vector.
type randEmbedder struct{ dims int }

func (e randEmbedder) vec(text string) []float32 {
	var seed int64
	for _, r := range text {
		seed = seed*31 + int64(r)
	}
	rng := rand.New(rand.NewSource(seed))
	v := make([]float32, e.dims)
	for i := range v {
		v[i] = float32(rng.NormFloat64())
	}
	return v
}

func (e randEmbedder) EmbedBatch(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, t := range texts {
		out[i] = e.vec(t)
	}
	return out, nil
}

func (e randEmbedder) EmbedQuery(_ context.Context, text string) ([]float32, error) {
	return e.vec(text), nil
}

func testNode(i, rev int) parser.NodeInfo {
	kind := "Func"
	if i%10 == 0 {
		kind = "Doc"
	}
	return parser.NodeInfo{
		Kind: kind, Name: fmt.Sprintf("node%d", i), FilePath: fmt.Sprintf("f%d.go", i),
		Content: fmt.Sprintf("node %d revision%d handles word%d and word%d word%d", i, rev, i%7, i%13, i%13),
	}
}

func testIndex(t testing.TB, nodes []parser.NodeInfo, dims int) (*graph.Graph, *Index) {
	t.Helper()
	g := graph.New()
	g.Build(graph.RepoGraph{Repo: "t", Nodes: nodes})
	ix := New(g, randEmbedder{dims}, zerolog.Nop())
	if err := ix.Build(context.Background()); err != nil {
		t.Fatal(err)
	}
	return g, ix
}

// The semantic channel returns the true nearest nodes, filtered or not: a kind
// that is a small part of the map still fills the result.
func TestSearchSemantic_IsExactUnderAFilter(t *testing.T) {
	var nodes []parser.NodeInfo
	for i := range 2000 {
		nodes = append(nodes, testNode(i, 0))
	}
	g, ix := testIndex(t, nodes, 16)
	for _, kinds := range []map[string]bool{nil, {"Doc": true}} {
		for q := range 20 {
			qv := randEmbedder{16}.vec(fmt.Sprintf("query %d", q))
			var want []scoredNode
			for _, n := range g.Nodes() {
				if len(kinds) == 0 || kinds[n.Kind] {
					want = append(want, scoredNode{n, cosine(qv, n.Vec)})
				}
			}
			sort.Slice(want, func(i, j int) bool { return want[i].above(want[j]) })
			got := ix.searchSemantic(qv, kinds, "", Select{}, 25)
			if len(got) != 25 {
				t.Fatalf("kinds %v: got %d hits, want 25", kinds, len(got))
			}
			for i, h := range got {
				if h.QN != want[i].n.QN || h.Score != want[i].score {
					t.Fatalf("kinds %v rank %d: got %s %v, want %s %v", kinds, i, h.QN, h.Score, want[i].n.QN, want[i].score)
				}
			}
		}
	}
}

// After any mix of edits, additions and removals the keyword index is what a
// fresh build of the same nodes would be.
func TestTrigramIndex_SyncEqualsAFreshBuild(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	rev := map[int]int{}
	for i := range 200 {
		rev[i] = 0
	}
	build := func() []parser.NodeInfo {
		var nodes []parser.NodeInfo
		for i := range 300 {
			if r, ok := rev[i]; ok {
				nodes = append(nodes, testNode(i, r))
			}
		}
		return nodes
	}
	g, ix := testIndex(t, build(), 4)
	for round := range 20 {
		for range 10 {
			i := rng.Intn(300)
			if _, ok := rev[i]; ok && rng.Intn(3) == 0 {
				delete(rev, i)
			} else {
				rev[i]++
			}
		}
		g.Build(graph.RepoGraph{Repo: "t", Nodes: build()})
		if err := ix.Build(context.Background()); err != nil {
			t.Fatal(err)
		}
		_, fresh := testIndex(t, build(), 4)
		for name, pair := range map[string][2]any{
			"words": {ix.lex.words, fresh.lex.words}, "wordDocs": {ix.lex.wordDocs, fresh.lex.wordDocs},
			"gramWords": {ix.lex.gramWords, fresh.lex.gramWords}, "titleDocs": {ix.lex.titleDocs, fresh.lex.titleDocs},
			"titles": {ix.lex.titles, fresh.lex.titles}, "sigs": {ix.lex.sigs, fresh.lex.sigs},
		} {
			if !reflect.DeepEqual(pair[0], pair[1]) {
				t.Fatalf("round %d: %s differs from a fresh build", round, name)
			}
		}
	}
}

// One edited node costs one node: the others keep the postings they had.
func TestTrigramIndex_SyncTouchesOnlyWhatChanged(t *testing.T) {
	nodes := []parser.NodeInfo{testNode(1, 0), testNode(2, 0)}
	g, ix := testIndex(t, nodes, 4)
	qns := []string{g.Nodes()[0].QN, g.Nodes()[1].QN}
	before := []*string{&ix.lex.words[qns[0]][0], &ix.lex.words[qns[1]][0]}

	nodes[1] = testNode(2, 1)
	g.Build(graph.RepoGraph{Repo: "t", Nodes: nodes})
	if err := ix.Build(context.Background()); err != nil {
		t.Fatal(err)
	}
	if &ix.lex.words[qns[0]][0] != before[0] {
		t.Error("the unchanged node was indexed again")
	}
	if &ix.lex.words[qns[1]][0] == before[1] {
		t.Error("the edited node was not indexed again")
	}
}

// A query embedded at another size than the map has no nearest nodes, rather
// than the first ones by name.
func TestSearchSemantic_AnotherDimensionFindsNothing(t *testing.T) {
	_, ix := testIndex(t, []parser.NodeInfo{testNode(1, 0), testNode(2, 0)}, 8)
	if hits := ix.searchSemantic(randEmbedder{4}.vec("q"), nil, "", Select{}, 5); len(hits) != 0 {
		t.Fatalf("got %+v, want none", hits)
	}
}

// One text present in many files takes one place, not all of them.
func TestSearchSemantic_ACopiedTextTakesOnePlace(t *testing.T) {
	var nodes []parser.NodeInfo
	for i := range 6 {
		nodes = append(nodes, parser.NodeInfo{Kind: "Doc", Name: "readme", FilePath: fmt.Sprintf("d%d/readme.md", 5-i), Content: "the same text"})
	}
	nodes = append(nodes, testNode(1, 0), testNode(2, 0))
	_, ix := testIndex(t, nodes, 16)
	hits := ix.searchSemantic(randEmbedder{16}.vec("the same text"), nil, "", Select{}, 3)
	if len(hits) != 3 || hits[0].File != "d0/readme.md" || hits[1].Title == "readme" || hits[2].Title == "readme" {
		t.Fatalf("got %+v, want the copy that sorts first and the two other nodes", hits)
	}
}

// A search during an update still sees every unchanged node's vector, and reads
// none while it is written (-race).
func TestSearch_DuringAnUpdate(t *testing.T) {
	var nodes []parser.NodeInfo
	for i := range 300 {
		nodes = append(nodes, testNode(i, 0))
	}
	g, ix := testIndex(t, nodes, 8)
	ctx := context.Background()
	done := make(chan struct{})
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				// No node holds these words, so only the vectors can answer.
				hits, err := ix.Search(ctx, "zebra quartz", nil, "", Select{}, 5)
				if err != nil || len(hits) != 5 {
					t.Errorf("got %d hits, want 5 (err %v)", len(hits), err)
					return
				}
			}
		})
	}
	for r := 1; r <= 20; r++ {
		nodes[r] = testNode(r, r)
		g.Build(graph.RepoGraph{Repo: "t", Nodes: nodes})
		if err := ix.Build(ctx); err != nil {
			t.Error(err)
		}
	}
	close(done)
	wg.Wait()
}

// The unrolled cosine is the textbook one at every length, the odd ones included.
func TestCosine_MatchesTheDefinition(t *testing.T) {
	for n := 1; n <= 20; n++ {
		a, b := randEmbedder{n}.vec("a"), randEmbedder{n}.vec("b")
		var dot, na, nb float64
		for i := range a {
			dot += float64(a[i]) * float64(b[i])
			na += float64(a[i]) * float64(a[i])
			nb += float64(b[i]) * float64(b[i])
		}
		if want, got := dot/math.Sqrt(na*nb), float64(cosine(a, b)); math.Abs(want-got) > 1e-6 {
			t.Errorf("%d dimensions: got %v, want %v", n, got, want)
		}
	}
}

func benchNodes() []parser.NodeInfo {
	nodes := make([]parser.NodeInfo, 20000)
	for i := range nodes {
		nodes[i] = testNode(i, 0)
	}
	return nodes
}

// BenchmarkIndex_BuildAfterAnEdit is one changed node on a 20,000-node map.
func BenchmarkIndex_BuildAfterAnEdit(b *testing.B) {
	nodes := benchNodes()
	g, ix := testIndex(b, nodes, 256)
	for i := 1; b.Loop(); i++ {
		b.StopTimer()
		nodes[7] = testNode(7, i)
		g.Build(graph.RepoGraph{Repo: "t", Nodes: nodes})
		b.StartTimer()
		if err := ix.Build(context.Background()); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSearchSemantic(b *testing.B) {
	_, ix := testIndex(b, benchNodes(), 256)
	qv := randEmbedder{256}.vec("query")
	for b.Loop() {
		ix.searchSemantic(qv, nil, "", Select{}, 20)
	}
}
