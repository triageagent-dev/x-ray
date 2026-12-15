package index

// A BM25 rank inside a set the caller named.
//
// The trigram channel in lexical.go answers "which nodes mention these words"
// over a whole map: it gates on token coverage and grades by where a token
// sits, with no notion of how rare a word is. That is the right shape for
// finding a symbol among thousands. It is the wrong one for ranking a few
// hundred notes that all share a vocabulary: every note about a cluster says
// "cluster", so the word that separates the note asked for from its siblings
// is the rare one, and only an inverse-document-frequency weight says so.
// Measured on 1,011 notes with 120 queries, cosine alone put the right note
// first for 68% of plain questions and 87% of keyword queries, where BM25
// alone managed 72% and 95%.
//
// The statistics are computed per call over the set itself, not kept in an
// index: a set is whatever the caller named this time, and document
// frequencies taken over the whole map would weigh a word by how often code
// uses it rather than how often the notes do.

import (
	"math"
	"sort"
	"strings"
	"unicode"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/graph"
)

const (
	bm25K1 = 1.2
	bm25B  = 0.75
)

// bm25Tokens lowercases s and splits it into runs of letters and digits.
func bm25Tokens(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}

// bm25Rank orders the nodes that share at least one content-bearing word with
// the query, best first, and returns their qualified names. A node sharing no
// word is left out: it has no keyword rank, which is different from a low one.
func bm25Rank(nodes []*graph.Node, query string) []string {
	var qtoks []string
	seen := map[string]bool{}
	for _, t := range bm25Tokens(query) {
		if len([]rune(t)) < 2 || lexStopwords[t] || seen[t] {
			continue
		}
		seen[t] = true
		qtoks = append(qtoks, t)
	}
	if len(qtoks) == 0 || len(nodes) == 0 {
		return nil
	}
	// Only the query's words are counted per node; the rest of a node's text
	// contributes its length and nothing else.
	tf := make([][]int, len(nodes))
	dl := make([]int, len(nodes))
	df := make([]int, len(qtoks))
	pos := make(map[string]int, len(qtoks))
	for i, t := range qtoks {
		pos[t] = i
	}
	total := 0
	for i, n := range nodes {
		counts := make([]int, len(qtoks))
		toks := bm25Tokens(nodeTitle(n) + " " + nodeText(n))
		for _, t := range toks {
			if j, ok := pos[t]; ok {
				counts[j]++
			}
		}
		for j, c := range counts {
			if c > 0 {
				df[j]++
			}
		}
		tf[i], dl[i] = counts, len(toks)
		total += len(toks)
	}
	avg := float64(total) / float64(len(nodes))
	if avg == 0 {
		return nil
	}
	n := float64(len(nodes))
	idf := make([]float64, len(qtoks))
	for j, c := range df {
		idf[j] = math.Log(1 + (n-float64(c)+0.5)/(float64(c)+0.5))
	}
	type scored struct {
		qn    string
		score float64
	}
	var out []scored
	for i, nd := range nodes {
		var s float64
		for j, c := range tf[i] {
			if c == 0 {
				continue
			}
			f := float64(c)
			s += idf[j] * f * (bm25K1 + 1) / (f + bm25K1*(1-bm25B+bm25B*float64(dl[i])/avg))
		}
		if s > 0 {
			out = append(out, scored{nd.QN, s})
		}
	}
	sort.SliceStable(out, func(a, b int) bool {
		if out[a].score != out[b].score {
			return out[a].score > out[b].score
		}
		return out[a].qn < out[b].qn
	})
	qns := make([]string, len(out))
	for i, s := range out {
		qns[i] = s.qn
	}
	return qns
}
