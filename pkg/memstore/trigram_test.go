package memstore

import (
	"math/rand"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// refTrigrams is the trigram overlap in its plainest form, item id to the set of
// trigrams of each of its words: what trigramOverlap has to agree with.
type refTrigrams map[string][]map[string]bool

func newRefTrigrams(items []Item) refTrigrams {
	r := refTrigrams{}
	for _, it := range items {
		var words []map[string]bool
		for _, w := range lexFields(strings.ToLower(it.Title + " " + idHaystack(it))) {
			grams := map[string]bool{}
			for _, g := range trigrams(w) {
				grams[g] = true
			}
			words = append(words, grams)
		}
		r[it.ID] = words
	}
	return r
}

func (r refTrigrams) best(id string, grams []string) float64 {
	best := 0.0
	for _, word := range r[id] {
		n := 0
		for _, g := range grams {
			if word[g] {
				n++
			}
		}
		best = max(best, float64(n)/float64(len(grams)))
	}
	return best
}

func (r refTrigrams) ItemScoreGrams(id string, tokGrams [][]string) float64 {
	if len(tokGrams) == 0 {
		return 0
	}
	sum := 0.0
	for _, g := range tokGrams {
		sum += r.best(id, g)
	}
	return sum / float64(len(tokGrams))
}

// cleared is whether every token clears its threshold in the item.
func (r refTrigrams) cleared(id string, tokGrams [][]string) bool {
	for _, g := range tokGrams {
		if r.best(id, g) < tokThreshold(len(g)) {
			return false
		}
	}
	return len(tokGrams) > 0
}

// Search is the ids of the items that clear every token of query.
func (r refTrigrams) Search(query string) []string {
	grams := TokenGrams(KwTokens(NormalizeQuery(query)))
	var ids []string
	for id := range r {
		if r.cleared(id, grams) {
			ids = append(ids, id)
		}
	}
	return ids
}

// rankAndLimit ranks cands with the reference overlap and no vocabulary.
func rankAndLimit(q string, toks []string, cands []Item, idx refTrigrams, trigramCands map[string]struct{}, weights map[string]float64, limit int) ([]Item, bool) {
	grams := TokenGrams(toks)
	overlap := func(it *Item) (float64, bool) {
		_, cleared := trigramCands[it.ID]
		return idx.ItemScoreGrams(it.ID, grams), cleared
	}
	return rankAndLimitPerKind(q, toks, cands, nil, overlap, weights, limit, 0)
}

// The overlap read from an item's words is, to the bit, the one worked out from
// the trigrams of every word.
func TestTrigramOverlap_MatchesTheReference(t *testing.T) {
	state := newTestStore()
	items := append(buildGoldenCorpus(t, state, 220), restoreCorpus(300, 40)...)
	ref := newRefTrigrams(items)
	for i := range items {
		buildLexicalCache(&items[i])
	}

	queries := append([]string{"aaaa", "aaaaa aaa", "sym", "ok", "x1", "é", "服务", "服务降", "café issue"}, goldenQueries...)
	rng := rand.New(rand.NewSource(5))
	for range 300 { // words of the items, some with a letter changed or two joined
		toks := KwTokens(NormalizeQuery(items[rng.Intn(len(items))].Content))
		var q []string
		for range 1 + rng.Intn(5) {
			w := []rune(toks[rng.Intn(len(toks))])
			switch rng.Intn(4) {
			case 0:
				w[rng.Intn(len(w))] = 'q'
			case 1:
				w = append(w, []rune(toks[rng.Intn(len(toks))])...)
			}
			q = append(q, string(w))
		}
		queries = append(queries, strings.Join(q, " "))
	}

	partial := 0
	for _, q := range queries {
		toks := KwTokens(NormalizeQuery(q))
		grams := TokenGrams(toks)
		for _, it := range items {
			got, cleared := trigramOverlap(it.lex.titleLower, it.lex.haystackLower, toks, grams)
			require.Equal(t, ref.ItemScoreGrams(it.ID, grams), got, "%q in %s", q, it.ID)
			require.Equal(t, ref.cleared(it.ID, grams), cleared, "%q in %s", q, it.ID)
			if got > 0 && got < 1 {
				partial++
			}
		}
	}
	require.Greater(t, partial, 10000, "the test must reach the partial matches")
}
