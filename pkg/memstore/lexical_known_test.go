package memstore

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"
)

// What a search takes from the vocabulary is what it would find by reading each
// item: the same tokens matched, the same share of the weight and the same score.
func TestCoverage_SaysWhatReadingTheItemsSays(t *testing.T) {
	r := rand.New(rand.NewSource(4))
	stems := []string{"pod", "pods", "Payment", "payments", "PaymentApi", "api", "db", "restart", "restarted", "kafka", "kafca", "node-pool", "OOMKilled", "p99", "über", "ueber", "scale", "scaled", "down", "scaledown"}
	text := func(n int) string {
		out := make([]string, n)
		for i := range out {
			out[i] = stems[r.Intn(len(stems))]
		}
		return strings.Join(out, []string{" ", ", ", "/"}[r.Intn(3)])
	}
	vocab := newVocabIndex()
	items := map[string]Item{}
	for i := range 300 {
		var it Item
		it.ID, it.Title, it.Content = fmt.Sprintf("x%d", i), text(1+r.Intn(3)), text(r.Intn(12))
		buildLexicalCache(&it)
		words, joins := vocabWordsForItem(it)
		vocab.Index(it.ID, words, joins)
		items[it.ID] = it
	}
	skipped := 0
	for range 200 {
		q := NormalizeQuery(text(1 + r.Intn(6)))
		toks := KwTokens(q)
		weights := tokenWeights(toks, vocab, len(items))
		cover := map[string]uint64{}
		if !vocab.Coverage(toks, func(id string, m uint64) { cover[id] = m }) {
			t.Fatal("no coverage")
		}
		for id, it := range items {
			nt, ntf, nc, ncf := lowerFieldsFor(it)
			wantN, _ := softMatchCoverageFields(nt, ntf, nc, ncf, toks)
			wantMass := weightedMatchFraction(nt, ntf, nc, ncf, toks, weights)
			if n, mass := maskCoverage(cover[id], toks, weights); n != wantN || mass != wantMass {
				t.Fatalf("query %q item %q: %d %v, want %d %v", q, it.Title+" | "+it.Content, n, mass, wantN, wantMass)
			}
			if !it.lex.normSplitsNoWord() {
				continue
			}
			skipped++
			nt, ntf, nc, ncf = normFieldsFor(it)
			for i, tok := range toks {
				want := tokenMatchQualityFields(nt, ntf, nc, ncf, tok)
				if got := tokenMatchQualityKnown(nt, ntf, nc, tok, cover[id]&(1<<i) != 0); got != want {
					t.Fatalf("token %q item %q: %d, want %d", tok, it.Title+" | "+it.Content, got, want)
				}
			}
		}
	}
	if skipped < 1000 {
		t.Fatalf("only %d items took the short way", skipped)
	}
}
