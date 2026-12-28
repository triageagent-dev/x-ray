package memstore

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// ── trigrams ──────────────────────────────────────────────────────────────

func TestTrigrams_Normal(t *testing.T) {
	assert.Equal(t, []string{"wid", "idg", "dge", "get"}, trigrams("widget"))
}

func TestTrigrams_Short(t *testing.T) {
	assert.Equal(t, []string{"re"}, trigrams("re"))
	assert.Equal(t, []string{"r"}, trigrams("r"))
	assert.Equal(t, []string{"rec"}, trigrams("rec"))
}

// ── trigramIndex ──────────────────────────────────────────────────────────

// ── trigramIndex.Search / tokMatchesItem (pre-filter, ported from xray's
// internal/xray/kwindex.go) ────────────────────────────────────────────────

func TestTokThreshold_ScalesByLength(t *testing.T) {
	assert.Equal(t, 1.0, tokThreshold(2), "short tokens require exact match")
	assert.Equal(t, 0.75, tokThreshold(4), "medium tokens allow 1-in-4 miss")
	assert.Equal(t, 0.90, tokThreshold(5), "long tokens are tight")
}

// ── lexical helpers ─────────────────────────────────────────────────────────

func TestFuzzyWordMatch_ToleranceScaling(t *testing.T) {
	// 1-2 char tokens: exact only.
	assert.False(t, fuzzyWordMatch("re rec", "r2"))
	// 3+ char tokens: 1-edit tolerance.
	assert.True(t, fuzzyWordMatch("widget rag", "widges"))
	assert.False(t, fuzzyWordMatch("widget rag", "totallydifferent"))
}

func TestFuzzyWordMatch_CamelCaseJoin(t *testing.T) {
	// NormalizeQuery splits "LaunchFlow" -> "launch flow"; a mishear token
	// like "lunchflow" must still match the original single word.
	assert.True(t, fuzzyWordMatch("launch flow", "lunchflow"))
}

// ── fuseRRF ──────────────────────────────────────────────────────────────

// editDistance returns the Levenshtein distance between a and b, measured in
// runes. Must operate on runes, not bytes: a byte-indexed DP gives garbage
// distances for multibyte words because range-over-string yields byte offsets
// while the slices are sized by byte length.
func editDistance(a, b string) int {
	if a == b {
		return 0
	}
	ra := []rune(a)
	rb := []rune(b)
	if len(ra) == 0 {
		return len(rb)
	}
	if len(rb) == 0 {
		return len(ra)
	}
	prev := make([]int, len(rb)+1)
	curr := make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := range ra {
		curr[0] = i + 1
		for j := range rb {
			cost := 1
			if ra[i] == rb[j] {
				cost = 0
			}
			curr[j+1] = min3(curr[j]+1, prev[j+1]+1, prev[j]+cost)
		}
		prev, curr = curr, prev
	}
	return prev[len(rb)]
}

// fuzzyWordMatch reports whether t is within its length-scaled edit tolerance of
// any single word in h. It also tests t against adjacent word pairs joined
// without a space, because NormalizeQuery splits CamelCase: a mishear token
// like "lunchflow" must still match the original single word.
func fuzzyWordMatch(h, t string) bool {
	return fuzzyWordMatchFields(lexWordTokens(h), t)
}
