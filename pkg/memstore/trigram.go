package memstore

import (
	"slices"
	"strings"
	"unicode/utf8"
)

// trigrams returns all 3-char substrings of s (or s itself if shorter).
func trigrams(s string) []string {
	r := []rune(s)
	if len(r) < 3 {
		return []string{s}
	}
	out := make([]string, 0, len(r)-2)
	for i := 0; i <= len(r)-3; i++ {
		out = append(out, string(r[i:i+3]))
	}
	return out
}

// TokenGrams is the trigrams of each token.
func TokenGrams(toks []string) [][]string {
	out := make([][]string, len(toks))
	for i, t := range toks {
		out[i] = trigrams(t)
	}
	return out
}

// tokThreshold returns the overlap fraction a token must clear to count as a
// trigram match, scaled by token length:
//   - short (≤4 chars, 1-2 trigrams): 1.0 — must match exactly (token IS its trigram)
//   - medium (5-6 chars, 3-4 trigrams): 0.75 — catches "widges"→"widget" (3/4), rejects distant words
//   - long (≥7 chars, 5+ trigrams): 0.90 — tight; prevents "goroutine"↔"coroutines" false positives
func tokThreshold(nTrigrams int) float64 {
	switch {
	case nTrigrams <= 2:
		return 1.0
	case nTrigrams <= 4:
		return 0.75
	default:
		return 0.90
	}
}

// trigramOverlap is the mean over toks of the best share of a token's trigrams
// found in one word of the title or the content (0 to 1), and whether every token
// clears its threshold. grams is TokenGrams(toks).
//
// It is read from the words an item keeps anyway: a search asks it only of the
// few items near its last place (see rankAndLimitPerKind), and an index of the
// trigrams of every word took more memory than the rest of an item's text.
func trigramOverlap(title, content wordTokens, toks []string, grams [][]string) (mean float64, cleared bool) {
	if len(toks) == 0 {
		return 0, false
	}
	cleared = true
	var in []string
	for i, t := range toks {
		in = in[:0]
		if utf8.RuneCountInString(t) >= 3 {
			// A token has no separator in it, so text that contains it has it in
			// one word, with all its trigrams.
			if strings.Contains(title.text, t) || strings.Contains(content.text, t) {
				mean++
				continue
			}
			for _, g := range grams[i] {
				if strings.Contains(title.text, g) || strings.Contains(content.text, g) {
					in = append(in, g)
				}
			}
		} else if title.has(t) || content.has(t) {
			// A shorter one is its own only trigram, as is a word that short.
			mean++
			continue
		}
		best := content.mostGrams(in, title.mostGrams(in, 0))
		f := float64(best) / float64(len(grams[i]))
		mean += f
		cleared = cleared && f >= tokThreshold(len(grams[i]))
	}
	return mean / float64(len(toks)), cleared
}

// has reports whether word is one of the words.
func (w wordTokens) has(word string) bool {
	if !strings.Contains(w.text, word) {
		return false
	}
	for it := w.iter(); it.next(); {
		if it.word == word {
			return true
		}
	}
	return false
}

// mostGrams is the largest number of grams, trigrams of three runes, that one
// word contains, or best if that is more.
func (w wordTokens) mostGrams(grams []string, best int) int {
	if len(grams) <= best {
		return best
	}
	for it := w.iter(); it.next(); {
		n := 0
		for i, g := range grams {
			if n+len(grams)-i <= best {
				break
			}
			if strings.Contains(it.word, g) {
				n++
			}
		}
		if n > best {
			if best = n; best == len(grams) {
				break
			}
		}
	}
	return best
}

// shrunk is list without spare capacity.
func shrunk[E any](list []E) []E {
	if cap(list) == len(list) {
		return list
	}
	return slices.Clone(list)
}
