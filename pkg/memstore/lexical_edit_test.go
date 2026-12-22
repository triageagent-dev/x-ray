package memstore

import (
	"math/rand"
	"testing"
)

// The one-pass checks say what the edit distance table says.
func TestWithinOneEdit_IsTheEditDistance(t *testing.T) {
	r := rand.New(rand.NewSource(2))
	letters := []rune("abcéя")
	word := func() string {
		out := make([]rune, r.Intn(7))
		for i := range out {
			out[i] = letters[r.Intn(len(letters))]
		}
		return string(out)
	}
	for range 200_000 {
		a, b, c := word(), word(), word()
		ra, rb := []rune(a), []rune(b)
		want := absDiff(len(ra), len(rb)) <= 1 && editDistanceWithinRunes(ra, rb, 1)
		if got := withinOneEdit(a, b); got != want {
			t.Fatalf("withinOneEdit(%q, %q) = %v", a, b, got)
		}
		if got, want := joinWithinOneEdit(a, b, c), withinOneEdit(a, b+c); got != want {
			t.Fatalf("joinWithinOneEdit(%q, %q, %q) = %v", a, b, c, got)
		}
	}
}
