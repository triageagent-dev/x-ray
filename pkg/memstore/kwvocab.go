package memstore

import (
	"slices"
	"strings"
	"sync"
	"unicode/utf8"
)

// vocabIndex is a corpus-wide inverted index restricting rankAndLimitPerKind's
// per-candidate scan to items that can possibly match at least one query
// token, instead of visiting every active item on every search. It is built
// incrementally by every path that writes, expires or deletes an item.
//
// Words and joins are kept apart, not merged, because matchesKWTokenFields/
// fuzzyWordMatchFields apply DIFFERENT matching rules to a real word versus
// an adjacent-word-pair join (see postingsForTokenLocked for the full
// derivation) — collapsing them into one map would let a query token
// that only substring-matches a JOIN (never checked by the original code at
// all) incorrectly pull in that item.
type vocabIndex struct {
	Mu sync.RWMutex

	// ids/names intern item IDs to small integers so a posting list is a
	// sorted []uint32. An id keeps its interned value for the life of the
	// index, so names is bounded by the distinct ids ever indexed.
	ids   map[string]uint32
	names []string

	// wordsByLen and joinsByLen hold the lower-cased words, and the
	// adjacent-pair joins (word[i]+word[i+1], no space), by their number of
	// runes: a search looks only at the lengths that can match.
	wordsByLen map[int]map[string]*posting
	joinsByLen map[int]map[string]*posting

	byItem map[string][]*posting // item ID -> what it contributes now (for removal)
}

// posting is one vocabulary entry, a word or a join, with the sorted set of the
// interned item ids that contribute it. Items refer to it by pointer, so the text
// of an entry is held once however many items have it.
type posting struct {
	entry string
	join  bool
	ids   []uint32
}

func (p *posting) add(id uint32) {
	if i, found := slices.BinarySearch(p.ids, id); !found {
		p.ids = slices.Insert(p.ids, i, id)
	}
}

func (p *posting) remove(id uint32) {
	if i, found := slices.BinarySearch(p.ids, id); found {
		p.ids = slices.Delete(p.ids, i, i+1)
	}
}

func newVocabIndex() *vocabIndex {
	return &vocabIndex{
		ids:        make(map[string]uint32),
		wordsByLen: make(map[int]map[string]*posting),
		joinsByLen: make(map[int]map[string]*posting),
		byItem:     make(map[string][]*posting),
	}
}

// internLocked returns id's interned value, minting one on first sight.
func (vi *vocabIndex) internLocked(id string) uint32 {
	if n, ok := vi.ids[id]; ok {
		return n
	}
	n := uint32(len(vi.names))
	vi.ids[id] = n
	vi.names = append(vi.names, id)
	return n
}

// compact drops the capacity slack the posting lists collected while they
// grew by insertion. A bulk build (Restore) calls it once at the end.
func (vi *vocabIndex) compact() {
	vi.Mu.Lock()
	defer vi.Mu.Unlock()
	for _, byLen := range []map[int]map[string]*posting{vi.wordsByLen, vi.joinsByLen} {
		for _, bucket := range byLen {
			for _, p := range bucket {
				p.ids = shrunk(p.ids)
			}
		}
	}
}

// vocabWordsForItem returns it's contribution to the vocabulary: its
// individual lower-cased title+content words (lowerFieldsFor — the exact
// same tokenization softMatchCoverageFields itself consumes, cached or
// freshly computed) as words, and each pair of ADJACENT words within title
// (separately within content) joined with no space as joins — mirroring
// fuzzyWordMatchFields' own adjacent-pair-join check exactly (word[i]+
// word[i+1], never crossing from title into content, never wrapping past
// the end of a field list). Both title and content are covered because
// matchesKWTokenFields checks title OR content — the vocabulary
// intentionally doesn't distinguish which, since that distinction is
// re-derived later by the real scoring functions on the surviving
// candidates.
func vocabWordsForItem(it Item) (words []string, joins []string) {
	_, ntf, _, ncf := lowerFieldsFor(it)
	words = make([]string, 0, ntf.Len()+ncf.Len())
	joins = make([]string, 0, ntf.Len()+ncf.Len())
	for _, wt := range []wordTokens{ntf, ncf} {
		prev := ""
		for w := wt.iter(); w.next(); {
			words = append(words, w.word)
			if prev != "" {
				joins = append(joins, prev+w.word)
			}
			prev = w.word
		}
	}
	return words, joins
}

// Index (re)computes id's contribution to the vocabulary from words/joins,
// replacing whatever it previously contributed. Callers pass
// vocabWordsForItem(it)'s two return values directly.
func (vi *vocabIndex) Index(id string, words, joins []string) {
	vi.Mu.Lock()
	defer vi.Mu.Unlock()
	vi.removeLocked(id)

	n := vi.internLocked(id)
	words, joins = uniqueEntries(words), uniqueEntries(joins)
	has := make([]*posting, 0, len(words)+len(joins))
	for _, w := range words {
		has = append(has, addEntry(vi.wordsByLen, w, false, n))
	}
	for _, j := range joins {
		has = append(has, addEntry(vi.joinsByLen, j, true, n))
	}
	vi.byItem[id] = has
}

// uniqueEntries sorts entries and drops the repeated ones, in place.
func uniqueEntries(entries []string) []string {
	slices.Sort(entries)
	return slices.Compact(entries)
}

// addEntry adds item n to the posting of entry, which it makes if there is none.
func addEntry(byLen map[int]map[string]*posting, entry string, join bool, n uint32) *posting {
	runes := utf8.RuneCountInString(entry)
	bucket := byLen[runes]
	if bucket == nil {
		bucket = make(map[string]*posting)
		byLen[runes] = bucket
	}
	p := bucket[entry]
	if p == nil {
		// Cloned: a word is part of its item's whole text, which must not stay in
		// memory for as long as any item has the word.
		p = &posting{entry: strings.Clone(entry), join: join}
		bucket[p.entry] = p
	}
	p.add(n)
	return p
}

// Remove drops id's contribution to the vocabulary, if it has any.
func (vi *vocabIndex) Remove(id string) {
	vi.Mu.Lock()
	defer vi.Mu.Unlock()
	vi.removeLocked(id)
}

func (vi *vocabIndex) removeLocked(id string) {
	n := vi.ids[id]
	for _, p := range vi.byItem[id] {
		p.remove(n)
		if len(p.ids) > 0 {
			continue
		}
		byLen := vi.wordsByLen
		if p.join {
			byLen = vi.joinsByLen
		}
		runes := utf8.RuneCountInString(p.entry)
		delete(byLen[runes], p.entry)
		if len(byLen[runes]) == 0 {
			delete(byLen, runes)
		}
	}
	delete(vi.byItem, id)
}

// candidateIDsForToken resolves a single query token t against the
// vocabulary and returns the union of every matched entry's posting list —
// every item that COULD satisfy
// matchesKWTokenFields(nt, ntf, t) || matchesKWTokenFields(nc, ncf, t)
// for this token.
//
// Equivalence argument:
//
//  1. matchesKWTokenFields(h, hf, t) == strings.Contains(h, t) ||
//     fuzzyWordMatchFields(hf, t).
//
//  2. t is always whitespace-free: it comes from KwTokens, which is built by
//     strings.Fields (query tokenization). Because t contains no whitespace
//     byte, any span of h where t matches character-for-character cannot
//     include one of h's whitespace separators (t would need a whitespace
//     character at that offset too, and it has none) — so a Contains(h, t)
//     match always lies entirely within one of h's maximal whitespace-free
//     runs, i.e. one word of strings.Fields(h). Combined with the trivial
//     converse (t substring of a word W substring of h implies t substring
//     of h): strings.Contains(h, t) == ∃ w ∈ Fields(h), strings.Contains(w, t).
//     This is the wordsByLen/Contains half below.
//
//  3. fuzzyWordMatchFields(hf, t), reproduced here:
//
//     tn := runes(t); tol := fuzzyTolerance(tn)
//     if tol == 0 { return false }                          // (*) short-circuits BOTH sub-checks below
//     for i, word := range hf {
//     if len-banded(word, tn, tol) && editDistance(t, word) <= tol { return true }
//     if i+1 < len(hf) {
//     join := word + hf[i+1]; jtol := fuzzyTolerance(len(join))
//     if len-banded(join, tn, jtol) && editDistance(t, join) <= jtol { return true }
//     }
//     }
//     return false
//
//     Two consequences that make words and joins need DIFFERENT
//     rules, not one shared rule:
//     (a) the early return at (*) means NEITHER the single-word NOR the join
//     fuzzy check ever runs when the TOKEN's own tolerance is 0 (tn<=2) —
//     regardless of any word's or join's own length. A short token can
//     therefore NEVER fuzzy-match anything, join included.
//     (b) the join branch's tolerance (jtol) is scaled by the JOIN's OWN
//     length, not the token's — mirrored below via fuzzyTolerance(jn)
//     evaluated per join bucket length, not via the outer tol.
//     (c) — critically — there is NO Contains-style exact check on a join
//     anywhere in the original code. A join is only ever tested by bounded
//     edit distance. Applying strings.Contains to a join entry (as an
//     earlier version of this function did) manufactures matches the
//     original algorithm could never produce: caught live by
//     TestVocabIndex_CandidateIDs_MatchesPerItemScan/db, where "db"
//     (tol==0, so no fuzzy check of ANY kind should ever fire) was matching
//     items purely because "db" happened to appear as a substring straddling
//     two joined words — a match position that cannot exist in the original
//     nt/nc strings at all, since a real word boundary always has actual
//     whitespace between the two words (see point 2), and t contains none.
//
// So: words are tested by Contains(word, t) [always] OR
// length-banded editDistanceWithin(t, word, tol) [tol from the token, gated
// on tol>0] — reproducing point 2 and the single-word half of point 3.
// joinPostings entries are tested ONLY by length-banded
// editDistanceWithin(t, join, jtol) [jtol from the JOIN's own length, the
// whole check gated on the token's own tol>0 per (a)] — reproducing the join
// half of point 3, with no Contains check per (c).
//
// Resolving t against the corpus-wide DEDUPLICATED union of every item's
// words/joins (this function) and unioning the matched entries' posting
// lists therefore yields EXACTLY the same item set as checking every item
// individually — see TestVocabIndex_CandidateIDs_MatchesPerItemScan for the
// exhaustive cross-check against the brute-force per-item reference.
//
// A CPU profile of the lexical search phase attributed 45% of it to this
// function, almost entirely RuneCountInString calls made once per vocabulary
// entry, on every query token, against the ENTIRE word and join
// maps (see BenchmarkVocabIndex_CandidateIDsForTokens). fuzzyTolerance is 0
// for a rune length <=2 and 1 otherwise (see fuzzyTolerance), so the length
// band a fuzzy check can ever admit is at most [tn-1, tn+1] — a query token
// can only fuzzy-match entries whose rune length is within 1 of its own.
// wordsByLen/joinsByLen let the fuzzy half of this function visit exactly
// those length buckets (2-3 map lookups for words; every existing join
// length, checked against its own fuzzyTolerance, for joins — jtol depends
// on the JOIN's length, not tn, so unlike the word band it isn't a fixed
// [tn-1, tn+1] range) instead of the whole vocabulary, with every entry's
// rune length already known from the bucket key it lives under rather than
// recomputed here. The Contains half is unaffected — a substring match has
// no length relationship to t beyond word being at least as long, which is
// a byte-length (not rune-count) precondition strings.Contains already
// implies; checking it explicitly with len() before calling Contains skips
// the call for words shorter than t without touching rune counts at all.
// None of this changes which entries match, only how many are visited to
// find out — the equivalence argument above is unchanged.
//
// Because this is used purely as a pre-filter (rankAndLimitPerKind still runs the
// exact, unmodified softMatchCoverageFields/lexScoreFields on every
// surviving candidate), any slack in the equivalence could only ever cause
// OVER-inclusion (a performance cost, corrected by the real scoring pass),
// never a dropped result — but the argument above establishes it is exact,
// not merely safe, and the exhaustive test enforces exactness, not just
// safety, so a regression here is caught even though it could never produce
// a wrong final answer.
func (vi *vocabIndex) CandidateIDsForToken(t string) map[string]struct{} {
	vi.Mu.RLock()
	defer vi.Mu.RUnlock()
	out := make(map[string]struct{})
	vi.postingsForTokenLocked(t, func(p *posting) {
		for _, n := range p.ids {
			out[vi.names[n]] = struct{}{}
		}
	})
	return out
}

// postingsForTokenLocked calls add with the posting list of every vocabulary
// entry that matches t. The caller holds Mu.
func (vi *vocabIndex) postingsForTokenLocked(t string, add func(*posting)) {
	tn := utf8.RuneCountInString(t)
	tol := fuzzyTolerance(tn)

	for wn, bucket := range vi.wordsByLen {
		if wn < tn { // a word shorter than the token cannot contain it
			continue
		}
		for word, p := range bucket {
			if strings.Contains(word, t) {
				add(p)
			}
		}
	}
	if tol == 0 { // fuzzyWordMatchFields' outer short-circuit: see (a) above
		return
	}
	for wn := tn - tol; wn <= tn+tol; wn++ {
		for word, p := range vi.wordsByLen[wn] {
			if editDistanceWithin(t, word, tol) {
				add(p)
			}
		}
	}
	for jn, bucket := range vi.joinsByLen {
		jtol := fuzzyTolerance(jn)
		if absDiff(jn, tn) > jtol {
			continue
		}
		for join, p := range bucket {
			if editDistanceWithin(t, join, jtol) {
				add(p)
			}
		}
	}
}

// maxCoverTokens is how many query tokens a coverage mask holds.
const maxCoverTokens = 64

// Coverage says which of toks each item matches: bit i of an item's mask is set
// when toks[i] does. It is what softMatchCoverageFields and
// weightedMatchFraction find by reading an item's text (CandidateIDsForToken is
// exact), worked out once for the whole corpus. visit gets every item that
// matches at least one token. It reports false, visiting nothing, for a query
// with no tokens or more than a mask holds.
func (vi *vocabIndex) Coverage(toks []string, visit func(id string, mask uint64)) bool {
	if len(toks) == 0 || len(toks) > maxCoverTokens {
		return false
	}
	vi.Mu.RLock()
	defer vi.Mu.RUnlock()
	masks := make([]uint64, len(vi.names))
	for i, t := range toks {
		bit := uint64(1) << i
		vi.postingsForTokenLocked(t, func(p *posting) {
			for _, n := range p.ids {
				masks[n] |= bit
			}
		})
	}
	for n, m := range masks {
		if m != 0 {
			visit(vi.names[n], m)
		}
	}
	return true
}

// wordDocFreq returns the number of active items whose vocabulary contribution
// includes the exact lower-cased word t: the literal, word-level document
// frequency that the distinctiveness weighting (tokenWeights, idfWeight) reads
// at query time. It is not a new index: wordsByLen already holds this posting
// list for candidateIDsForToken, so this is a plain len() over it. It returns 0
// for a token no active item has as a literal word, the usual case for
// conversational filler against a corpus of templated text; idfWeight
// deliberately does not treat that as "maximally rare".
func (vi *vocabIndex) wordDocFreq(t string) int {
	vi.Mu.RLock()
	defer vi.Mu.RUnlock()
	if p := vi.wordsByLen[utf8.RuneCountInString(t)][t]; p != nil {
		return len(p.ids)
	}
	return 0
}

// candidateIDsForTokens is the union of candidateIDsForToken across every
// token in toks — the safe restriction keywordSearchWithTrigramHit applies
// to its candidate set before calling rankAndLimitPerKind. Any item outside this
// union scores matched=0 against EVERY token (candidateIDsForToken is exact,
// per its own doc comment, so "outside the union" means "matches no token at
// all"); softMatchCoverage's coverage requirement (need) is always >= 1 for
// a non-empty token list (1-2 tokens: need == len(toks) >= 1; 3+ tokens:
// need == len(toks)-1 >= 2), so matched=0 always fails the gate regardless
// of query length. Excluding such items from the scan therefore changes zero
// results; TestLexicalSearch_GoldenEquivalence_VocabRestricted checks it.
//
// Returns nil for an empty token list (caller's "no tokens — everything
// passes" branch in rankAndLimitPerKind already handles that case without needing
// a restriction).
func (vi *vocabIndex) CandidateIDsForTokens(toks []string) map[string]struct{} {
	if len(toks) == 0 {
		return nil
	}
	out := make(map[string]struct{})
	for _, t := range toks {
		for id := range vi.CandidateIDsForToken(t) {
			out[id] = struct{}{}
		}
	}
	return out
}
