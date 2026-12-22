package memstore

import (
	"strings"
)

// lexPart is the lexical index of one partition's searchable items: active and
// not private.
type lexPart struct {
	kw    *trigramIndex
	vocab *vocabIndex
	kinds map[string]string // item id to its kind
	count map[string]int    // items per kind
	// names finds an item by its whole title or its service, normalised; called
	// is the same the other way round.
	names  map[string]map[string]struct{}
	called map[string][]string
}

func newLexPart() *lexPart {
	return &lexPart{
		kw: NewTrigramIndex(), vocab: newVocabIndex(),
		kinds: map[string]string{}, count: map[string]int{},
		names: map[string]map[string]struct{}{}, called: map[string][]string{},
	}
}

func (p *lexPart) name(it Item) {
	p.unname(it.ID)
	title := it.lex.titleNorm
	if !it.lex.built {
		title = NormalizeQuery(it.Title)
	}
	names := []string{title}
	if svc, ok := ServiceTagValue(it); ok {
		names = append(names, NormalizeQuery(svc))
	}
	for _, n := range names {
		if n == "" {
			continue
		}
		if p.names[n] == nil {
			p.names[n] = map[string]struct{}{}
		}
		p.names[n][it.ID] = struct{}{}
	}
	p.called[it.ID] = names
}

func (p *lexPart) unname(id string) {
	for _, n := range p.called[id] {
		delete(p.names[n], id)
		if len(p.names[n]) == 0 {
			delete(p.names, n)
		}
	}
	delete(p.called, id)
}

// lexSet is the lexical index of a store, one part per partition, so a search
// reads the words of the caller's own partition and not everybody's. Items of no
// partition, and shared ones, are in the common part "". The store's lock guards
// it; the indexes inside a part have locks of their own.
type lexSet struct {
	parts map[string]*lexPart
	home  map[string]string // item id to the key of its part
	// private holds the ids of the active private items, which no part has.
	private map[string]struct{}
}

func newLexSet() *lexSet {
	return &lexSet{parts: map[string]*lexPart{}, home: map[string]string{}, private: map[string]struct{}{}}
}

func lexPartKey(it Item) string {
	if HasSharedTag(it.Tags) {
		return ""
	}
	return PartitionFromTags(it.Tags)
}

func (l *lexSet) index(it Item, haystack string) {
	if !it.IsActive() {
		l.remove(it.ID)
		return
	}
	if IsPrivateItem(it) {
		l.remove(it.ID)
		l.private[it.ID] = struct{}{}
		return
	}
	key := lexPartKey(it)
	if old, ok := l.home[it.ID]; ok && old != key {
		l.remove(it.ID)
	}
	delete(l.private, it.ID)
	p := l.parts[key]
	if p == nil {
		p = newLexPart()
		l.parts[key] = p
	}
	l.home[it.ID] = key
	if old, ok := p.kinds[it.ID]; ok {
		p.count[old]--
	}
	p.kinds[it.ID] = it.Kind
	p.count[it.Kind]++
	p.name(it)
	p.kw.Index(it.ID, it.Title, haystack)
	// vocabWordsForItem reads the lexical cache, which every write path builds
	// before it indexes; lowerFieldsFor falls back if it is not built.
	words, joins := vocabWordsForItem(it)
	p.vocab.Index(it.ID, words, joins)
}

func (l *lexSet) remove(id string) {
	delete(l.private, id)
	key, ok := l.home[id]
	if !ok {
		return
	}
	delete(l.home, id)
	p := l.parts[key]
	p.count[p.kinds[id]]--
	delete(p.kinds, id)
	if len(p.kinds) == 0 {
		// The interned ids and words of a part live as long as it does.
		delete(l.parts, key)
		return
	}
	p.unname(id)
	p.kw.Remove(id)
	p.vocab.Remove(id)
}

func (l *lexSet) compact() {
	for _, p := range l.parts {
		p.kw.compact()
		p.vocab.compact()
	}
}

// in is the parts a search may read: the common one always, and every one when
// scope is nil.
func (l *lexSet) in(scope func(partition string) bool) []*lexPart {
	out := make([]*lexPart, 0, len(l.parts))
	for key, p := range l.parts {
		if key == "" || scope == nil || scope(key) {
			out = append(out, p)
		}
	}
	return out
}

// lexQuery is one lexical search.
type lexQuery struct {
	userHash, query, kind, subject string
	limit, perKind                 int
	// ownOnly ranks only the private items userHash owns.
	ownOnly bool
	// scope, when set, names the partitions to read; items of none and shared
	// ones are always read.
	scope func(partition string) bool
	// keep, when set, says which items the caller may see. It is asked before
	// the ranking, so an item the caller cannot see never takes the place of one
	// it can. It is called without the store's lock, with an item it must not
	// change.
	keep func(Item) bool
}

func (s *Store) keywordSearchOpt(lq lexQuery) (items []Item, trigramHit bool, toks []string, weights map[string]float64) {
	q := NormalizeQuery(lq.query)
	toks = KwTokens(q)

	wanted := func(it Item) bool {
		return it.IsActive() &&
			(lq.kind == "" || it.Kind == lq.kind) &&
			(lq.kind != "" || !s.cfg.Vocabulary.IsNonSearchable(it.Kind)) &&
			(lq.subject == "" || strings.EqualFold(it.Subject, lq.subject))
	}

	s.mu.RLock()
	var parts []*lexPart
	if !lq.ownOnly {
		parts = s.lex.in(lq.scope)
	}
	// Private items are in no index and are candidates only for their owner. A
	// search that names no caller never sees one.
	var own []Item
	if lq.userHash != "" {
		for id := range s.lex.private {
			if it := s.cells[id]; VisibleToUser(it, lq.userHash) && wanted(it) {
				own = append(own, it)
			}
		}
	}
	corpus := len(own)
	for _, p := range parts {
		corpus += s.eligibleLocked(p, lq.kind, lq.subject)
	}
	s.mu.RUnlock()

	// Distinctiveness weights are computed once per query, against the corpus
	// searched and not the candidates found in it (see tokenWeights).
	weights = tokenWeightsFunc(toks, corpus, func(t string) int {
		df := 0
		for _, p := range parts {
			df += p.vocab.wordDocFreq(t)
		}
		return df
	})

	// Which tokens each item matches, from the vocabulary: an item that matches
	// too few fails the coverage gate, so only the others are looked at.
	cover := make(map[string]uint64)
	var ids []string
	for _, p := range parts {
		covered := p.vocab.Coverage(toks, func(id string, mask uint64) {
			if passesCoverage(mask, toks, weights) {
				cover[id] = mask
				ids = append(ids, id)
			}
		})
		if !covered { // no tokens, or more than a mask holds: read every item
			s.mu.RLock()
			for id := range p.kinds {
				ids = append(ids, id)
			}
			s.mu.RUnlock()
		}
	}
	cands := make([]Item, 0, len(ids)+len(own))
	s.mu.RLock()
	for _, id := range ids {
		// An item can have gone, or become private, since the vocabulary was read.
		if it, ok := s.cells[id]; ok && !IsPrivateItem(it) && wanted(it) {
			cands = append(cands, it)
		}
	}
	s.mu.RUnlock()
	cands = append(cands, own...)
	if lq.keep != nil {
		kept := cands[:0]
		for _, it := range cands {
			if lq.keep(it) {
				kept = append(kept, it)
			}
		}
		cands = kept
	}

	frac := make(map[string]float64)
	trigramCands := make(map[string]struct{})
	if len(cands) > 0 {
		grams := TokenGrams(toks)
		for _, p := range parts {
			p.kw.overlapInto(grams, frac, trigramCands)
		}
	}
	items, trigramHit = rankAndLimitPerKind(q, toks, cands, cover, frac, trigramCands, weights, lq.limit, lq.perKind)
	// The candidates share their slices with the store, which changes links in
	// place under its lock: what is returned is copied under it.
	s.mu.RLock()
	for i := range items {
		items[i] = items[i].Clone()
	}
	s.mu.RUnlock()
	return items, trigramHit, toks, weights
}

// eligibleLocked is how many of a part's items a search for kind and subject
// could return. The caller holds the store's lock.
func (s *Store) eligibleLocked(p *lexPart, kind, subject string) int {
	n := 0
	if subject == "" {
		if kind != "" {
			return p.count[kind]
		}
		for k, c := range p.count {
			if !s.cfg.Vocabulary.IsNonSearchable(k) {
				n += c
			}
		}
		return n
	}
	for id, k := range p.kinds {
		if (kind == "" && !s.cfg.Vocabulary.IsNonSearchable(k) || kind != "" && k == kind) && strings.EqualFold(s.cells[id].Subject, subject) {
			n++
		}
	}
	return n
}
