package index

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/rs/zerolog"
)

// IndexEntry is the per-cell record indexed in CellStore: the
// searchable metadata projection of a memory cell (Title+Content is what gets
// embedded; the other fields drive filtering). Not a document/file.
type IndexEntry struct {
	ID         string
	Kind       string
	Scope      string
	Subject    string
	Title      string
	Content    string
	Confidence string
	Status     string
	Tags       []string
	EventDate  string // RFC3339, only set for kind=event

	// Caller-supplied metadata for cells that stand for something that happened
	// (an event, a filed report). Zero for ordinary memory items. The index only
	// stores and filters on it; what the values mean is the caller's.

	// Timestamp is when the underlying occurrence happened; the "since" window of
	// GetRecentBySubject and SearchByEmbedding filters on it.
	Timestamp time.Time
	// Source is where the occurrence came from. SearchByEmbedding can require an
	// exact match, so a near-identical text from another source is not a hit.
	Source string
	// Service is the key GetRecentBySubject filters on.
	Service string
	// Disposition is the outcome recorded for the occurrence. Empty while it is
	// still in flight; SearchByEmbedding and GetRecentBySubject skip such cells.
	Disposition string
	// Partition is the partition the cell belongs to. Empty means visible to
	// every partition; a cell naming another partition is never returned.
	Partition string
	// GroupID ties the cell to a caller-side group (may be empty).
	GroupID string
	// Type, Message, Severity and Classification are free labels the caller
	// reads back from a hit.
	Type, Message, Severity, Classification string
}

// CellSearchResult is a memory cell returned by CellStore.Search.
type CellSearchResult struct {
	Document IndexEntry
	Score    float32
}

// subjectIndex holds one subject's cells, in one block per partition. A search
// compares the query with every cell of the blocks it is allowed, so its cost
// follows the size of the caller's own partition. An approximate graph (HNSW)
// stood here before. It answers a larger store faster, but it cannot forget a
// vector, so every deleted or edited cell cost a rebuild of the whole graph.
type subjectIndex struct {
	mu     sync.RWMutex
	blocks map[string]*block
	home   map[string]string // cell id to the key of its block
}

func newSubjectIndex() *subjectIndex {
	return &subjectIndex{blocks: make(map[string]*block), home: make(map[string]string)}
}

// insert puts doc in the block of its partition and reports whether it did. A
// block's rows all have one length, so a vector of another is refused, unless
// doc is the only cell there. The callers check the length before; this keeps a
// mistake of theirs from shifting the rows of every other cell.
func (s *subjectIndex) insert(doc IndexEntry, embedding []float32) bool {
	key := blockKey(&doc)
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.blocks[key]
	old, ok := s.home[doc.ID]
	if alone := ok && old == key && len(b.docs) == 1; b != nil && b.dim != len(embedding) && !alone {
		return false
	}
	if ok && (old != key || b.dim != len(embedding)) {
		s.removeLocked(doc.ID)
		b = s.blocks[key]
	}
	if b == nil {
		b = newBlock(len(embedding))
		s.blocks[key] = b
	}
	b.put(doc, embedding)
	s.home[doc.ID] = key
	return true
}

// remove drops id and reports whether it was there.
func (s *subjectIndex) remove(id string) bool {
	s.mu.RLock()
	_, ok := s.home[id]
	s.mu.RUnlock()
	if !ok { // the usual answer when a store asks every subject
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.removeLocked(id)
}

func (s *subjectIndex) removeLocked(id string) bool {
	key, ok := s.home[id]
	if !ok {
		return false
	}
	delete(s.home, id)
	b := s.blocks[key]
	b.remove(id)
	if len(b.docs) == 0 {
		delete(s.blocks, key)
	}
	return true
}

// allowed is the blocks scope lets a search into: the common one always, and
// every one when scope is nil. The caller holds the read lock.
func (s *subjectIndex) allowed(scope func(partition string) bool) []*block {
	out := make([]*block, 0, len(s.blocks))
	for key, b := range s.blocks {
		if key == "" || scope == nil || scope(key) {
			out = append(out, b)
		}
	}
	return out
}

func (s *subjectIndex) search(embedding []float32, topK int, kindFilter string) []CellSearchResult {
	return s.searchScoped(embedding, nil, scan{topK: topK, kind: kindFilter})
}

func (s *subjectIndex) searchScoped(embedding []float32, scope func(string) bool, sc scan) []CellSearchResult {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return results(scanBlocks(embedding, s.allowed(scope), sc))
}

// ranksAbove is ahead for results already copied out.
func ranksAbove(a, b *CellSearchResult) bool {
	return ahead(&hit{doc: &a.Document, cos: a.Score}, &hit{doc: &b.Document, cos: b.Score})
}

// CellStore holds a per-subject index. Each subject's cells are
// isolated so cross-subject interference is impossible.
type CellStore struct {
	mu       sync.RWMutex
	subjects map[string]*subjectIndex
	embedder *Embedder
	logger   zerolog.Logger

	// queryCache is the exact-match LRU in front of every query-side embed this
	// store makes. Documents are embedded once, at index time, and never cached.
	// nil when embedder is nil.
	queryCache *queryEmbedCache

	// dim is the embedding dimension of every vector in the store (one embedder,
	// so one dimension across subjects): the embedder's configured output
	// dimension when known, else the first vector inserted or seeded. 0 means
	// not yet known. Guarded by mu.
	dim int
}

// NewCellStore creates an empty CellStore.
func NewCellStore(embedder *Embedder, logger zerolog.Logger) *CellStore {
	s := &CellStore{
		subjects: make(map[string]*subjectIndex),
		embedder: embedder,
		logger:   logger,
	}
	if embedder != nil {
		s.queryCache = newQueryEmbedCache(embedder, defaultQueryEmbedCacheCapacity, embedder.maxInputChars)
		s.dim = embedder.OutputDims()
	}
	return s
}

// embedQuery routes a search-query embedding through the store's cache.
func (s *CellStore) embedQuery(ctx context.Context, text string) ([]float32, error) {
	if s.queryCache == nil {
		return s.embedder.EmbedQuery(ctx, text)
	}
	return s.queryCache.Get(ctx, text)
}

// SearchTiming is the embed-versus-index split of one search: an embedder
// latency spike and an in-memory scan spike are indistinguishable from the total.
type SearchTiming struct {
	Embed time.Duration
	Index time.Duration
}

type timingSinkKey struct{}

// WithTimingSink asks Search, SearchSubject and SearchExhaustive to report their
// phase split to fn.
func WithTimingSink(ctx context.Context, fn func(SearchTiming)) context.Context {
	return context.WithValue(ctx, timingSinkKey{}, fn)
}

func reportTiming(ctx context.Context, t SearchTiming) {
	if fn, ok := ctx.Value(timingSinkKey{}).(func(SearchTiming)); ok {
		fn(t)
	}
}

// QueryEmbedCacheStats reads the query-embedding cache counters; zero when the
// store has no cache.
func (s *CellStore) QueryEmbedCacheStats() QueryEmbedCacheStats {
	if s.queryCache == nil {
		return QueryEmbedCacheStats{}
	}
	return s.queryCache.Stats()
}

// checkDim sets the store dimension from vec when it is unknown, else reports
// whether vec has it, logging a mismatch. An empty vector has none.
func (s *CellStore) checkDim(id string, vec []float32) bool {
	if len(vec) == 0 {
		s.logger.Warn().Str("id", id).Msg("memory cell store: empty embedding, rejecting insert")
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dim == 0 {
		s.dim = len(vec)
		return true
	}
	if len(vec) != s.dim {
		s.logger.Warn().Str("id", id).Int("got", len(vec)).Int("want", s.dim).
			Msg("memory cell store: embedding dimension mismatch, rejecting insert")
		return false
	}
	return true
}

// hasDim reports whether the store dimension is known and is n.
func (s *CellStore) hasDim(n int) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.dim != 0 && s.dim == n
}

// dimMismatch reports whether a query vector disagrees with the store
// dimension. A store with nothing indexed never mismatches.
func (s *CellStore) dimMismatch(vec []float32) bool {
	s.mu.RLock()
	dim := s.dim
	s.mu.RUnlock()
	if dim == 0 || len(vec) == dim {
		return false
	}
	s.logger.Warn().Int("got", len(vec)).Int("want", dim).
		Msg("memory cell store: query embedding dimension mismatch, rejecting search")
	return true
}

// snapshotSubjects copies the subject index pointers under the lock, so a
// concurrent getOrCreate cannot race the iteration.
func (s *CellStore) snapshotSubjects() []*subjectIndex {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*subjectIndex, 0, len(s.subjects))
	for _, idx := range s.subjects {
		out = append(out, idx)
	}
	return out
}

// SetScoreGap is kept for callers that still set a cutoff. The store no longer
// cuts its results: a cutoff applied here, before the caller has filtered what
// it may see and fused the semantic channel with the lexical one, starves a
// caller whose answers sit a few points below a hit it cannot read. A caller
// that wants a cutoff applies CutAtGap or CutAtLargestGap to the results it
// kept.
//
// Deprecated: it has no effect.
func (s *CellStore) SetScoreGap(float32) {}

// CutAtGap drops the tail of results (sorted by Score, best first) that falls
// more than gap below the top score. A zero or negative gap keeps everything.
func CutAtGap(results []CellSearchResult, gap float32) []CellSearchResult {
	if gap <= 0 || len(results) <= 1 {
		return results
	}
	floor := results[0].Score - gap
	for i, r := range results {
		if r.Score < floor {
			return results[:i]
		}
	}
	return results
}

// CutAtLargestGap drops the tail of results (sorted by Score, best first) at
// their steepest score drop. On a corpus whose documents resemble each other,
// every document scores something against every query, so a query with one
// right answer still fills the window with near-ties a few points below it.
// The signal is not the absolute score, which moves with the query, but where
// the list falls off a cliff; keeping everything above the largest single drop
// adapts to how many answers the query has, which a fixed threshold cannot. It
// trades recall for precision, so it is for a caller that wants it.
func CutAtLargestGap(results []CellSearchResult) []CellSearchResult {
	if len(results) < 2 {
		return results
	}
	// Ties go to the earliest gap, and "tie" allows a small margin: a list that
	// declines evenly has no cliff, and float32 rounding would otherwise pick an
	// arbitrary one of its equal gaps.
	const margin = 1.0001
	best, cut := float32(0), len(results)
	for i := 0; i < len(results)-1; i++ {
		if d := results[i].Score - results[i+1].Score; d > best*margin {
			best, cut = d, i+1
		}
	}
	return results[:cut]
}

func (s *CellStore) getOrCreate(subject string) *subjectIndex {
	s.mu.RLock()
	idx := s.subjects[subject]
	s.mu.RUnlock()
	if idx != nil {
		return idx
	}
	s.mu.Lock()
	if s.subjects[subject] == nil {
		s.subjects[subject] = newSubjectIndex()
	}
	idx = s.subjects[subject]
	s.mu.Unlock()
	return idx
}

// Index embeds and stores a memory cell document.
func (s *CellStore) Index(ctx context.Context, doc IndexEntry) ([]float32, error) {
	embedding, err := s.embedder.EmbedDocument(ctx, cellEmbedText(doc))
	if err != nil {
		return nil, fmt.Errorf("embed cell %s: %w", doc.ID, err)
	}
	if !s.checkDim(doc.ID, embedding) {
		return nil, fmt.Errorf("embed cell %s: dimension %d does not match index dimension", doc.ID, len(embedding))
	}
	s.put(doc, embedding)
	return embedding, nil
}

// SeedFromEmbedding inserts a pre-embedded cell without calling the embedding
// API. It returns false, inserting nothing, when the vector's length disagrees
// with the store dimension (a cell embedded by another model): the caller
// should re-embed it. An empty embedding has nothing to seed and returns true.
//
// The dimension is the embedder's configured output dimension when known, so a
// stale wrong-dimension cell seeded first cannot lock the store to a wrong
// shape; a seeded vector only sets it when it is not known.
func (s *CellStore) SeedFromEmbedding(doc IndexEntry, embedding []float32) bool {
	if len(embedding) == 0 {
		return true
	}
	if !s.checkDim(doc.ID, embedding) {
		return false
	}
	s.put(doc, embedding)
	return true
}

// put inserts doc into its subject's index and takes it out of any other: a
// cell whose subject changed would otherwise stay in its old subject's index
// too, and a search across subjects would return it twice.
func (s *CellStore) put(doc IndexEntry, embedding []float32) {
	target := s.getOrCreate(doc.Subject)
	for _, idx := range s.snapshotSubjects() {
		if idx != target {
			idx.remove(doc.ID)
		}
	}
	if !target.insert(doc, embedding) {
		s.logger.Error().Str("id", doc.ID).Int("got", len(embedding)).
			Msg("memory cell store: vector length differs from its partition's, cell not indexed")
	}
}

// Search returns the top-k results across every subject's index. An optional
// kindFilter (e.g. "stable_fact") restricts them to one kind. Subject-scoped
// search is SearchSubject.
func (s *CellStore) Search(ctx context.Context, query string, topK int, kindFilter string) ([]CellSearchResult, error) {
	results, _, err := s.SearchTimed(ctx, query, topK, kindFilter)
	return results, err
}

// SearchTimed is Search that also returns the embed-versus-index split.
func (s *CellStore) SearchTimed(ctx context.Context, query string, topK int, kindFilter string) ([]CellSearchResult, SearchTiming, error) {
	return s.SearchScoped(ctx, query, topK, kindFilter, nil, nil)
}

// SearchScoped is SearchTimed over the partitions scope accepts, and the cells of
// no partition and the shared ones, which it always reads. Another partition's
// cells are not looked at. keep, when set, further decides cell by cell: it is
// asked before a cell takes one of the topK places (all, when topK is not
// positive), so a cell the caller may not have never costs it one it may. Both
// are asked under the index's read lock: neither may call the store, nor wait for
// a lock that is held while a cell is written.
func (s *CellStore) SearchScoped(ctx context.Context, query string, topK int, kindFilter string, scope func(partition string) bool, keep func(IndexEntry) bool) ([]CellSearchResult, SearchTiming, error) {
	embedStart := time.Now()
	embedding, err := s.embedQuery(ctx, query)
	timing := SearchTiming{Embed: time.Since(embedStart)}
	if err != nil {
		return nil, timing, fmt.Errorf("embed query: %w", err)
	}
	if s.dimMismatch(embedding) {
		return nil, timing, nil
	}
	indexStart := time.Now()
	all := s.searchScoped(embedding, scope, newScan(topK, kindFilter, keep))
	timing.Index = time.Since(indexStart)
	reportTiming(ctx, timing)
	logSearchScores(s.logger, "Search", query, all)
	if topK > 0 && len(all) > topK {
		all = all[:topK]
	}
	return all, timing, nil
}

// searchAll merges the top-k of every subject's index, best first, with no
// score cutoff.
func (s *CellStore) searchAll(embedding []float32, topK int, kindFilter string) []CellSearchResult {
	return s.searchScoped(embedding, nil, scan{topK: topK, kind: kindFilter})
}

func (s *CellStore) searchScoped(embedding []float32, scope func(string) bool, sc scan) []CellSearchResult {
	var all []CellSearchResult
	for _, idx := range s.snapshotSubjects() {
		all = append(all, idx.searchScoped(embedding, scope, sc)...)
	}
	sort.Slice(all, func(i, j int) bool { return ranksAbove(&all[i], &all[j]) })
	return all
}

func newScan(topK int, kind string, keep func(IndexEntry) bool) scan {
	sc := scan{topK: topK, kind: kind}
	if keep != nil {
		sc.keep = func(e *IndexEntry) bool { return keep(*e) }
	}
	return sc
}

// SearchSubject searches within the given subject's index and merges results
// from the global (empty subject) index, returning top-k by score.
func (s *CellStore) SearchSubject(ctx context.Context, query, subject string, topK int, kindFilter string) ([]CellSearchResult, error) {
	return s.SearchSubjectScoped(ctx, query, subject, topK, kindFilter, nil, nil)
}

// SearchSubjectScoped is SearchSubject limited by scope and keep, which mean what
// they do for SearchScoped.
func (s *CellStore) SearchSubjectScoped(ctx context.Context, query, subject string, topK int, kindFilter string, scope func(partition string) bool, keep func(IndexEntry) bool) ([]CellSearchResult, error) {
	embedStart := time.Now()
	embedding, err := s.embedQuery(ctx, query)
	timing := SearchTiming{Embed: time.Since(embedStart)}
	if err != nil {
		return nil, fmt.Errorf("embed query: %w", err)
	}
	if s.dimMismatch(embedding) {
		return nil, nil
	}
	indexStart := time.Now()
	s.mu.RLock()
	subjectIdx := s.subjects[subject]
	globalIdx := s.subjects[""]
	s.mu.RUnlock()

	sc := newScan(topK, kindFilter, keep)
	var results []CellSearchResult
	if subjectIdx != nil {
		results = append(results, subjectIdx.searchScoped(embedding, scope, sc)...)
	}
	if globalIdx != nil && subject != "" {
		results = append(results, globalIdx.searchScoped(embedding, scope, sc)...)
	}

	timing.Index = time.Since(indexStart)
	reportTiming(ctx, timing)
	sort.Slice(results, func(i, j int) bool { return results[i].Score > results[j].Score })
	logSearchScores(s.logger, "SearchSubject", query, results)
	if len(results) > topK {
		results = results[:topK]
	}
	return results, nil
}

// logSearchScores emits the per-result cosine score spread (absolute score and
// %-of-top) at trace level, so the --semantic-score-gap cutoff can be observed
// and re-tuned against live data. Silent below --log-level=trace.
func logSearchScores(logger zerolog.Logger, where, query string, results []CellSearchResult) {
	if len(results) == 0 || logger.GetLevel() > zerolog.TraceLevel {
		return
	}
	ev := logger.Trace().Str("where", where).Str("query", query).Int("n", len(results))
	top := results[0].Score
	for i, r := range results {
		frac := float32(1)
		if top != 0 {
			frac = r.Score / top
		}
		ev = ev.Str(fmt.Sprintf("r%02d", i),
			fmt.Sprintf("%.4f (%.1f%% of top) %q", r.Score, frac*100, truncateTitle(r.Document.Title, 40)))
	}
	ev.Msg("semantic score spread")
}

func truncateTitle(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

// Delete removes a memory cell by ID across all subject indexes.
func (s *CellStore) Delete(_ context.Context, id string) error {
	for _, idx := range s.snapshotSubjects() {
		if idx.remove(id) {
			return nil
		}
	}
	return nil
}

// CollectionSize returns total indexed cells across all subjects.
func (s *CellStore) CollectionSize() int64 {
	var n int64
	for _, idx := range s.snapshotSubjects() {
		idx.mu.RLock()
		n += int64(len(idx.home))
		idx.mu.RUnlock()
	}
	return n
}

func cellEmbedText(doc IndexEntry) string {
	parts := []string{doc.Kind}
	if doc.Scope != "" {
		parts = append(parts, doc.Scope)
	}
	if doc.Subject != "" {
		parts = append(parts, doc.Subject)
	}
	parts = append(parts, doc.Title, doc.Content)
	return capEmbedText(strings.Join(parts, " "))
}

// maxCellEmbedChars caps the text one cell sends to the embedder. A local
// embedder rejects an input over its batch size (2048 tokens) outright, and a
// long note passed that and failed to index forever. JSON runs about 2 bytes a
// token and the tokenizer never makes more tokens than bytes, so a cap under
// 2048 bytes is the one that always fits; the head (kind, subject, title, the
// start of the content) is what similarity needs.
const maxCellEmbedChars = 1800

// capEmbedText cuts s to maxCellEmbedChars bytes on a rune boundary.
func capEmbedText(s string) string {
	if len(s) <= maxCellEmbedChars {
		return s
	}
	return cutOnRune(s, maxCellEmbedChars)
}

// cutOnRune cuts s to at most n bytes, on the last complete rune.
func cutOnRune(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// SearchExhaustive ranks every entry the caller may see by exact cosine, with no
// fetch window: the subject's own cells and the global ones, or
// every subject's when subject is empty. It exists for one caller. A plain
// search returns its top-K window, and a caller that drops hits afterwards (a
// cell deleted or retired on another replica is still indexed here) can see the
// whole window rejected although other cells would have qualified. This hands
// back the full ranked population so the caller's filter gets every candidate.
// No score gap is applied.
func (s *CellStore) SearchExhaustive(ctx context.Context, query, subject string, kindFilter string) ([]CellSearchResult, error) {
	embedding, err := s.embedQuery(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("embed query: %w", err)
	}
	if s.dimMismatch(embedding) {
		return nil, nil
	}
	var idxs []*subjectIndex
	if subject == "" {
		idxs = s.snapshotSubjects()
	} else {
		s.mu.RLock()
		for _, k := range []string{subject, ""} {
			if idx := s.subjects[k]; idx != nil {
				idxs = append(idxs, idx)
			}
		}
		s.mu.RUnlock()
	}
	var all []CellSearchResult
	for _, idx := range idxs {
		all = append(all, idx.search(embedding, 0, kindFilter)...)
	}
	sort.Slice(all, func(i, j int) bool { return ranksAbove(&all[i], &all[j]) })
	return all, nil
}
