package engine

// The registry side of a NotesStore: loading stored notes maps at start,
// importing an existing snapshot file once, and writing a change through to
// the store in place of a rewrite of the map's file (ADR-071).

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"time"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/index"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

// EncodeSnapshot is a snapshot as the bytes AddSnapshotBytes reads: gzip over
// gob, plaintext.
func EncodeSnapshot(s *Snapshot) ([]byte, error) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	enc := gob.NewEncoder(gz)
	if err := enc.Encode(&s.Header); err != nil {
		return nil, fmt.Errorf("encode header: %w", err)
	}
	if err := enc.Encode(&s.Body); err != nil {
		return nil, fmt.Errorf("encode body: %w", err)
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// NotesState copies the notes map's per-note results and vector cache, the
// two pieces a NotesStore keeps. A vector no note uses any more is dropped
// first, so the store does not grow with every edit. Fingerprints holds only
// the stale vectors' own (Indexer.stale); the caller names the rest.
func (ixr *Indexer) NotesState() NotesData {
	ixr.mu.Lock()
	defer ixr.mu.Unlock()
	ixr.ix.PruneCache()
	files := make(map[string]parser.Result)
	if len(ixr.repos) == 1 {
		for rel, res := range ixr.repos[0].files {
			files[rel] = res
		}
	}
	cache := ixr.ix.CacheSnapshot()
	fps := map[string]string{}
	for text, fp := range ixr.stale {
		if _, ok := cache[text]; ok {
			fps[text] = fp
		}
	}
	return NotesData{Files: files, Cache: cache, Fingerprints: fps}
}

// SetNotesStore makes the registry keep its notes maps in s. Call it before
// LoadStoredNotes and before the first remember.
func (r *Registry) SetNotesStore(s NotesStore) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.notesStore = s
}

// HasNotesStore reports whether notes maps are kept in a store.
func (r *Registry) HasNotesStore() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.notesStore != nil
}

// LoadStoredNotes registers every notes map the store holds, from its rows and
// stored vectors, without calling the embedder for a note. A map the store
// holds replaces a file of the same label: the store is the newer copy. A
// stored vector is used only when it was made with this server's embedding
// fingerprint (registerStoredNotes).
func (r *Registry) LoadStoredNotes(ctx context.Context) error {
	r.mu.RLock()
	st := r.notesStore
	r.mu.RUnlock()
	if st == nil {
		return nil
	}
	labels, err := st.Labels(ctx)
	if err != nil {
		return fmt.Errorf("notes store: %w", err)
	}
	for _, label := range labels {
		d, err := st.Load(ctx, label)
		if err != nil {
			return fmt.Errorf("notes store: load %s: %w", label, err)
		}
		if d == nil {
			continue
		}
		if err := r.registerStoredNotes(ctx, label, d); err != nil {
			return err
		}
	}
	return nil
}

// registerStoredNotes registers a notes map from what a store holds. A vector
// whose fingerprint is not the server's own (another model, input cap, or
// none: stored before fingerprints were kept) is stale: of the server's
// dimensions it keeps serving searches until EmbedStoredNotes replaces it, as
// a cell's stale vector does in the memory server (ADR-005); of other
// dimensions it is dropped. Unlike a snapshot's header (checkFingerprint),
// the model name decides here: a stored vector carries no other sign of the
// model that made it, so a renamed model label embeds the notes once more.
func (r *Registry) registerStoredNotes(ctx context.Context, label string, d *NotesData) error {
	own := r.fingerprint.Digest()
	stale, dropped := map[string]string{}, 0
	for text, vec := range d.Cache {
		switch fp := d.Fingerprints[text]; {
		case fp == own:
		case len(vec) == r.fingerprint.Dims:
			stale[text] = fp
		default:
			delete(d.Cache, text)
			dropped++
		}
	}
	unembedded := len(stale) > 0
	for _, res := range d.Files {
		for _, n := range res.Nodes {
			if _, ok := d.Cache[n.Content]; n.Content != "" && !ok {
				unembedded = true
			}
		}
	}
	if len(stale) > 0 || dropped > 0 {
		r.logger.Info().Str("map", label).Int("stale", len(stale)).Int("dropped", dropped).
			Msg("memory: stored note vectors not made with this embedding model; the notes are embedded again in the background")
	}
	snap := &Snapshot{
		Header: SnapshotHeader{
			Version:       snapshotVersion,
			Label:         label,
			RepoPath:      "memory://" + label,
			Fingerprint:   r.fingerprint,
			Summary:       memorySummary(label),
			SummarySource: "explicit",
		},
		Body: SnapshotBody{Files: d.Files, Cache: d.Cache},
	}
	nodes := 0
	for _, res := range d.Files {
		nodes += len(res.Nodes)
	}
	snap.Header.Nodes = nodes
	b, err := EncodeSnapshot(snap)
	if err != nil {
		return err
	}
	if err := r.addSnapshotBytes(ctx, b, true); err != nil {
		return fmt.Errorf("register stored notes %s: %w", label, err)
	}
	r.mu.Lock()
	if e := r.entries[label]; e != nil {
		e.storeBacked = true
		e.unembedded = unembedded
		e.stale = stale
	}
	r.mu.Unlock()
	return nil
}

// ImportNotesFile copies the notes map label out of its snapshot file into the
// store, once: it does nothing when the store already holds label, or when the
// registry has no file for it, or when the file holds anything but notes. The
// file is read, never changed or removed.
func (r *Registry) ImportNotesFile(ctx context.Context, label string) (bool, error) {
	r.mu.RLock()
	st := r.notesStore
	e := r.entries[label]
	r.mu.RUnlock()
	if st == nil || e == nil || e.storeBacked || e.snapshotPath == "" {
		return false, nil
	}
	held, err := st.Load(ctx, label)
	if err != nil {
		return false, err
	}
	if held != nil {
		return false, nil
	}
	snap, err := ReadSnapshotWith(e.snapshotPath, r.snapshotKeys())
	if err != nil {
		return false, fmt.Errorf("import %s: %w", label, err)
	}
	for _, res := range snap.Body.Files {
		for _, n := range res.Nodes {
			if n.Kind != memoryKind {
				return false, fmt.Errorf("import %s: the file holds %s nodes, not only notes", label, n.Kind)
			}
		}
	}
	// The file's vectors were made with the fingerprint in its header.
	d := NotesData{Files: snap.Body.Files, Cache: snap.Body.Cache, Fingerprints: make(map[string]string, len(snap.Body.Cache))}
	made := snap.Header.Fingerprint.Digest()
	for text := range d.Cache {
		d.Fingerprints[text] = made
	}
	if err := st.Sync(ctx, label, d); err != nil {
		return false, err
	}
	if err := r.registerStoredNotes(ctx, label, &d); err != nil {
		return false, err
	}
	r.logger.Info().Str("map", label).Int("notes", len(d.Files)).Str("from", e.snapshotPath).Msg("notes map imported into the store (file left in place)")
	return true, nil
}

// flushToStore writes the notes of ixr to the store under label. flush calls it.
func (r *Registry) flushToStore(ctx context.Context, label string, ixr *Indexer) error {
	r.mu.RLock()
	st := r.notesStore
	r.mu.RUnlock()
	if st == nil {
		return nil
	}
	// A vector is this server's embedder's unless it is stale (NotesState).
	d := ixr.NotesState()
	own := r.fingerprint.Digest()
	for text := range d.Cache {
		if _, ok := d.Fingerprints[text]; !ok {
			d.Fingerprints[text] = own
		}
	}
	if err := st.Sync(ctx, label, d); err != nil {
		return fmt.Errorf("notes store: sync %s: %w", label, err)
	}
	return nil
}

// StartNotesEmbedder runs EmbedStoredNotes at once and then every interval
// until ctx is done, so a stored note gets a vector of this server's embedder
// without a request waiting for it, and a failed attempt is tried again no
// sooner than interval later. ctx is the server's, not a request's. It returns
// a wait func that blocks until the loop has stopped.
func (r *Registry) StartNotesEmbedder(ctx context.Context, interval time.Duration) (wait func()) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			r.EmbedStoredNotes(ctx)
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}()
	return func() { <-done }
}

// EmbedStoredNotes embeds, map by map, the stored notes that have no vector of
// this server's embedder or a stale one (registerStoredNotes), and writes each
// map back once it has new vectors. A note the embedder refuses keeps what it
// had and is tried again on the next call.
func (r *Registry) EmbedStoredNotes(ctx context.Context) {
	r.mu.RLock()
	entries := make([]*projectEntry, 0, len(r.entries))
	for _, e := range r.entries {
		entries = append(entries, e)
	}
	r.mu.RUnlock()
	for _, e := range entries {
		if ctx.Err() != nil {
			return
		}
		r.embedStoredNotes(ctx, e)
	}
}

// embedStoredNotes is EmbedStoredNotes for one map; one call at a time per
// map.
func (r *Registry) embedStoredNotes(ctx context.Context, e *projectEntry) {
	e.mu.Lock()
	if !e.storeBacked || e.followed || !e.unembedded || e.embedding {
		e.mu.Unlock()
		return
	}
	e.embedding = true
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		e.embedding = false
		e.mu.Unlock()
	}()

	if _, err := r.loadEntry(ctx, e); err != nil {
		r.logger.Warn().Err(err).Str("map", e.label).Msg("memory: notes map not loaded for embedding")
		return
	}
	e.mu.RLock()
	ixr := e.ixr
	e.mu.RUnlock()
	set, left, err := ixr.embedPendingNotes(ctx, r.embedder)
	e.mu.Lock()
	if set > 0 {
		e.dirty = true
	}
	e.mu.Unlock()
	// New vectors, or a write-back of an earlier pass that failed. flush waits for
	// a write under way, which may leave vectors too, and does nothing on a clean map.
	if ferr := r.flush(ctx, e); ferr != nil {
		r.logger.Warn().Err(ferr).Str("map", e.label).Msg("memory: notes embedded again, but not written to the store; the next pass writes them")
		return
	}
	switch {
	case errors.Is(err, context.Canceled):
		r.logger.Debug().Str("map", e.label).Msg("memory: embedding stored notes stopped")
	case err != nil || left > 0:
		r.logger.Warn().Err(err).Str("map", e.label).Int("embedded", set).Int("left", left).
			Msg("memory: some notes have no vector of this embedding model yet; they keep the one they had, and are tried again later")
	default:
		e.mu.Lock()
		e.unembedded = false
		e.mu.Unlock()
		r.logger.Info().Str("map", e.label).Int("embedded", set).Msg("memory: notes embedded with this embedding model and written to the store")
	}
}

// embedPendingNotes embeds the texts that have no cached vector or a stale
// one. The texts are read and the vectors applied under the indexer's lock;
// the embedder runs without it, so a write to the map does not wait for it. A
// text that changed or went meanwhile is skipped. It returns how many texts
// got a vector and how many still lack one of this embedder.
func (ixr *Indexer) embedPendingNotes(ctx context.Context, emb index.Embedder) (set, left int, err error) {
	ixr.mu.Lock()
	texts := ixr.ix.Unembedded()
	ixr.ix.PruneCache()
	cached := ixr.ix.CacheSnapshot()
	for text := range ixr.stale {
		if _, ok := cached[text]; !ok { // its note is gone
			delete(ixr.stale, text)
			continue
		}
		texts = append(texts, text)
	}
	ixr.mu.Unlock()
	if len(texts) == 0 {
		return 0, 0, nil
	}

	vecs, err := embedEach(ctx, emb, texts)

	ixr.mu.Lock()
	defer ixr.mu.Unlock()
	set = ixr.ix.SetVectors(vecs)
	for text := range vecs {
		delete(ixr.stale, text)
	}
	return set, len(ixr.stale) + len(ixr.ix.Unembedded()), err
}

// embedEachFailures is how many texts in a row embedEach lets fail, one by
// one, before it takes the embedder for down and stops until the next pass.
const embedEachFailures = 3

// embedEach embeds texts in one batch, and when the batch fails, one by one,
// keeping what succeeds: a text the embedder refuses does not hold up the
// others. It stops after embedEachFailures failures in a row, and returns
// early, with what it has, when ctx ends.
func embedEach(ctx context.Context, emb index.Embedder, texts []string) (map[string][]float32, error) {
	out := make(map[string][]float32, len(texts))
	vecs, err := emb.EmbedBatch(ctx, texts)
	if err == nil && len(vecs) == len(texts) {
		for i, t := range texts {
			out[t] = vecs[i]
		}
		return out, nil
	}
	failed := 0
	for _, t := range texts {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		v, err := emb.EmbedBatch(ctx, []string{t})
		if err == nil && len(v) != 1 {
			err = fmt.Errorf("%d vectors for one text", len(v))
		}
		if err != nil {
			if failed++; failed >= embedEachFailures {
				return out, fmt.Errorf("embedder failed %d times in a row: %w", failed, err)
			}
			continue
		}
		failed = 0
		out[t] = v[0]
	}
	return out, ctx.Err()
}

// labelFilterKey carries a visibility rule in a context.
type labelFilterKey struct{}

// WithLabelFilter returns a context in which Resolve and ResolveByQN see only
// the maps visible(label) accepts. A map it hides is not found, whether named
// or reached by routing, so a caller cannot tell it exists (ADR-069).
func WithLabelFilter(ctx context.Context, visible func(label string) bool) context.Context {
	return context.WithValue(ctx, labelFilterKey{}, visible)
}

// LabelsVisible is Labels as the caller in ctx may see them (WithLabelFilter).
func (r *Registry) LabelsVisible(ctx context.Context) []string {
	var out []string
	for _, l := range r.Labels() {
		if labelVisible(ctx, l) {
			out = append(out, l)
		}
	}
	return out
}

func labelVisible(ctx context.Context, label string) bool {
	if v, ok := ctx.Value(labelFilterKey{}).(func(string) bool); ok && v != nil {
		return v(label)
	}
	return true
}

// TenantLabelPrefix starts the label of every tenant's memory map: the memory
// of tenant T is the map "mem.T".
const TenantLabelPrefix = "mem."

// TenantMapLabel is the memory map of a tenant.
func TenantMapLabel(tenant string) string { return TenantLabelPrefix + tenant }

// TenantVisibility is the rule for a caller bound to tenants: it sees every
// shared map, and the memory and the maps of its own tenants (LabelTenant). A
// caller with none, or with only the empty tenant, sees the shared maps.
func TenantVisibility(tenants ...string) func(label string) bool {
	own := map[string]bool{}
	for _, t := range tenants {
		own[t] = t != ""
	}
	return func(label string) bool {
		t, owned := LabelTenant(label)
		return !owned || own[t]
	}
}

// RemoveNotesMap drops a notes map held in the store: its rows go, and so does
// the in-memory copy. The rows go whether or not this process loaded the map
// (another replica may have served it). It refuses a resident map that is not
// store-backed, so it cannot delete a snapshot someone built. It reports
// whether the map was resident.
func (r *Registry) RemoveNotesMap(ctx context.Context, label string) (bool, error) {
	r.mu.Lock()
	st := r.notesStore
	e := r.entries[label]
	if st == nil {
		r.mu.Unlock()
		return false, nil
	}
	if e != nil {
		e.mu.RLock()
		stored := e.storeBacked
		e.mu.RUnlock()
		if !stored {
			r.mu.Unlock()
			return false, fmt.Errorf("map %q is not a notes map held in the store", label)
		}
		delete(r.entries, label)
	}
	r.mu.Unlock()
	if e != nil {
		// A write under way ends before the rows go; a later one finds the map
		// removed and does not bring it back.
		e.writeMu.Lock()
		defer e.writeMu.Unlock()
		e.removed = true
	}
	if err := st.Delete(ctx, label); err != nil {
		return e != nil, err
	}
	return e != nil, nil
}

// ForgetMap drops a map from the registry without touching the store or any
// file: the next start loads it again if the store still holds it. A write that
// begins after it fails; one under way is not undone.
func (r *Registry) ForgetMap(label string) {
	r.mu.Lock()
	e := r.entries[label]
	delete(r.entries, label)
	r.mu.Unlock()
	if e != nil {
		e.writeMu.Lock()
		e.removed = true
		e.writeMu.Unlock()
	}
}
