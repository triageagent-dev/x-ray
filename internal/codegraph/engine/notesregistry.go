package engine

// The registry side of a NotesStore: loading stored notes maps at start,
// importing an existing snapshot file once, and writing a change through to
// the store in place of a rewrite of the map's file (ADR-071).

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/gob"
	"fmt"
	"strings"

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
// first, so the store does not grow with every edit.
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
	return NotesData{Files: files, Cache: ixr.ix.CacheSnapshot()}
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
// holds replaces a file of the same label: the store is the newer copy.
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

func (r *Registry) registerStoredNotes(ctx context.Context, label string, d *NotesData) error {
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
	d := NotesData{Files: snap.Body.Files, Cache: snap.Body.Cache}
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
	if err := st.Sync(ctx, label, ixr.NotesState()); err != nil {
		return fmt.Errorf("notes store: sync %s: %w", label, err)
	}
	return nil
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

// TenantVisibility is the rule for a caller bound to tenant: it sees every map
// that is not some tenant's memory, and its own tenant's. An empty tenant is
// a caller with none, and sees no tenant's memory.
func TenantVisibility(tenant string) func(label string) bool {
	own := ""
	if tenant != "" {
		own = TenantMapLabel(tenant)
	}
	return func(label string) bool {
		if strings.HasPrefix(label, TenantLabelPrefix) {
			return label == own
		}
		return true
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
