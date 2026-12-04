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
	"reflect"
	"strings"
	"time"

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
	// Read before the rows: a write after this shows up as a moved version.
	if seen, ok, err := r.notesVersions(ctx); ok && err == nil {
		r.seenMu.Lock()
		r.notesSeen = seen
		r.seenMu.Unlock()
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
	if err := r.AddSnapshotBytes(ctx, b); err != nil {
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

// flushToStore writes the entry's current notes to the store. Caller holds no
// entry lock.
func (r *Registry) flushToStore(ctx context.Context, e *projectEntry) error {
	r.mu.RLock()
	st := r.notesStore
	r.mu.RUnlock()
	e.mu.Lock()
	ixr, label := e.ixr, e.label
	e.mu.Unlock()
	if st == nil || ixr == nil {
		return nil
	}
	if err := st.Sync(ctx, label, ixr.NotesState()); err != nil {
		return fmt.Errorf("notes store: sync %s: %w", label, err)
	}
	r.markOwnWrite(st, label)
	e.mu.Lock()
	e.dirty = false
	e.mu.Unlock()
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
// the in-memory copy. It refuses a map that is not store-backed, so it cannot
// delete a snapshot someone built.
func (r *Registry) RemoveNotesMap(ctx context.Context, label string) (bool, error) {
	r.notesMu.Lock() // a reload that read the rows before this cannot register the map again
	defer r.notesMu.Unlock()
	r.mu.Lock()
	st := r.notesStore
	e := r.entries[label]
	if st == nil || e == nil {
		r.mu.Unlock()
		return false, nil
	}
	e.mu.RLock()
	stored := e.storeBacked
	e.mu.RUnlock()
	if !stored {
		r.mu.Unlock()
		return false, fmt.Errorf("map %q is not a notes map held in the store", label)
	}
	delete(r.entries, label)
	r.mu.Unlock()
	if err := st.Delete(ctx, label); err != nil {
		return true, err
	}
	return true, nil
}

// notesVersions reads the store's versions, or reports that it has none. A
// store has them when it has a Versions method: a hash per map label that moves
// when any process writes, replaces or removes one of its notes. The cell store
// has it; the SQLite store serves a single replica, so it does not.
func (r *Registry) notesVersions(ctx context.Context) (map[string]string, bool, error) {
	r.mu.RLock()
	v, ok := r.notesStore.(interface {
		Versions(ctx context.Context) (map[string]string, error)
	})
	r.mu.RUnlock()
	if !ok {
		return nil, false, nil
	}
	cur, err := v.Versions(ctx)
	return cur, true, err
}

// markOwnWrite records the version of label that this process's own write
// produced as seen, so the poll does not reload what it just wrote. The version
// is the one the store computes from what this process holds (OwnVersion), not
// one read back: a write by another process, before or after ours, makes the
// store's version differ from it, and the next poll reloads.
func (r *Registry) markOwnWrite(st NotesStore, label string) {
	o, ok := st.(interface{ OwnVersion(label string) string })
	if !ok {
		return
	}
	own := o.OwnVersion(label)
	r.seenMu.Lock()
	defer r.seenMu.Unlock()
	if r.notesSeen == nil {
		return
	}
	if own == "" {
		delete(r.notesSeen, label)
	} else {
		r.notesSeen[label] = own
	}
}

// WatchStoredNotes reloads the notes maps another replica changed, polling the
// store's versions every interval the way access.Service.Watch does for
// tenants. It returns when ctx is done, or at once for a store with no version.
func (r *Registry) WatchStoredNotes(ctx context.Context, every time.Duration) {
	if _, ok, _ := r.notesVersions(ctx); !ok {
		return
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			tctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			if err := r.ReloadStoredNotes(tctx); err != nil {
				r.logger.Warn().Err(err).Msg("notes store: poll failed; retrying")
			}
			cancel()
		}
	}
}

// ReloadStoredNotes reloads every notes map whose version moved since it was
// last read: a note another replica wrote or replaced appears, one it forgot
// goes. A map that fails to load is logged and retried at the next call; the
// others still reload. A resident map is changed in place, only where notes
// differ, from the stored vectors. It waits for Remember, Forget, a map removal
// and a sweep in flight, and each of those waits for it, so a reload never
// reverts a write of this process nor brings back a map or note it removed.
func (r *Registry) ReloadStoredNotes(ctx context.Context) error {
	cur, ok, err := r.notesVersions(ctx)
	if !ok {
		return nil
	}
	if err != nil {
		return fmt.Errorf("notes store: versions: %w", err)
	}
	r.notesMu.Lock()
	defer r.notesMu.Unlock()
	r.sweepMu.Lock()
	defer r.sweepMu.Unlock()
	r.seenMu.Lock()
	seen := make(map[string]string, len(r.notesSeen))
	for l, v := range r.notesSeen {
		seen[l] = v
		if _, held := cur[l]; !held {
			cur[l] = "" // every note of it is gone: reload it as empty
		}
	}
	r.seenMu.Unlock()
	for label, ver := range cur {
		if seen[label] == ver {
			continue
		}
		if err := r.reloadNotesMap(ctx, label); err != nil {
			r.logger.Warn().Err(err).Str("map", label).Msg("notes store: reload failed; retrying")
			continue
		}
		r.seenMu.Lock()
		if r.notesSeen == nil {
			r.notesSeen = map[string]string{}
		}
		if ver == "" {
			delete(r.notesSeen, label)
		} else {
			r.notesSeen[label] = ver
		}
		r.seenMu.Unlock()
	}
	return nil
}

// reloadNotesMap makes the in-memory map label equal to the store's rows.
// Caller holds notesMu and sweepMu exclusively.
func (r *Registry) reloadNotesMap(ctx context.Context, label string) error {
	r.mu.RLock()
	st := r.notesStore
	r.mu.RUnlock()
	d, err := st.Load(ctx, label)
	if err != nil {
		return err
	}
	if d == nil {
		d = &NotesData{}
	}
	e := r.entry(label)
	stored := false
	if e != nil {
		e.mu.RLock()
		stored = e.storeBacked
		e.mu.RUnlock()
	}
	if !stored { // a map another replica created, or a file the store now overrides
		if len(d.Files) == 0 {
			return nil
		}
		return r.registerStoredNotes(ctx, label, d)
	}
	if _, err := r.loadEntry(ctx, e); err != nil {
		return err
	}
	e.mu.RLock()
	ixr := e.ixr
	e.mu.RUnlock()
	if ixr == nil {
		return nil
	}
	return ixr.applyNotes(ctx, *d)
}

// applyNotes makes the map's notes equal d, touching only the notes that
// differ, and seeds the stored vectors first so nothing is embedded again.
func (ixr *Indexer) applyNotes(ctx context.Context, d NotesData) error {
	ixr.mu.Lock()
	defer ixr.mu.Unlock()
	if len(ixr.repos) != 1 {
		return fmt.Errorf("notes map has %d repos, want 1", len(ixr.repos))
	}
	rs := ixr.repos[0]
	changed := false
	for rel, res := range d.Files {
		if cur, ok := rs.files[rel]; !ok || !reflect.DeepEqual(cur, res) {
			rs.files[rel] = res
			changed = true
		}
	}
	for rel := range rs.files {
		if _, ok := d.Files[rel]; !ok {
			delete(rs.files, rel)
			changed = true
		}
	}
	if !changed {
		return nil
	}
	ixr.ix.LoadCache(d.Cache)
	ixr.buildGraphLocked()
	if err := ixr.ix.EmbedMissing(ctx); err != nil {
		return fmt.Errorf("re-embed: %w", err)
	}
	ixr.lastBuilt = time.Now()
	return nil
}
