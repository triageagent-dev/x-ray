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
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/hub"
	"reflect"
	"strings"
	"sync"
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

// errNotesNotLive is a reload of a map whose tenant this process does not know.
var errNotesNotLive = errors.New("notes map of a tenant that is not live here")

// SetNotesLive sets the check a reload makes before it registers a notes map
// this process does not hold: a tenant's map is registered only while live
// reports the tenant exists. Nil (the default) registers every map.
func (r *Registry) SetNotesLive(live func(ctx context.Context, label string) bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.notesLive = live
}

// sweepLock is the sweep lock of one map. Per map, so a reload or a removal that
// waits on one map's store or embedder holds up no other map's sweep, reload or
// tenant_delete.
func (r *Registry) sweepLock(label string) *sync.Mutex {
	k := strings.ToLower(strings.TrimSpace(label))
	r.notesLocksMu.Lock()
	defer r.notesLocksMu.Unlock()
	if r.sweepLocks == nil {
		r.sweepLocks = map[string]*sync.Mutex{}
	}
	l := r.sweepLocks[k]
	if l == nil {
		l = &sync.Mutex{}
		r.sweepLocks[k] = l
	}
	return l
}

// notesLock is the lock of one notes map. Each map has its own, so a write
// stuck in its embed or a reload of one tenant's memory never holds up the
// remember and forget of another.
func (r *Registry) notesLock(label string) *sync.RWMutex {
	k := strings.ToLower(strings.TrimSpace(label))
	r.notesLocksMu.Lock()
	defer r.notesLocksMu.Unlock()
	if r.notesLocks == nil {
		r.notesLocks = map[string]*sync.RWMutex{}
	}
	l := r.notesLocks[k]
	if l == nil {
		l = &sync.RWMutex{}
		r.notesLocks[k] = l
	}
	return l
}

// RemoveNotesMap drops a notes map held in the store: its rows go, and so does
// the in-memory copy. The rows go whether or not this process loaded the map
// (another replica may have served it). It refuses a resident map that is not
// store-backed, so it cannot delete a snapshot someone built. It reports
// whether the map was resident.
func (r *Registry) RemoveNotesMap(ctx context.Context, label string) (bool, error) {
	nl := r.notesLock(label)
	nl.Lock() // a reload that read the rows before this cannot register the map again
	defer nl.Unlock()
	sl := r.sweepLock(label) // nor can a sweep in flight flush them back
	sl.Lock()
	defer sl.Unlock()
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
	r.forgetSeen(label)
	if err := st.Delete(ctx, label); err != nil {
		return e != nil, err
	}
	return e != nil, nil
}

// forgetSeen drops the store version recorded for label, so a map that is gone
// leaves nothing behind in the poll's bookkeeping.
func (r *Registry) forgetSeen(label string) {
	r.seenMu.Lock()
	delete(r.notesSeen, label)
	r.seenMu.Unlock()
}

// ForgetMap drops a map from the registry without touching the store or any
// file: the next start loads it again if the store still holds it.
func (r *Registry) ForgetMap(label string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.entries, label)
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
// goes. A map that fails to load or to embed is logged and retried at the next
// call; the others still reload. A resident map is changed in place, only where
// notes differ, from the stored vectors. The read and the swap wait for
// Remember, Forget, a map removal and a sweep in flight, and each of those waits
// for them, so a reload never reverts a write of this process nor brings back a
// map or note it removed. The embed of notes stored without a vector happens
// after that, outside the map's notes lock (see reloadNotesMap).
func (r *Registry) ReloadStoredNotes(ctx context.Context) error {
	cur, ok, err := r.notesVersions(ctx)
	if !ok {
		return nil
	}
	if err != nil {
		return fmt.Errorf("notes store: versions: %w", err)
	}
	r.seenMu.Lock()
	seen := make(map[string]string, len(r.notesSeen))
	for l, v := range r.notesSeen {
		seen[l] = v
		if _, held := cur[l]; !held {
			cur[l] = "" // every note of it is gone: reload it as empty
		}
	}
	r.seenMu.Unlock()
	// Each moved map reloads on its own goroutine, under its own locks, so one map
	// stuck on the store or the embedder delays only its own reload.
	var wg sync.WaitGroup
	for label, ver := range cur {
		if seen[label] == ver {
			continue
		}
		wg.Add(1)
		go func(label, ver string) {
			defer wg.Done()
			if err := r.reloadNotesMap(ctx, label); errors.Is(err, errNotesNotLive) {
				return // not seen: registered once the tenant is live here
			} else if err != nil {
				r.logger.Warn().Err(err).Str("map", label).Msg("notes store: reload failed; retrying")
				return
			}
			r.seenMu.Lock()
			if r.notesSeen == nil {
				r.notesSeen = map[string]string{}
			}
			r.notesSeen[label] = ver
			r.seenMu.Unlock()
		}(label, ver)
	}
	wg.Wait()
	return nil
}

// reloadNotesMap makes the in-memory map label equal to the store's rows. The
// store read and the swap are one step under the map's notes lock: the cells store
// writes a map as a diff against the rows it last read, so rows read but not
// applied would make this pod's next write delete notes another replica wrote.
// The embed of notes that came without a vector runs after the locks are
// released, under the indexer's own lock.
func (r *Registry) reloadNotesMap(ctx context.Context, label string) error {
	ixr, err := r.swapStoredNotes(ctx, label)
	if err != nil || ixr == nil {
		return err
	}
	return ixr.embedPendingNotes(ctx)
}

// swapStoredNotes reads label's rows and applies them, under the map's notes
// lock and its sweep lock held exclusively. It returns the indexer whose new notes still need embedding.
func (r *Registry) swapStoredNotes(ctx context.Context, label string) (*Indexer, error) {
	nl := r.notesLock(label)
	nl.Lock()
	defer nl.Unlock()
	sl := r.sweepLock(label)
	sl.Lock()
	defer sl.Unlock()
	r.mu.RLock()
	st, live := r.notesStore, r.notesLive
	r.mu.RUnlock()
	e := r.entry(label)
	stored := false
	if e != nil {
		e.mu.RLock()
		stored = e.storeBacked
		e.mu.RUnlock()
	}
	if live != nil && !live(ctx, label) {
		// A deleted tenant's rows stay in the store until the next start, and a
		// write of another replica can put them back: apply them only for a
		// tenant this process knows, or a new tenant of the same key reads them.
		// A map held here for a tenant that is gone is dropped, as the memory
		// sync's reconcile does, and the store is left as it is.
		if e != nil && stored {
			r.mu.Lock()
			if r.entries[e.label] == e {
				delete(r.entries, e.label)
			}
			r.mu.Unlock()
			r.forgetSeen(label)
		}
		return nil, errNotesNotLive
	}
	d, err := st.Load(ctx, label)
	if err != nil {
		return nil, err
	}
	if d == nil {
		d = &NotesData{}
	}
	if !stored { // a map another replica created, or a file the store now overrides
		if len(d.Files) == 0 {
			return nil, nil
		}
		return nil, r.registerStoredNotes(ctx, label, d)
	}
	if _, err := r.loadEntry(ctx, e); err != nil {
		return nil, err
	}
	e.mu.RLock()
	ixr := e.ixr
	e.mu.RUnlock()
	if ixr == nil {
		return nil, nil
	}
	if err := ixr.applyNotes(*d); err != nil {
		return nil, err
	}
	return ixr, nil
}

// applyNotes makes the map's notes equal d, touching only the notes that
// differ, seeds the stored vectors first so nothing is embedded again, rebuilds
// both search indexes and publishes the change. A note with no stored vector is
// embedded later by embedPendingNotes, outside the notes locks.
func (ixr *Indexer) applyNotes(d NotesData) error {
	ixr.mu.Lock()
	defer ixr.mu.Unlock()
	if len(ixr.repos) != 1 {
		return fmt.Errorf("notes map has %d repos, want 1", len(ixr.repos))
	}
	rs := ixr.repos[0]
	var paths []string
	for rel, res := range d.Files {
		if cur, ok := rs.files[rel]; !ok || !reflect.DeepEqual(cur, res) {
			rs.files[rel] = res
			paths = append(paths, repoRelPath(rs.label, rel))
		}
	}
	for rel := range rs.files {
		if _, ok := d.Files[rel]; !ok {
			delete(rs.files, rel)
			paths = append(paths, repoRelPath(rs.label, rel))
		}
	}
	if len(paths) == 0 {
		return nil
	}
	ixr.ix.LoadCache(d.Cache)
	ixr.buildGraphLocked()
	// Both indexes follow the new graph now, from the stored vectors, whatever the
	// embedder does: a forgotten note stops matching and a new one matches by its
	// words at once, and by meaning as soon as it has a vector.
	ixr.embedPending = ixr.ix.Reindex() > 0
	hub.PublishChange(hub.ChangeEvent{Op: "update", Paths: paths})
	return nil
}

// embedPendingNotes embeds the notes applyNotes left without a vector, without
// holding the map's lock. On failure the map stays pending, so the next
// reload embeds it even though its rows no longer differ.
func (ixr *Indexer) embedPendingNotes(ctx context.Context) error {
	ixr.mu.Lock()
	pending := ixr.embedPending
	ixr.mu.Unlock()
	if !pending {
		return nil
	}
	// The embed runs without the map's lock: a hung embedder holds up neither a
	// write to this map nor a sweep waiting for it. The index takes its own lock
	// to read the graph and to store vectors, and the graph has its own.
	if err := ixr.ix.EmbedMissing(ctx); err != nil {
		return fmt.Errorf("re-embed: %w", err)
	}
	ixr.mu.Lock()
	defer ixr.mu.Unlock()
	ixr.embedPending = false
	ixr.lastBuilt = time.Now()
	return nil
}
