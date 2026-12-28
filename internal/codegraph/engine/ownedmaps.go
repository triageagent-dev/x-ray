package engine

// Maps that belong to one tenant (ADR-072): the documentation of a repository, a
// book, a project, added by a person to their own tenant while the server runs.
//
// Who may see a map is decided by its label alone, in one place (LabelTenant),
// because every surface already asks its question by label: a map of tenant T is
// "map.T/<name>", beside T's memory "mem.T". A node's qualified name takes its
// prefix from the label when the graph is built, so it follows by itself.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"runtime/debug"
	"sort"
	"strings"
	"time"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/embedder"
)

// OwnedMapPrefix starts the label of every map a tenant owns.
const OwnedMapPrefix = "map."

// OwnedMapLabel is the label of tenant's map name. A tenant key has no slash, so
// the first one ends it.
func OwnedMapLabel(tenant, name string) string { return OwnedMapPrefix + tenant + "/" + name }

// LabelTenant is the one rule of who owns a map: the tenant of a memory
// ("mem.T") or of an owned map ("map.T/name"), and false for a shared map. It
// ignores case, as a map lookup does, so no spelling of a private label reads as
// a shared one.
func LabelTenant(label string) (tenant string, owned bool) {
	l := strings.ToLower(strings.TrimSpace(label))
	if t, ok := strings.CutPrefix(l, TenantLabelPrefix); ok {
		return t, true
	}
	if rest, ok := strings.CutPrefix(l, OwnedMapPrefix); ok {
		if t, _, ok := strings.Cut(rest, "/"); ok {
			return t, true
		}
	}
	return "", false
}

var ownedNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)

// ValidMapName reports whether s can name a tenant's map.
func ValidMapName(s string) bool { return ownedNameRE.MatchString(s) }

// StoredMap is what a MapStore knows of a map without reading it.
type StoredMap struct {
	Label     string
	Bytes     int
	UpdatedAt time.Time
}

// MapStore keeps the maps tenants own, each as one snapshot. A NotesStore that
// is one too keeps them beside the tenants' memory.
type MapStore interface {
	Maps(ctx context.Context) ([]StoredMap, error)
	LoadMap(ctx context.Context, label string) ([]byte, error)
	// PutMap replaces the map in one step: a reader finds the old one or the
	// new one, also after a write that failed on the way.
	PutMap(ctx context.Context, label string, snapshot []byte) error
	DeleteMap(ctx context.Context, label string) error
	// MaxMapBytes is the largest snapshot it keeps.
	MaxMapBytes() int
}

// OwnedMap is one map of a tenant, for its owner.
type OwnedMap struct {
	Name      string    `json:"name"`
	Label     string    `json:"map"` // what the tools' map argument and the hits call it
	Nodes     int       `json:"nodes"`
	Edges     int       `json:"edges"`
	Bytes     int       `json:"bytes"`
	UpdatedAt time.Time `json:"updatedAt"`
	// Embedding is true while nodes wait for their vectors: search finds them
	// by their words only.
	Embedding bool `json:"embedding"`
	// Error says why a stored map is not served.
	Error string `json:"error,omitempty"`
}

var (
	// ErrNoMapStore is a server that keeps no maps for tenants.
	ErrNoMapStore = errors.New("this server keeps no maps for tenants")
	// ErrTooManyMaps is a tenant at its limit.
	ErrTooManyMaps = errors.New("too many maps")
	// ErrTenantGone is a tenant deleted while its map was on the way.
	ErrTenantGone = errors.New("no such tenant")
)

func (r *Registry) mapStore() MapStore {
	r.mu.RLock()
	defer r.mu.RUnlock()
	ms, _ := r.notesStore.(MapStore)
	return ms
}

// OwnedMapEntry returns the label of tenant's own map name when it is served, so
// a caller bound to the tenant can use the short name.
func (r *Registry) OwnedMapEntry(tenant, name string) (string, bool) {
	label := OwnedMapLabel(tenant, strings.ToLower(strings.TrimSpace(name)))
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.entries[label]
	return label, ok
}

// PutOwnedMap adds or replaces tenant's map name from an upload (EncodeMapUpload)
// and serves it at once, found by its words; EmbedOwnedMaps gives it vectors. A
// text the previous version held keeps its vector. alive is asked last, with
// deletions of a tenant held off: a map must not outlive its tenant.
func (r *Registry) PutOwnedMap(ctx context.Context, tenant, name string, upload io.Reader, lim MapLimits, alive func() bool) (*OwnedMap, error) {
	st := r.mapStore()
	if st == nil {
		return nil, ErrNoMapStore
	}
	if !ValidMapName(name) {
		return nil, fmt.Errorf("%q is not a map name: lowercase letters, digits, '.', '_' and '-', starting with a letter or digit", name)
	}
	if keys := r.snapshotKeys(); keys.Encrypts() && !keys.CanDecrypt() {
		return nil, fmt.Errorf("this server encrypts what it writes and has no key to read it back, so it cannot keep a map")
	}
	label := OwnedMapLabel(tenant, name)
	snap, err := decodeMapUpload(upload, lim)
	if err != nil {
		return nil, err
	}

	snap.Header.Summary = capSummary(name + ": " + strings.TrimSpace(snap.Header.Summary))
	m, e, err := r.storeOwned(ctx, st, tenant, label, snap, lim, alive)
	if err != nil {
		return nil, err
	}
	m.Name = name
	// The one text embedded in the request, once the map is accepted and kept.
	// Without it the map is found by its name only, until the background pass.
	if err := r.routeOwned(ctx, e); err != nil {
		r.logger.Warn().Err(err).Str("map", label).Msg("tenant map: its summary has no vector yet, so only a search that names the map finds it")
	}
	r.pokeOwned()
	return m, nil
}

// routeWait bounds the embedding of one summary: an upload holds one of a few
// slots meanwhile, and the background pass tries again.
const routeWait = 3 * time.Second

// routeOwned gives e the vector of its summary when it has none. With it a search
// that names no map reaches e before its nodes have their vectors. It is kept in
// memory only: in the stored header it marks a map whose nodes all have theirs.
func (r *Registry) routeOwned(ctx context.Context, e *projectEntry) error {
	e.mu.RLock()
	has := len(e.summaryVec) > 0
	e.mu.RUnlock()
	if has {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, routeWait)
	defer cancel()
	vec, err := r.embedder.EmbedQuery(ctx, e.summary)
	if err != nil {
		return err
	}
	e.mu.Lock()
	if len(e.summaryVec) == 0 {
		e.summaryVec = vec
	}
	e.mu.Unlock()
	return nil
}

// storeOwned checks snap against the tenant's limits, stores it as label and
// serves it.
func (r *Registry) storeOwned(ctx context.Context, st MapStore, tenant, label string, snap *Snapshot, lim MapLimits, alive func() bool) (*OwnedMap, *projectEntry, error) {
	r.ownedMu.Lock()
	defer r.ownedMu.Unlock()
	stored, err := st.Maps(ctx)
	if err != nil {
		return nil, nil, err
	}
	others, replaces := 0, false
	for _, m := range stored {
		if m.Label == label {
			replaces = true
		} else if t, _ := LabelTenant(m.Label); t == tenant && strings.HasPrefix(m.Label, OwnedMapPrefix) {
			others++
		}
	}
	if others >= lim.MaxMaps {
		return nil, nil, fmt.Errorf("%w: this tenant keeps at most %d", ErrTooManyMaps, lim.MaxMaps)
	}

	snap.Header.Label, snap.Header.Fingerprint, snap.Header.BuiltAt = label, r.fingerprint, time.Now()
	if replaces {
		// A vector that cannot be read back is only embedded again.
		if old, err := r.readOwned(ctx, st, label); err == nil && old.Header.Fingerprint == r.fingerprint {
			snap.Body.Cache = old.Body.Cache
		}
	}
	// Build it once before it is kept, so a map that cannot be served is refused
	// here and not on every search.
	pending, err := r.prepareOwned(ctx, snap)
	if err != nil {
		return nil, nil, fmt.Errorf("the map cannot be served: %w", err)
	}
	b, err := r.encodeOwned(snap)
	if err != nil {
		return nil, nil, err
	}
	// Vectors do not compress: count those still to come, or a map that fits now
	// would be too large to store when it has them.
	if full, most := len(b)+pending*(4*r.fingerprint.Dims+16), st.MaxMapBytes(); full > most {
		return nil, nil, fmt.Errorf("%w: with its vectors it takes about %d MiB, this server keeps at most %d MiB a map", ErrMapTooLarge, full>>20+1, most>>20)
	}
	if !alive() {
		return nil, nil, ErrTenantGone
	}
	if err := st.PutMap(ctx, label, b); err != nil {
		return nil, nil, fmt.Errorf("store the map: %w", err)
	}
	// The same summary has the same vector: a new version stays reachable while the
	// embedder is down.
	var route []float32
	r.mu.RLock()
	old := r.entries[label]
	r.mu.RUnlock()
	if old != nil {
		old.mu.RLock()
		if old.summary == snap.Header.Summary {
			route = old.summaryVec
		}
		old.mu.RUnlock()
	}
	e := r.registerOwned(snap.Header, b, route)
	r.logger.Info().Str("map", label).Int("nodes", snap.Header.Nodes).Int("toEmbed", pending).Msg("tenant map stored")
	return &OwnedMap{Label: label, Nodes: snap.Header.Nodes, Edges: snap.Header.Edges, Bytes: len(b), UpdatedAt: snap.Header.BuiltAt.UTC(), Embedding: true}, e, nil
}

// prepareOwned builds the graph of snap, sets the header's counts, keeps of the
// cache what the graph uses, and returns how many texts have no vector.
func (r *Registry) prepareOwned(ctx context.Context, snap *Snapshot) (pending int, err error) {
	defer func() {
		if p := recover(); p != nil {
			r.logger.Error().Str("map", snap.Header.Label).Interface("panic", p).Bytes("stack", debug.Stack()).Msg("tenant map: building the graph failed")
			err = fmt.Errorf("its graph cannot be built")
		}
	}()
	ixr, err := newIndexerFromSnapshot(ctx, snap, r.embedder, r.logger, false)
	if err != nil {
		return 0, err
	}
	st := ixr.Graph().Stats()
	snap.Header.Nodes, snap.Header.Edges = st.Nodes, st.Edges
	ixr.Index().PruneCache()
	snap.Body.Cache = ixr.Index().CacheSnapshot()
	return len(ixr.Index().Unembedded()), nil
}

// encodeOwned encrypts with -snapshot-recipient when the server has one.
func (r *Registry) encodeOwned(s *Snapshot) ([]byte, error) {
	var buf bytes.Buffer
	if err := encodeSnapshot(&buf, s, r.snapshotKeys().WriteRecipient(false)); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (r *Registry) readOwned(ctx context.Context, st MapStore, label string) (*Snapshot, error) {
	b, err := st.LoadMap(ctx, label)
	if err != nil {
		return nil, err
	}
	return ReadSnapshotFromWith(bytes.NewReader(b), r.snapshotKeys())
}

// registerOwned serves the stored snapshot b. A header with no summary vector is
// that of a map whose nodes wait for theirs; route is then what a search with no
// map named finds it by, nil for nothing yet.
func (r *Registry) registerOwned(h SnapshotHeader, b []byte, route []float32) *projectEntry {
	unembedded := len(h.SummaryVec) == 0
	if !unembedded {
		route = h.SummaryVec
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	e := &projectEntry{
		label: h.Label, snapshotBytes: b, summary: h.Summary, summarySource: h.SummarySource, summaryVec: route,
		nodes: h.Nodes, edges: h.Edges, encrypted: IsEncryptedSnapshotBytes(b),
		owned: true, unembedded: unembedded,
	}
	r.entries[h.Label] = e
	return e
}

// LoadOwnedMaps serves every map the store holds. A map it cannot read is
// logged and stays stored. The maps of a tenant that is gone are for the caller
// to remove, as its memory is.
func (r *Registry) LoadOwnedMaps(ctx context.Context) error {
	st := r.mapStore()
	if st == nil {
		return nil
	}
	r.ownedMu.Lock()
	defer r.ownedMu.Unlock()
	if sw, ok := st.(interface{ SweepMaps(context.Context) error }); ok {
		if err := sw.SweepMaps(ctx); err != nil {
			r.logger.Warn().Err(err).Msg("tenant maps: leftovers of an unfinished write not removed")
		}
	}
	maps, err := st.Maps(ctx)
	if err != nil {
		return fmt.Errorf("tenant maps: %w", err)
	}
	for _, m := range maps {
		if err := r.loadOwned(ctx, st, m.Label); err != nil {
			r.logger.Error().Err(err).Str("map", m.Label).Msg("tenant map not served")
		}
	}
	return nil
}

func (r *Registry) loadOwned(ctx context.Context, st MapStore, label string) error {
	b, err := st.LoadMap(ctx, label)
	if err != nil {
		return err
	}
	h, err := ReadSnapshotHeaderFromWith(bytes.NewReader(b), r.snapshotKeys())
	if err != nil {
		return err
	}
	if h.Label != label {
		return fmt.Errorf("it holds the map %q", h.Label)
	}
	if h.Fingerprint != r.fingerprint {
		// The server embeds with another model now: the vectors go, the map stays
		// and is embedded again.
		snap, err := ReadSnapshotFromWith(bytes.NewReader(b), r.snapshotKeys())
		if err != nil {
			return err
		}
		snap.Header.Fingerprint, snap.Header.SummaryVec, snap.Body.Cache = r.fingerprint, nil, nil
		if b, err = r.encodeOwned(snap); err != nil {
			return err
		}
		h = &snap.Header
	}
	r.registerOwned(*h, b, nil)
	return nil
}

// OwnedMaps lists tenant's maps, by name.
func (r *Registry) OwnedMaps(ctx context.Context, tenant string) ([]OwnedMap, error) {
	st := r.mapStore()
	if st == nil {
		return nil, ErrNoMapStore
	}
	stored, err := st.Maps(ctx)
	if err != nil {
		return nil, err
	}
	out := []OwnedMap{}
	for _, m := range stored {
		name, ok := strings.CutPrefix(m.Label, OwnedMapLabel(tenant, ""))
		if !ok {
			continue
		}
		o := OwnedMap{Name: name, Label: m.Label, Bytes: m.Bytes, UpdatedAt: m.UpdatedAt.UTC()}
		r.mu.RLock()
		e := r.entries[m.Label]
		r.mu.RUnlock()
		if e == nil {
			o.Error = "stored, but this server cannot read it; add it again"
		} else {
			e.mu.RLock()
			o.Nodes, o.Edges, o.Embedding = e.nodes, e.edges, e.unembedded
			e.mu.RUnlock()
		}
		out = append(out, o)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// RemoveOwnedMap deletes tenant's map name and reports whether there was one.
func (r *Registry) RemoveOwnedMap(ctx context.Context, tenant, name string) (bool, error) {
	return r.removeOwned(ctx, func(label string) bool { return label == OwnedMapLabel(tenant, name) })
}

// RemoveTenantMaps deletes everything the server keeps for tenant: its memory
// and the maps it owns.
func (r *Registry) RemoveTenantMaps(ctx context.Context, tenant string) error {
	if _, err := r.RemoveNotesMap(ctx, TenantMapLabel(tenant)); err != nil {
		return err
	}
	_, err := r.removeOwned(ctx, func(label string) bool { return strings.HasPrefix(label, OwnedMapLabel(tenant, "")) })
	return err
}

func (r *Registry) removeOwned(ctx context.Context, match func(label string) bool) (bool, error) {
	st := r.mapStore()
	if st == nil {
		return false, nil
	}
	r.ownedMu.Lock()
	defer r.ownedMu.Unlock()
	stored, err := st.Maps(ctx)
	if err != nil {
		return false, err
	}
	found := false
	for _, m := range stored {
		if !match(m.Label) {
			continue
		}
		if err := st.DeleteMap(ctx, m.Label); err != nil {
			return found, err
		}
		found = true
	}
	// Also one the store lost: what is served must not outlive the deletion.
	r.mu.Lock()
	for label, e := range r.entries {
		if e.owned && match(label) {
			delete(r.entries, label)
			found = true
		}
	}
	r.mu.Unlock()
	return found, nil
}

// pokeOwned wakes the embedder of owned maps.
func (r *Registry) pokeOwned() {
	select {
	case r.ownedWake <- struct{}{}:
	default:
	}
}

// StartOwnedMapEmbedder runs EmbedOwnedMaps after every upload and every
// interval until ctx is done. It is apart from the notes' embedder, so a large
// map holds up nobody's memory.
func (r *Registry) StartOwnedMapEmbedder(ctx context.Context, interval time.Duration) {
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			r.EmbedOwnedMaps(ctx)
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			case <-r.ownedWake:
			}
		}
	}()
}

// ownedBatch is how many texts of one map are embedded before the next map has
// its turn, so one tenant's book does not hold up another's.
const ownedBatch = 256

// EmbedOwnedMaps gives every owned map the vectors it lacks and stores each once
// it is complete. The maps take turns.
func (r *Registry) EmbedOwnedMaps(ctx context.Context) {
	ctx = embedder.Background(ctx)
	r.mu.RLock()
	var todo []*projectEntry
	for _, e := range r.entries {
		if e.owned {
			todo = append(todo, e)
		}
	}
	r.mu.RUnlock()
	sort.Slice(todo, func(i, j int) bool { return todo[i].nodes < todo[j].nodes })
	// The summaries first, so after a restart every map is reached again before
	// the long work starts. One failure means the embedder is down for all.
	for _, e := range todo {
		if err := r.routeOwned(ctx, e); err != nil {
			r.logger.Warn().Err(err).Str("map", e.label).Msg("tenant map: its summary has no vector yet; tried again later")
			break
		}
	}
	for len(todo) > 0 && ctx.Err() == nil {
		next := todo[:0]
		for _, e := range todo {
			if r.embedOwned(ctx, e) {
				next = append(next, e)
			}
		}
		todo = next
	}
}

// embedOwned embeds one batch of e and reports whether it has another to do now.
func (r *Registry) embedOwned(ctx context.Context, e *projectEntry) (more bool) {
	defer func() {
		if p := recover(); p != nil { // one map must not end the server
			r.logger.Error().Str("map", e.label).Interface("panic", p).Bytes("stack", debug.Stack()).Msg("tenant map: embedding failed")
			more = false
		}
	}()
	e.mu.RLock()
	unembedded := e.unembedded
	e.mu.RUnlock()
	r.mu.RLock()
	current := r.entries[e.label] == e // false once replaced or deleted
	r.mu.RUnlock()
	if !unembedded || !current || ctx.Err() != nil {
		return false
	}
	res, err := r.loadEntry(ctx, e)
	if err != nil {
		r.logger.Warn().Err(err).Str("map", e.label).Msg("tenant map not loaded for embedding")
		return false
	}
	ix := res.Index
	texts := ix.Unembedded()
	if len(texts) > 0 {
		vecs, err := embedEach(ctx, r.embedder, texts[:min(len(texts), ownedBatch)])
		set := ix.SetVectors(vecs)
		if err != nil || set == 0 {
			r.logger.Warn().Err(err).Str("map", e.label).Int("left", len(texts)-set).Msg("tenant map: some nodes have no vector yet; tried again later")
			return false
		}
		if len(texts) > ownedBatch {
			return true
		}
	}
	left := len(ix.Unembedded())
	if err := r.finishOwned(ctx, e, ix.CacheSnapshot(), left); err != nil {
		r.logger.Warn().Err(err).Str("map", e.label).Msg("tenant map: vectors not stored; tried again later")
	}
	return false
}

// finishOwned stores e with the vectors it has now. With none left to make, the
// header gets its summary vector, which marks the map complete.
func (r *Registry) finishOwned(ctx context.Context, e *projectEntry, cache map[string][]float32, left int) error {
	st := r.mapStore()
	if st == nil {
		return ErrNoMapStore
	}
	if err := r.routeOwned(ctx, e); err != nil {
		return fmt.Errorf("embed the summary: %w", err)
	}
	e.mu.RLock()
	route := e.summaryVec
	e.mu.RUnlock()
	r.ownedMu.Lock()
	defer r.ownedMu.Unlock()
	r.mu.RLock()
	current := r.entries[e.label] == e
	r.mu.RUnlock()
	if !current {
		return nil // replaced or deleted meanwhile: this version is nobody's
	}
	snap, err := ReadSnapshotFromWith(bytes.NewReader(e.snapshotBytes), r.snapshotKeys())
	if err != nil {
		return err
	}
	snap.Body.Cache = cache
	if left == 0 {
		snap.Header.SummaryVec = route
	}
	b, err := r.encodeOwned(snap)
	if err != nil {
		return err
	}
	if err := st.PutMap(ctx, e.label, b); err != nil {
		return err
	}
	e.mu.Lock()
	e.snapshotBytes, e.unembedded = b, left > 0
	e.mu.Unlock()
	r.logger.Info().Str("map", e.label).Int("vectors", len(cache)).Int("left", left).Msg("tenant map embedded")
	return nil
}
