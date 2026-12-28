// Package tenantmaps serves the maps of tenants whose files lie in a registry
// (ADR-074). A map is a reference by digest in the store; the tenant's record says
// which repositories it may come from. The two are never written together and a pull
// takes long, so what may be served is asked again after every step that took time:
// docs/tla/TenantMaps.tla has the rules, by the names Recheck, DropOnChange and Life.
package tenantmaps

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"sync"
	"time"

	"filippo.io/age"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/rs/zerolog"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/mapregistry"
)

// Ref is one map of a tenant.
type Ref struct {
	Tenant string    `json:"tenant"`
	Name   string    `json:"name"`
	Ref    string    `json:"ref"`  // registry/repository@sha256:...
	Life   string    `json:"life"` // access.Tenant.LifeID of the tenant it was given to
	At     time.Time `json:"at"`

	Version string `json:"-"` // of the stored record; empty for one that is not stored yet
}

// same reports whether two references are the same version of the same map.
func (r Ref) same(o Ref) bool { return r.Ref == o.Ref && r.Life == o.Life && r.At.Equal(o.At) }

// Store keeps the references.
type Store interface {
	MapRefs(ctx context.Context) ([]Ref, error)
	// PutMapRef writes r on the version it carries, or as a new record when it has none,
	// and returns it with its new version. ErrChanged: somebody else wrote it.
	PutMapRef(ctx context.Context, r Ref) (Ref, error)
	// DeleteMapRef deletes the record, only at r.Version when that is set.
	DeleteMapRef(ctx context.Context, r Ref) (bool, error)
}

// Uploads are the maps that versions 2.23 and 2.24 stored whole. They are listed and
// can be deleted, and are not served any more.
type Uploads interface {
	Maps(ctx context.Context) ([]engine.StoredMap, error)
	DeleteMap(ctx context.Context, label string) error
}

// Fetcher pulls a file from a registry (mapregistry.Client).
type Fetcher interface {
	Fetch(ctx context.Context, credential string, ref name.Digest, maxBytes int64) ([]byte, error)
}

var (
	// ErrChanged is a map that somebody else changed at the same time.
	ErrChanged = errors.New("the map was changed by somebody else at the same time; look at the list and try again")
	// ErrNotAllowed is a reference outside the tenant's sources, or one that only an admin may add.
	ErrNotAllowed = errors.New("not allowed")
	// ErrNoVectors is a map that nobody has embedded.
	ErrNoVectors = errors.New("the map has no vectors, and this server embeds no maps: push it without -no-embed")
	// ErrGone is a tenant that was deleted, or lost the source, while its map was checked.
	ErrGone = errors.New("the tenant or its map source is gone")
	// ErrStore is a store that did not answer. What it said is for the server's log.
	ErrStore = errors.New("the maps cannot be read or written now; try again")
)

const (
	pullsAtOnce = 2 // of one replica
	firstRetry  = 5 * time.Second
	lastRetry   = 5 * time.Minute
)

// Config is what a Manager works with.
type Config struct {
	Registry    *engine.Registry
	Tenants     *access.Service
	Store       Store
	Uploads     Uploads // may be nil
	Fetch       Fetcher
	Key         func(tenant string) (*age.X25519Identity, error) // nil identity: the tenant has none
	Limits      engine.MapLimits
	Fingerprint engine.EmbedFingerprint
	Changed     func(tenant string) // the tenant's maps changed; may be nil
	Logger      zerolog.Logger
}

// Manager serves what the store names and the tenants' records allow.
type Manager struct {
	Config

	slots chan struct{}
	wake  chan struct{}

	mu     sync.Mutex
	gen    int               // counts the changes made here, so that a list read before one is not believed
	refs   map[string]Ref    // label -> the reference as last seen
	served map[string]served // label -> what the registry serves
	failed map[string]failure
	busy   map[string]bool // tenants with a map being pulled
}

type served struct {
	ref          Ref
	encrypted    bool
	otherModel   bool
	nodes, edges int
	bytes        int
}

type failure struct {
	ref   Ref
	err   error
	tries int
	next  time.Time
}

// New returns a manager that serves nothing yet.
func New(c Config) *Manager {
	return &Manager{Config: c, slots: make(chan struct{}, pullsAtOnce), wake: make(chan struct{}, 1),
		refs: map[string]Ref{}, served: map[string]served{}, failed: map[string]failure{}, busy: map[string]bool{}}
}

// source returns the most specific source of t that ref lies in.
func source(t access.Tenant, ref name.Digest) (access.MapSource, bool) {
	best, found, length := access.MapSource{}, false, -1
	for _, s := range t.MapSources {
		repo, err := mapregistry.ParseRepository(s.Repository)
		if err != nil || !mapregistry.Within(repo, ref) {
			continue
		}
		if n := len(repo.RepositoryStr()); n > length {
			best, found, length = s, true, n
		}
	}
	return best, found
}

// allowed asks the tenant's record as it is now whether r may be served, and from
// which source it comes.
func (m *Manager) allowed(r Ref) (access.MapSource, name.Digest, bool) {
	t, ok := m.Tenants.Tenant(context.Background(), r.Tenant)
	if !ok || t.LifeID() != r.Life {
		return access.MapSource{}, name.Digest{}, false
	}
	d, err := mapregistry.ParseReference(r.Ref)
	if err != nil {
		return access.MapSource{}, name.Digest{}, false
	}
	s, ok := source(t, d)
	return s, d, ok
}

// Recheck drops at once every served map that is no longer allowed. It reads no
// store, so call it on every change of a tenant's record.
func (m *Manager) Recheck() {
	m.mu.Lock()
	var dropped []string
	for label, s := range m.served {
		src, _, ok := m.allowed(s.ref)
		if _, known := m.refs[label]; known && ok && (s.encrypted || !src.Encrypted) {
			continue
		}
		m.Registry.DropMap(s.ref.Tenant, s.ref.Name)
		delete(m.served, label)
		dropped = append(dropped, s.ref.Tenant)
		m.Logger.Info().Str("map", label).Msg("tenant map no longer served")
	}
	m.mu.Unlock()
	for _, t := range dropped {
		m.changed(t)
	}
	m.poke()
}

func (m *Manager) changed(tenant string) {
	if m.Changed != nil {
		m.Changed(tenant)
	}
}

func (m *Manager) poke() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

// Run follows the store until ctx is done.
func (m *Manager) Run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if err := m.Sync(ctx); err != nil && ctx.Err() == nil {
			m.Logger.Warn().Err(err).Msg("tenant maps: the references cannot be read; what is served stays")
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-m.wake:
		}
	}
}

// Sync reads the references, drops what is gone and starts pulling what is missing.
func (m *Manager) Sync(ctx context.Context) error {
	for {
		m.mu.Lock()
		gen := m.gen
		m.mu.Unlock()
		list, err := m.Store.MapRefs(ctx)
		if err != nil {
			return err
		}
		m.mu.Lock()
		if gen != m.gen {
			m.mu.Unlock()
			continue // a change made here is newer than the list
		}
		refs := make(map[string]Ref, len(list))
		for _, r := range list {
			refs[engine.OwnedMapLabel(r.Tenant, r.Name)] = r
		}
		m.refs = refs
		m.mu.Unlock()
		break
	}
	m.drop()
	m.pull(ctx)
	return nil
}

// drop is Recheck without waking Run.
func (m *Manager) drop() {
	m.Recheck()
	select {
	case <-m.wake:
	default:
	}
}

// pull starts one pull for each tenant that lacks a map.
func (m *Manager) pull(ctx context.Context) {
	m.mu.Lock()
	defer m.mu.Unlock()
	labels := make([]string, 0, len(m.refs))
	for l := range m.refs {
		labels = append(labels, l)
	}
	sort.Strings(labels)
	for _, label := range labels {
		r := m.refs[label]
		if s, ok := m.served[label]; ok && s.ref.same(r) {
			continue
		}
		if f, ok := m.failed[label]; ok {
			if !f.ref.same(r) {
				delete(m.failed, label)
			} else if time.Now().Before(f.next) {
				continue
			}
		}
		if _, _, ok := m.allowed(r); !ok || m.busy[r.Tenant] {
			continue
		}
		m.busy[r.Tenant] = true
		go func() {
			defer func() {
				m.mu.Lock()
				delete(m.busy, r.Tenant)
				m.mu.Unlock()
				m.poke() // the tenant's next map
			}()
			m.load(ctx, label, r)
		}()
	}
	for label := range m.failed {
		if _, ok := m.refs[label]; !ok {
			delete(m.failed, label)
		}
	}
}

// load pulls r and serves it, unless it is no longer what should be served.
func (m *Manager) load(ctx context.Context, label string, r Ref) {
	src, d, ok := m.allowed(r)
	if !ok {
		return
	}
	ready, s, err := m.read(ctx, r, src, d, true)
	if ctx.Err() != nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		if cur, ok := m.refs[label]; !ok || !cur.same(r) {
			return // of a version that nobody waits for any more
		}
		f := m.failed[label]
		if !f.ref.same(r) {
			f = failure{}
		}
		f.ref, f.err, f.tries = r, err, f.tries+1
		wait := lastRetry
		if f.tries < 7 {
			wait = min(lastRetry, firstRetry<<(f.tries-1))
		}
		f.next = time.Now().Add(wait)
		m.failed[label] = f
		m.Logger.Warn().Err(mapregistry.Detail(err)).Str("map", label).Str("ref", r.Ref).Dur("retry", wait).Msg("tenant map not loaded")
		return
	}
	m.serve(label, r, ready, s)
}

// serve puts a pulled map in place if it still is the one to serve. The caller holds m.mu.
func (m *Manager) serve(label string, r Ref, ready *engine.ReadyMap, s served) bool {
	cur, known := m.refs[label]
	src, _, ok := m.allowed(r)
	if !known || !cur.same(r) || !ok || (src.Encrypted && !s.encrypted) {
		return false
	}
	m.Registry.ServeMap(ready)
	m.served[label] = s
	delete(m.failed, label)
	go m.changed(r.Tenant)
	m.Logger.Info().Str("map", label).Str("ref", r.Ref).Int("nodes", s.nodes).Bool("rebuild", s.otherModel).Msg("tenant map served")
	return true
}

// read pulls and checks a file and builds its map. otherModel takes one embedded for
// another model, to be found by its words.
func (m *Manager) read(ctx context.Context, r Ref, src access.MapSource, d name.Digest, otherModel bool) (*engine.ReadyMap, served, error) {
	select {
	case m.slots <- struct{}{}:
		defer func() { <-m.slots }()
	case <-ctx.Done():
		return nil, served{}, ctx.Err()
	}
	b, err := m.Fetch.Fetch(ctx, src.Credential, d, m.Limits.ArtifactBytes(m.Fingerprint.Dims))
	if err != nil {
		return nil, served{}, err
	}
	s := served{ref: r, encrypted: engine.IsEncryptedSnapshotBytes(b), bytes: len(b)}
	var id *age.X25519Identity
	if s.encrypted {
		if id, err = m.key(r.Tenant); err != nil {
			return nil, s, err
		}
	}
	snap, err := engine.DecodeMapArtifact(bytes.NewReader(b), m.Limits, m.Fingerprint,
		engine.MapArtifactOptions{Identity: id, MustEncrypt: src.Encrypted, OtherModel: otherModel})
	if err != nil {
		return nil, s, err
	}
	s.otherModel = snap.Header.NoEmbed
	ready, err := m.Registry.PrepareMap(ctx, r.Tenant, r.Name, snap)
	if err != nil {
		return nil, s, err
	}
	s.nodes, s.edges = ready.Nodes(), ready.Edges()
	return ready, s, nil
}

func (m *Manager) key(tenant string) (*age.X25519Identity, error) {
	if m.Key == nil {
		return nil, nil
	}
	id, err := m.Key(tenant)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		m.Logger.Error().Err(err).Str("tenant", tenant).Msg("tenant maps: the tenant's key cannot be read")
		return nil, errors.New("the tenant's key cannot be read on this server")
	}
	return id, nil
}

// PublicKey is what a map for tenant is encrypted with, "" when it has no key.
func (m *Manager) PublicKey(tenant string) string {
	id, err := m.key(tenant)
	if err != nil || id == nil {
		return ""
	}
	return id.Recipient().String()
}

// Put checks the file ref names, stores the reference as t's map and serves it. An
// error leaves the map as it was. admin may use every source of the tenant.
func (m *Manager) Put(ctx context.Context, t access.Tenant, mapName, ref string, admin bool) (*Info, error) {
	if !engine.ValidMapName(mapName) {
		return nil, fmt.Errorf("%.80q is not a map name: lowercase letters, digits, '.', '_' and '-', starting with a letter or digit", mapName)
	}
	d, err := mapregistry.ParseReference(ref)
	if err != nil {
		return nil, err
	}
	src, ok := source(t, d)
	if !ok {
		return nil, fmt.Errorf("%w: %s is in no map source of this tenant; an admin sets them with tenant_set_map_sources", ErrNotAllowed, d.Context())
	}
	if !admin && !src.TenantAdds {
		return nil, fmt.Errorf("%w: only an admin adds maps from %s", ErrNotAllowed, src.Repository)
	}
	list, err := m.Store.MapRefs(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStore, err)
	}
	next, others := Ref{Tenant: t.Key, Name: mapName, Ref: d.String(), Life: t.LifeID(), At: time.Now().UTC()}, 0
	for _, r := range list {
		switch {
		case r.Tenant != t.Key:
		case r.Name == mapName:
			if !admin && adminsOnly(t, r) {
				return nil, fmt.Errorf("%w: only an admin changes this map", ErrNotAllowed)
			}
			next.Version = r.Version
		case r.Life == next.Life:
			others++
		}
	}
	if others >= m.Limits.MaxMaps {
		return nil, fmt.Errorf("%w: this tenant keeps at most %d", engine.ErrTooManyMaps, m.Limits.MaxMaps)
	}
	ready, s, err := m.read(ctx, next, src, d, false)
	if err != nil {
		m.Logger.Warn().Err(mapregistry.Detail(err)).Str("tenant", t.Key).Str("ref", next.Ref).Msg("tenant map refused")
		return nil, err
	}
	if s.otherModel { // no vectors at all: another model is an error above
		return nil, ErrNoVectors
	}
	if now, _, ok := m.allowed(next); !ok || (!admin && !now.TenantAdds) {
		return nil, ErrGone
	} else if now.Encrypted && !s.encrypted {
		return nil, fmt.Errorf("%w: only encrypted maps are taken from %s now", ErrNotAllowed, now.Repository)
	}
	if next, err = m.Store.PutMapRef(ctx, next); errors.Is(err, ErrChanged) {
		return nil, err
	} else if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStore, err)
	}
	s.ref = next
	label := engine.OwnedMapLabel(t.Key, mapName)
	m.mu.Lock()
	m.gen++
	m.refs[label] = next
	ok = m.serve(label, next, ready, s)
	m.mu.Unlock()
	if !ok {
		return nil, ErrGone // its reference is refused by every replica, and swept
	}
	if m.Uploads != nil {
		if err := m.Uploads.DeleteMap(ctx, label); err != nil {
			m.Logger.Warn().Err(err).Str("map", label).Msg("tenant maps: the upload this reference replaces was not removed")
		}
	}
	i := s.info()
	return &i, nil
}

// adminsOnly reports whether r is a map of t from a source its agents may not use. What
// an earlier tenant of the key left is nobody's.
func adminsOnly(t access.Tenant, r Ref) bool {
	if r.Life != t.LifeID() {
		return false
	}
	d, err := mapregistry.ParseReference(r.Ref)
	if err != nil {
		return false
	}
	s, ok := source(t, d)
	return ok && !s.TenantAdds
}

// Delete removes t's map, the reference or an old upload, and reports whether there
// was one. An agent that is no admin removes only what it could have added.
func (m *Manager) Delete(ctx context.Context, t access.Tenant, mapName string, admin bool) (bool, error) {
	label, del, known := engine.OwnedMapLabel(t.Key, mapName), Ref{Tenant: t.Key, Name: mapName}, admin
	if !admin {
		list, err := m.Store.MapRefs(ctx)
		if err != nil {
			return false, fmt.Errorf("%w: %w", ErrStore, err)
		}
		for _, r := range list {
			if r.Tenant != t.Key || r.Name != mapName {
				continue
			}
			if adminsOnly(t, r) {
				return false, fmt.Errorf("%w: only an admin removes this map", ErrNotAllowed)
			}
			del.Version, known = r.Version, true // this one, and not one an admin puts there now
		}
	}
	found := false
	if known {
		var err error
		if found, err = m.Store.DeleteMapRef(ctx, del); errors.Is(err, ErrChanged) {
			return false, err
		} else if err != nil {
			return found, fmt.Errorf("%w: %w", ErrStore, err)
		}
		m.forget(func(l string) bool { return l == label })
	}
	old, err := m.deleteUploads(ctx, func(l string) bool { return l == label })
	if err != nil {
		return found, fmt.Errorf("%w: %w", ErrStore, err)
	}
	return found || old, nil
}

// DeleteTenant removes every map of tenant.
func (m *Manager) DeleteTenant(ctx context.Context, tenant string) error {
	list, err := m.Store.MapRefs(ctx)
	if err != nil {
		return err
	}
	for _, r := range list {
		if r.Tenant != tenant {
			continue
		}
		// At its version: one written since may be the next tenant's, and one of this
		// tenant that lands late is served to nobody (Life) and swept.
		if _, err := m.Store.DeleteMapRef(ctx, r); err != nil && !errors.Is(err, ErrChanged) {
			return err
		}
	}
	mine := func(l string) bool { return strings.HasPrefix(l, engine.OwnedMapLabel(tenant, "")) }
	m.forget(mine)
	_, err = m.deleteUploads(ctx, mine)
	return err
}

func (m *Manager) forget(match func(label string) bool) {
	m.mu.Lock()
	m.gen++
	for l := range m.refs {
		if match(l) {
			delete(m.refs, l)
		}
	}
	m.mu.Unlock()
	m.Recheck()
}

func (m *Manager) deleteUploads(ctx context.Context, match func(label string) bool) (bool, error) {
	if m.Uploads == nil {
		return false, nil
	}
	ups, err := m.Uploads.Maps(ctx)
	if err != nil {
		return false, err
	}
	found := false
	for _, u := range ups {
		if match(u.Label) {
			if err := m.Uploads.DeleteMap(ctx, u.Label); err != nil {
				return found, err
			}
			found = true
		}
	}
	return found, nil
}

// Sweep removes what a deleted tenant left, also when another one has its key now. The
// references are read before the tenants: a tenant is stored before its first map, so
// one that is missing then is gone.
func (m *Manager) Sweep(ctx context.Context) error {
	list, err := m.Store.MapRefs(ctx)
	if err != nil {
		return err
	}
	var ups []engine.StoredMap
	if m.Uploads != nil {
		if ups, err = m.Uploads.Maps(ctx); err != nil {
			return err
		}
	}
	if err := m.Tenants.Load(ctx); err != nil {
		return err
	}
	for _, r := range list {
		if t, ok := m.Tenants.Tenant(ctx, r.Tenant); ok && t.LifeID() == r.Life {
			continue
		}
		if _, err := m.Store.DeleteMapRef(ctx, r); err != nil && !errors.Is(err, ErrChanged) {
			return err
		}
		m.Logger.Info().Str("tenant", r.Tenant).Str("name", r.Name).Msg("tenant maps: a deleted tenant's reference removed")
	}
	for _, u := range ups {
		t, _ := engine.LabelTenant(u.Label)
		if _, ok := m.Tenants.Tenant(ctx, t); ok {
			m.Logger.Warn().Str("map", u.Label).Msg("tenant maps: uploaded with 2.23 or 2.24 and not served any more; push it to a registry (xray graph push -to)")
			continue
		}
		if err := m.Uploads.DeleteMap(ctx, u.Label); err != nil {
			return err
		}
	}
	return nil
}

// Info is a map as its tenant sees it.
type Info struct {
	Name      string    `json:"name"`
	Label     string    `json:"map"`
	Ref       string    `json:"ref,omitempty"`
	Nodes     int       `json:"nodes"`
	Edges     int       `json:"edges"`
	Bytes     int       `json:"bytes"`
	UpdatedAt time.Time `json:"updatedAt"`
	Encrypted bool      `json:"encrypted,omitempty"`
	Loading   bool      `json:"loading,omitempty"`  // not served by this replica yet
	Rebuild   bool      `json:"rebuild,omitempty"`  // embedded for another model: found by its words only
	Uploaded  bool      `json:"uploaded,omitempty"` // of 2.23 or 2.24, not served any more
	Error     string    `json:"error,omitempty"`    // why it is not served
}

func (s served) info() Info {
	return Info{Name: s.ref.Name, Label: engine.OwnedMapLabel(s.ref.Tenant, s.ref.Name), Ref: s.ref.Ref, Nodes: s.nodes, Edges: s.edges,
		Bytes: s.bytes, UpdatedAt: s.ref.At, Encrypted: s.encrypted, Rebuild: s.otherModel}
}

// List returns t's maps, by name.
func (m *Manager) List(ctx context.Context, t access.Tenant) ([]Info, error) {
	list, err := m.Store.MapRefs(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStore, err)
	}
	out, have := []Info{}, map[string]bool{}
	for _, r := range list {
		if r.Tenant != t.Key || r.Life != t.LifeID() {
			continue
		}
		label := engine.OwnedMapLabel(r.Tenant, r.Name)
		have[label] = true
		out = append(out, m.describe(label, r))
	}
	if m.Uploads != nil {
		ups, err := m.Uploads.Maps(ctx)
		if err != nil {
			return nil, err
		}
		for _, u := range ups {
			if n, ok := strings.CutPrefix(u.Label, engine.OwnedMapLabel(t.Key, "")); ok && !have[u.Label] {
				out = append(out, Info{Name: n, Label: u.Label, Bytes: u.Bytes, UpdatedAt: u.UpdatedAt.UTC(), Uploaded: true, Error: "uploads are not served any more; push it to a registry"})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (m *Manager) describe(label string, r Ref) Info {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.served[label]; ok && s.ref.same(r) {
		return s.info()
	}
	i := served{ref: r}.info()
	if _, _, ok := m.allowed(r); !ok {
		i.Error = "its repository is no longer a map source of this tenant"
	} else if f, ok := m.failed[label]; ok && f.ref.same(r) {
		i.Error = f.err.Error()
	} else {
		i.Loading = true
	}
	return i
}

// Missing says why tenant's map mapName is not served, "" when there is no such map or
// it is served.
func (m *Manager) Missing(tenant, mapName string) string {
	label := engine.OwnedMapLabel(tenant, strings.ToLower(strings.TrimSpace(mapName)))
	m.mu.Lock()
	r, known := m.refs[label]
	_, ok := m.served[label]
	m.mu.Unlock()
	if !known || ok {
		return ""
	}
	if t, ok := m.Tenants.Tenant(context.Background(), tenant); !ok || r.Life != t.LifeID() {
		return "" // an earlier tenant's, of which this one learns nothing
	}
	i := m.describe(label, r)
	if i.Loading {
		return "it is still being loaded"
	}
	return i.Error
}
