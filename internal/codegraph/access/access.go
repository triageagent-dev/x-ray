// Package access keeps who may use which tenant: the tenants, the agents (with
// the hash of their token) and the grants between them (ADR-069). It lives in
// the server, not in its command line: an admin creates a tenant or an agent
// while the server runs, and every request sees the change. The store is
// SQLite on a local server; a cluster keeps the same records in a cell.
package access

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
)

// Tenant is one isolated memory. Its memory is the map mem.<Key>.
type Tenant struct {
	Key       string    `json:"key"`
	Name      string    `json:"name,omitempty"`
	FlushDir  string    `json:"flush_dir,omitempty"` // where its memories are written as Claude Code's Markdown files; empty = none
	CreatedAt time.Time `json:"created_at"`
	// Life tells this tenant from an earlier or later one of the same key. It is
	// random, and empty for a tenant from before it existed: read it with LifeID.
	Life string `json:"-"`
	// MapSources are the registry repositories its maps may come from (ADR-074).
	MapSources []MapSource `json:"map_sources,omitempty"`
}

// MapSource is a registry repository, with those below it, that a tenant's maps
// may come from. Only an admin sets it.
type MapSource struct {
	Repository string `json:"repository"`            // host and path, e.g. ghcr.io/acme/maps
	Credential string `json:"credential,omitempty"`  // which login the server uses there; empty = none
	Encrypted  bool   `json:"encrypted,omitempty"`   // take only maps encrypted for the tenant
	TenantAdds bool   `json:"tenant_adds,omitempty"` // the tenant's agents may add maps from here
}

// LifeID names this life of the tenant key.
func (t Tenant) LifeID() string {
	if t.Life != "" {
		return t.Life
	}
	return t.CreatedAt.UTC().Format(time.RFC3339Nano)
}

func newLife() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b) // never fails (crypto/rand)
	return hex.EncodeToString(b)
}

// Agent is a principal: a coding agent or any MCP client. Hash is the SHA-256
// of its token; the token itself is never stored.
type Agent struct {
	Name      string    `json:"name"`
	Hash      string    `json:"-"`
	Tenants   []string  `json:"tenants"` // tenant keys, or "*" for all
	Admin     bool      `json:"admin"`   // may use the admin endpoint
	CreatedAt time.Time `json:"created_at"`
	// ExpiresAt is when the token stops working; the zero time means it does not expire.
	ExpiresAt time.Time `json:"expires_at,omitzero"`
}

// Expired reports whether the token is past its expiry at now.
func (a Agent) Expired(now time.Time) bool { return !a.ExpiresAt.IsZero() && !now.Before(a.ExpiresAt) }

// ParseTTL reads a token lifetime: "never" (or "0") is 0, meaning no expiry; otherwise
// a duration such as 24h or 90m, or days as 30d. An empty string is an error here:
// the caller decides what silence means.
func ParseTTL(s string) (time.Duration, error) {
	s = strings.TrimSpace(strings.ToLower(s))
	switch s {
	case "never", "0":
		return 0, nil
	case "":
		return 0, fmt.Errorf("a ttl is empty")
	}
	if strings.HasSuffix(s, "d") {
		var n int
		if _, err := fmt.Sscanf(strings.TrimSuffix(s, "d"), "%d", &n); err != nil || n <= 0 || fmt.Sprint(n)+"d" != s {
			return 0, fmt.Errorf("ttl %q: days look like 30d", s)
		}
		return time.Duration(n) * 24 * time.Hour, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d < time.Minute {
		return 0, fmt.Errorf("ttl %q: use never, 30d, 24h or 90m (at least a minute)", s)
	}
	return d, nil
}

// Store persists the records. Version changes on every write, by any process,
// so a Service notices a change made elsewhere (the admin CLI, a replica).
type Store interface {
	Version(ctx context.Context) (int64, error)
	Tenants(ctx context.Context) ([]Tenant, error)
	PutTenant(ctx context.Context, t Tenant) error
	// DeleteTenant removes the tenant and every grant of it.
	DeleteTenant(ctx context.Context, key string) error
	Agents(ctx context.Context) ([]Agent, error)
	PutAgent(ctx context.Context, a Agent) error
	// UpdateAgent reads the agent from the store, applies f and writes it back
	// as one step that fails rather than overwrite a concurrent change. It is
	// how a replica changes one field without writing back its own stale copy
	// of the others (the token hash above all).
	UpdateAgent(ctx context.Context, name string, f func(*Agent)) error
	DeleteAgent(ctx context.Context, name string) error
	Close() error
}

// onceStore is a Store several processes write at once.
type onceStore interface {
	// PutAgentIf stores a when there is no agent of its name, or when replace accepts
	// the one there is. It reports whether it did; of several calls at once one does.
	PutAgentIf(ctx context.Context, a Agent, replace func(cur Agent) bool) (bool, error)
}

var (
	tenantRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)
	agentRE  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`)
)

// ValidTenantKey reports whether s can be a tenant key.
func ValidTenantKey(s string) bool { return tenantRE.MatchString(s) }

// Service serves every check from memory. The records are loaded once, kept
// in process, and written through to the store when an admin changes them; no
// request touches the store. A change another process makes to the store (the
// admin command) is picked up by Watch within its interval.
type Service struct {
	store Store

	mu      sync.RWMutex
	version int64
	loaded  bool
	tenants map[string]Tenant
	agents  map[string]Agent // by name
	byHash  map[string]string

	now func() time.Time // the clock; tests set it
}

// NewService wraps a store. Call Load before use.
func NewService(s Store) *Service { return &Service{store: s, now: time.Now} }

// Load reads every record from the store into memory.
func (s *Service) Load(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reloadLocked(ctx)
}

// reloadLocked replaces the in-memory records with the store's. Caller holds s.mu.
func (s *Service) reloadLocked(ctx context.Context) error {
	v, err := s.store.Version(ctx)
	if err != nil {
		return err
	}
	ts, err := s.store.Tenants(ctx)
	if err != nil {
		return err
	}
	as, err := s.store.Agents(ctx)
	if err != nil {
		return err
	}
	s.tenants = make(map[string]Tenant, len(ts))
	for _, t := range ts {
		s.tenants[t.Key] = t
	}
	s.agents = make(map[string]Agent, len(as))
	s.byHash = make(map[string]string, len(as))
	dup := map[string]bool{}
	for _, a := range as {
		s.agents[a.Name] = a
		if _, seen := s.byHash[a.Hash]; seen {
			dup[a.Hash] = true
		}
		s.byHash[a.Hash] = a.Name
	}
	// Two agents with one hash (a hand-made cell; SQLite refuses it) would let
	// the token act as whichever loaded last. Neither authenticates (audit T12).
	for h := range dup {
		delete(s.byHash, h)
	}
	s.version, s.loaded = v, true
	return nil
}

func (s *Service) reloadDeferred(ctx context.Context) { _ = s.reloadLocked(ctx) }

// Watch polls the store's version every interval and reloads when another
// process changed it, then calls changed (which may be nil). It returns when
// ctx is done. Changes made through this Service never wait for it.
func (s *Service) Watch(ctx context.Context, every time.Duration, changed func()) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			v, err := s.store.Version(ctx)
			if err != nil {
				continue
			}
			s.mu.Lock()
			moved := v != s.version
			if moved {
				_ = s.reloadLocked(ctx)
			}
			s.mu.Unlock()
			if moved && changed != nil {
				changed()
			}
		}
	}
}

// Tenant returns the tenant with key.
func (s *Service) Tenant(_ context.Context, key string) (Tenant, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.tenants[key]
	return t, ok
}

// Tenants lists every tenant, by key.
func (s *Service) Tenants(_ context.Context) ([]Tenant, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Tenant, 0, len(s.tenants))
	for _, t := range s.tenants {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

// Agents lists every agent, by name.
func (s *Service) Agents(_ context.Context) ([]Agent, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Agent, 0, len(s.agents))
	for _, a := range s.agents {
		out = append(out, a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// Authenticate returns the agent a bearer token belongs to. It hashes the token
// and looks the hash up in memory. The lookup is a map access, not a constant-time
// compare: the stored value is a SHA-256 of 256 random bits, so a caller who
// controls only the token cannot steer the hash and learns nothing from timing.
func (s *Service) Authenticate(ctx context.Context, bearer string) (Agent, bool) {
	if bearer == "" {
		return Agent{}, false
	}
	return s.ByHash(ctx, HashToken(bearer))
}

// ByHash returns the agent whose current token has this hash, unless it has
// expired. A browser session keeps the hash, never the token, and is checked
// through this on every request, so rotating or deleting the agent ends it.
func (s *Service) ByHash(_ context.Context, want string) (Agent, bool) {
	if want == "" {
		return Agent{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	name, ok := s.byHash[want]
	if !ok {
		return Agent{}, false
	}
	a := s.agents[name]
	if a.Expired(s.now()) {
		return Agent{}, false
	}
	return a, true
}

// Allows reports whether the agent may use the tenant.
func (a Agent) Allows(tenant string) bool {
	for _, t := range a.Tenants {
		if t == "*" || t == tenant {
			return true
		}
	}
	return false
}

func newToken() (token, hash string, err error) {
	raw := make([]byte, 32)
	if _, err = rand.Read(raw); err != nil {
		return "", "", err
	}
	token = "xat_" + base64.RawURLEncoding.EncodeToString(raw)
	sum := sha256.Sum256([]byte(token))
	return token, hex.EncodeToString(sum[:]), nil
}

// HashToken is the stored form of a token.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// CreateTenant adds a tenant. It refuses a key that exists; use UpdateTenant to change one.
func (s *Service) CreateTenant(ctx context.Context, key, name, flushDir string) (Tenant, error) {
	if !tenantRE.MatchString(key) {
		return Tenant{}, fmt.Errorf("tenant %q is not a key: lowercase letters, digits, '.', '_' and '-', starting with a letter or digit, up to 63 characters", key)
	}
	if err := checkFlushDir(flushDir); err != nil {
		return Tenant{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	if _, ok := s.tenants[key]; ok {
		return Tenant{}, fmt.Errorf("tenant %q already exists", key)
	}
	if err := s.flushDirFree(key, flushDir); err != nil {
		return Tenant{}, err
	}
	t := Tenant{Key: key, Name: strings.TrimSpace(name), FlushDir: flushDir, CreatedAt: time.Now().UTC(), Life: newLife()}
	if err := s.store.PutTenant(ctx, t); err != nil {
		return Tenant{}, err
	}
	return t, nil
}

// EnsureTenant creates the tenant when it is missing and, when flushDir is
// given, sets it. It is how start-up flags seed the store: running it twice
// changes nothing.
func (s *Service) EnsureTenant(ctx context.Context, key, flushDir string) error {
	if !tenantRE.MatchString(key) {
		return fmt.Errorf("tenant %q is not a key", key)
	}
	if err := checkFlushDir(flushDir); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	t, ok := s.tenants[key]
	if !ok {
		t = Tenant{Key: key, CreatedAt: time.Now().UTC(), Life: newLife()}
	}
	if ok && (flushDir == "" || t.FlushDir == flushDir) {
		return nil
	}
	if err := s.flushDirFree(key, flushDir); err != nil {
		return err
	}
	if ok {
		return s.putFlushDir(ctx, t, flushDir)
	}
	t.FlushDir = flushDir
	return s.store.PutTenant(ctx, t)
}

// SetFlushDir sets or clears (empty) where a tenant's memories are written as files.
func (s *Service) SetFlushDir(ctx context.Context, key, dir string) error {
	if err := checkFlushDir(dir); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	t, ok := s.tenants[key]
	if !ok {
		return fmt.Errorf("no tenant %q", key)
	}
	if err := s.flushDirFree(key, dir); err != nil {
		return err
	}
	return s.putFlushDir(ctx, t, dir)
}

// putFlushDir changes the one field, and not back what another replica changed in
// the others.
func (s *Service) putFlushDir(ctx context.Context, t Tenant, dir string) error {
	if st, ok := s.store.(tenantUpdater); ok {
		return st.UpdateTenant(ctx, t.Key, func(cur *Tenant) error { cur.FlushDir = dir; return nil })
	}
	t.FlushDir = dir
	return s.store.PutTenant(ctx, t)
}

// tenantUpdater is a Store that changes a tenant in place: it reads the record,
// applies f and writes it back on the version it read.
type tenantUpdater interface {
	UpdateTenant(ctx context.Context, key string, f func(*Tenant) error) error
}

// SetMapSources replaces the repositories tenant's maps may come from. The caller
// has checked them.
func (s *Service) SetMapSources(ctx context.Context, key string, sources []MapSource) error {
	st, ok := s.store.(tenantUpdater)
	if !ok {
		return fmt.Errorf("map sources need a store in a cluster (-store cells)")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	return st.UpdateTenant(ctx, key, func(t *Tenant) error { t.MapSources = sources; return nil })
}

func checkFlushDir(dir string) error {
	if dir == "" {
		return nil
	}
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir {
		return fmt.Errorf("flush_dir %q must be a clean absolute path", dir)
	}
	if filepath.Dir(dir) == dir {
		return fmt.Errorf("flush_dir %q is a file system root", dir)
	}
	return nil
}

// flushDirFree refuses a flush directory that is another tenant's, inside it,
// or holds it: the sync reads everything under a tenant's directory into that
// tenant's memory, so an overlap would share memory across tenants (audit T8).
// The caller holds s.mu.
func (s *Service) flushDirFree(key, dir string) error {
	if dir == "" {
		return nil
	}
	for k, t := range s.tenants {
		if k == key || t.FlushDir == "" {
			continue
		}
		if overlap(dir, t.FlushDir) {
			return fmt.Errorf("flush_dir %q overlaps tenant %q's directory", dir, k)
		}
	}
	return nil
}

// overlap reports whether a and b are one directory, or one holds the other,
// however they are spelled: links are resolved, and on a file system that
// ignores case (macOS, Windows by default) case is ignored too.
func overlap(a, b string) bool {
	a, b = canonDir(a), canonDir(b)
	return a == b || within(a, b) || within(b, a)
}

func canonDir(d string) string {
	if r, err := filepath.EvalSymlinks(d); err == nil {
		d = r
	} else if parent, err := filepath.EvalSymlinks(filepath.Dir(d)); err == nil {
		d = filepath.Join(parent, filepath.Base(d))
	}
	if runtime.GOOS == "darwin" || runtime.GOOS == "windows" {
		d = strings.ToLower(d)
	}
	return filepath.Clean(d)
}

// within reports whether dir is strictly inside parent; both are clean.
func within(dir, parent string) bool {
	rel, err := filepath.Rel(parent, dir)
	return err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// SeedFlushDirs applies start-up flags: dirs maps a tenant to its flush
// directory, "" clearing it; a missing tenant is created. The overlap check
// runs on the final set (the store with every flag applied), so moving a
// directory from one tenant to another, or swapping two, works in one start
// whatever order the flags come in.
func (s *Service) SeedFlushDirs(ctx context.Context, dirs map[string]string) error {
	for k, d := range dirs {
		if !tenantRE.MatchString(k) {
			return fmt.Errorf("tenant %q is not a key", k)
		}
		if err := checkFlushDir(d); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	final := map[string]string{}
	for k, t := range s.tenants {
		final[k] = t.FlushDir
	}
	for k, d := range dirs {
		final[k] = d
	}
	if err := firstOverlap(final); err != nil {
		return err
	}
	keys := make([]string, 0, len(dirs))
	for k := range dirs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		t, ok := s.tenants[k]
		if !ok {
			t = Tenant{Key: k, CreatedAt: time.Now().UTC()}
		}
		if ok && t.FlushDir == dirs[k] {
			continue
		}
		t.FlushDir = dirs[k]
		if err := s.store.PutTenant(ctx, t); err != nil {
			return err
		}
	}
	return nil
}

// FlushDirOverlap reports two stored tenants whose flush directories overlap
// (set before overlaps were refused), or nil.
func (s *Service) FlushDirOverlap() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	final := map[string]string{}
	for k, t := range s.tenants {
		final[k] = t.FlushDir
	}
	return firstOverlap(final)
}

func firstOverlap(dirs map[string]string) error {
	keys := make([]string, 0, len(dirs))
	for k, d := range dirs {
		if d != "" {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for i, a := range keys {
		for _, b := range keys[i+1:] {
			if overlap(dirs[a], dirs[b]) {
				return fmt.Errorf("tenants %q and %q have overlapping flush directories (%s, %s); clear one with %s= or tenant_set_flush_dir", a, b, dirs[a], dirs[b], b)
			}
		}
	}
	return nil
}

// DeleteTenant removes the tenant and every grant of it.
func (s *Service) DeleteTenant(ctx context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	if _, ok := s.tenants[key]; !ok {
		return fmt.Errorf("no tenant %q", key)
	}
	return s.store.DeleteTenant(ctx, key)
}

func (s *Service) checkTenants(tenants []string) error {
	for _, t := range tenants {
		if t == "*" {
			continue
		}
		if _, ok := s.tenants[t]; !ok {
			return fmt.Errorf("no tenant %q: create it first", t)
		}
	}
	return nil
}

// CreateAgent adds an agent and returns its token, which is shown once. The
// tenants must exist ("*" is all of them). A ttl above zero makes the token
// expire that long from now; zero means it does not expire.
func (s *Service) CreateAgent(ctx context.Context, name string, tenants []string, admin bool, ttl time.Duration) (string, error) {
	if !agentRE.MatchString(name) {
		return "", fmt.Errorf("agent %q is not a name: letters, digits, '.', '_' and '-'", name)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	if _, ok := s.agents[name]; ok {
		return "", fmt.Errorf("agent %q already exists; rotate its token or delete it first", name)
	}
	if err := s.checkTenants(tenants); err != nil {
		return "", err
	}
	tok, h, err := newToken()
	if err != nil {
		return "", err
	}
	a := Agent{Name: name, Hash: h, Tenants: dedupe(tenants), Admin: admin, CreatedAt: s.now().UTC(), ExpiresAt: s.expiry(ttl)}
	if err := s.store.PutAgent(ctx, a); err != nil {
		return "", err
	}
	return tok, nil
}

// RotateAgent gives the agent a new token and invalidates the old one. The new
// token expires after ttl, or never when ttl is zero.
func (s *Service) RotateAgent(ctx context.Context, name string, ttl time.Duration) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	tok, h, err := newToken()
	if err != nil {
		return "", err
	}
	exp := s.expiry(ttl)
	if err := s.store.UpdateAgent(ctx, name, func(a *Agent) { a.Hash, a.ExpiresAt = h, exp }); err != nil {
		return "", err
	}
	return tok, nil
}

func (s *Service) expiry(ttl time.Duration) time.Time {
	if ttl <= 0 {
		return time.Time{}
	}
	return s.now().UTC().Add(ttl)
}

// SetExpiry changes when the agent's current token expires, without changing the
// token. A ttl of zero removes the expiry; a ttl above zero expires it that long from now.
func (s *Service) SetExpiry(ctx context.Context, name string, ttl time.Duration) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	exp := s.expiry(ttl)
	return exp, s.store.UpdateAgent(ctx, name, func(a *Agent) { a.ExpiresAt = exp })
}

// Grant adds or removes (revoke) a tenant on an agent.
func (s *Service) Grant(ctx context.Context, name, tenant string, revoke bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	if !revoke {
		if err := s.checkTenants([]string{tenant}); err != nil {
			return err
		}
	}
	return s.store.UpdateAgent(ctx, name, func(a *Agent) {
		if !revoke {
			a.Tenants = dedupe(append(append([]string{}, a.Tenants...), tenant))
			return
		}
		var keep []string
		for _, t := range a.Tenants {
			if t != tenant {
				keep = append(keep, t)
			}
		}
		a.Tenants = keep
	})
}

// DeleteAgent removes an agent. The last admin cannot be removed: nobody would
// be left to administer.
func (s *Service) DeleteAgent(ctx context.Context, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	a, ok := s.agents[name]
	if !ok {
		return fmt.Errorf("no agent %q", name)
	}
	if a.Admin {
		admins := 0
		for _, o := range s.agents {
			if o.Admin {
				admins++
			}
		}
		if admins <= 1 {
			return fmt.Errorf("agent %q is the last admin; create another admin first", name)
		}
	}
	return s.store.DeleteAgent(ctx, name)
}

// FirstAdminName is the agent a fresh store's admin is created as.
const FirstAdminName = "admin"

// EnsureAdmin gives a store with no usable admin one. When some admin agent
// exists and has not expired it does nothing and returns "". Otherwise it
// creates the agent "admin" (or issues it a new token if it exists), with
// every tenant and the given token lifetime, and returns the token: the
// caller shows it once. Only its hash is kept, here as everywhere.
//
// Replicas that start together on one store make one admin: the store decides which
// of them (onceStore), and the others return "".
func (s *Service) EnsureAdmin(ctx context.Context, ttl time.Duration) (string, error) {
	s.mu.Lock()
	now := s.now()
	for _, a := range s.agents {
		if a.Admin && !a.Expired(now) {
			s.mu.Unlock()
			return "", nil
		}
	}
	a, exists := s.agents[FirstAdminName]
	s.mu.Unlock()
	if once, ok := s.store.(onceStore); ok && (!exists || a.Admin) {
		tok, h, err := newToken()
		if err != nil {
			return "", err
		}
		made, err := once.PutAgentIf(ctx, Agent{Name: FirstAdminName, Hash: h, Tenants: []string{"*"}, Admin: true, CreatedAt: s.now().UTC(), ExpiresAt: s.expiry(ttl)},
			func(cur Agent) bool { return cur.Admin && cur.Expired(s.now()) })
		if err != nil {
			return "", err
		}
		err = s.Load(ctx)
		if made { // it is shown this once, whatever else went wrong
			return tok, nil
		}
		return "", err
	}
	if !exists {
		return s.CreateAgent(ctx, FirstAdminName, []string{"*"}, true, ttl)
	}
	if !a.Admin {
		return "", fmt.Errorf("no admin agent exists and the name %q belongs to an agent that is not one; on SQLite create an admin with `xray graph agent-token -store-path <file> -name <other-name> -tenants '*' -admin`; on -store cells delete that agent's MemoryCell (label xray.triageagent.dev/store=agent); then restart", FirstAdminName)
	}
	return s.RotateAgent(ctx, FirstAdminName, ttl)
}

// ImportAgent adds an agent that already has a token hash, unless one of that
// name exists. It is how an earlier grants file moves into the store.
func (s *Service) ImportAgent(ctx context.Context, name, hash string, tenants []string) (bool, error) {
	if !agentRE.MatchString(name) || len(hash) != 64 {
		return false, fmt.Errorf("agent %q needs a name and a sha256 hash", name)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	if _, ok := s.agents[name]; ok {
		return false, nil
	}
	for _, t := range tenants {
		if t != "*" {
			if _, ok := s.tenants[t]; !ok {
				if err := s.store.PutTenant(ctx, Tenant{Key: t, CreatedAt: time.Now().UTC()}); err != nil {
					return false, err
				}
				s.tenants[t] = Tenant{Key: t}
			}
		}
	}
	return true, s.store.PutAgent(ctx, Agent{Name: name, Hash: hash, Tenants: dedupe(tenants), CreatedAt: time.Now().UTC()})
}

func dedupe(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, t := range in {
		if t != "" && !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	sort.Strings(out)
	return out
}
